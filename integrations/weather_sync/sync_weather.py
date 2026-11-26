"""External job: periodically copy *enriched* weather data into TimescaleDB.

Two sources (``WEATHER_SOURCE``):

* ``fabric`` — incremental copy of ``lh_gold.gold_weather_enriched_hourly`` from OneLake
  (weather + taxi demand + air quality, produced by the Fabric medallion pipeline).
  Watermark = newest ``ts_utc`` already in TimescaleDB minus a 48 h overlap (late updates).
* ``api``    — standalone mode: pulls Open-Meteo weather (archive + recent forecast-model
  analysis) and Open-Meteo air quality (CAMS) for NYC, applies the same enrichment rules
  and upserts. Taxi columns stay NULL. Handy for demos without Fabric credentials.

Usage::

    python sync_weather.py            # loop forever, every SYNC_INTERVAL_MINUTES
    python sync_weather.py --once     # single run (cron / Kubernetes CronJob style)
    python sync_weather.py --once --source api --backfill-days 90
"""
from __future__ import annotations

import argparse
import logging
import os
import signal
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # integrations/ → common package

import db  # noqa: E402
from enrich import from_fabric_gold, from_open_meteo  # noqa: E402

log = logging.getLogger("weather_sync")

WEATHER_VARS = ["temperature_2m", "relative_humidity_2m", "dew_point_2m", "apparent_temperature",
                "precipitation", "rain", "snowfall", "weather_code", "cloud_cover", "wind_speed_10m",
                "wind_gusts_10m", "wind_direction_10m", "surface_pressure"]
AIR_VARS = ["pm2_5", "nitrogen_dioxide", "ozone"]
DEFAULT_LOCATIONS = "NYC Central Park:40.7789:-73.9692"


def env(name: str, default: str | None = None) -> str | None:
    value = os.getenv(name, default)
    return value if value not in ("", None) else default


def parse_locations(spec: str) -> list[tuple[str, float, float]]:
    """'Name:lat:lon;Name2:lat:lon' → [(name, lat, lon), …]"""
    out = []
    for item in filter(None, (s.strip() for s in spec.split(";"))):
        name, lat, lon = item.rsplit(":", 2)
        out.append((name, float(lat), float(lon)))
    return out


def http_json(url: str, params: dict, retries: int = 4) -> dict:
    for attempt in range(retries):
        try:
            r = requests.get(url, params=params, timeout=60)
            if r.status_code < 500 and r.status_code != 429:
                r.raise_for_status()
                return r.json()
            log.warning("HTTP %s from %s, retrying", r.status_code, url)
        except requests.ConnectionError as exc:
            log.warning("connection error %s, retrying", exc)
        time.sleep(2 ** attempt)
    r.raise_for_status()
    return r.json()


# --------------------------------------------------------------------------- api source
def fetch_api(start: date, end: date, locations) -> pd.DataFrame:
    """Archive (ERA5, lags ~5 days) for older days + forecast-model data for the recent days."""
    frames = []
    archive_end = min(end, date.today() - timedelta(days=6))
    for name, lat, lon in locations:
        parts = []
        base = {"latitude": lat, "longitude": lon, "hourly": ",".join(WEATHER_VARS),
                "timezone": "GMT", "wind_speed_unit": "kmh"}
        if start <= archive_end:
            parts.append(http_json("https://archive-api.open-meteo.com/v1/archive",
                                   {**base, "start_date": start.isoformat(), "end_date": archive_end.isoformat()}))
        recent_start = max(start, archive_end + timedelta(days=1))
        if recent_start <= end:
            parts.append(http_json("https://api.open-meteo.com/v1/forecast",
                                   {**base, "start_date": recent_start.isoformat(), "end_date": end.isoformat()}))
        air = None
        try:
            air = http_json("https://air-quality-api.open-meteo.com/v1/air-quality", {
                "latitude": lat, "longitude": lon, "hourly": ",".join(AIR_VARS), "timezone": "GMT",
                "start_date": start.isoformat(), "end_date": end.isoformat()})
        except Exception as exc:  # air quality is a nice-to-have enrichment
            log.warning("air-quality fetch failed for %s: %s", name, exc)
        if parts:
            frames.append(from_open_meteo(parts, name, air))   # enriched once across the seam
    if not frames:
        return pd.DataFrame()
    df = pd.concat(frames, ignore_index=True)
    return df[df["ts_utc"] <= pd.Timestamp.now(tz="UTC")]


def run_api(conn, backfill_days: int, past_days: int, locations) -> tuple[int, datetime, datetime]:
    latest = db.max_ts(conn, "open_meteo_api")
    today = date.today()
    start = (latest.date() - timedelta(days=past_days)) if latest else today - timedelta(days=backfill_days)
    lead_in = start - timedelta(days=1)                      # warm up the rolling 24 h features
    df = fetch_api(lead_in, today, locations)
    df = df[df["ts_utc"] >= pd.Timestamp(start, tz="UTC")]
    n = db.upsert(conn, df)
    return n, datetime.combine(start, datetime.min.time(), timezone.utc), datetime.now(timezone.utc)


# ------------------------------------------------------------------------ fabric source
def run_fabric(conn, backfill_days: int) -> tuple[int, datetime, datetime]:
    from common.onelake import read_table

    workspace = env("FABRIC_WORKSPACE")
    if not workspace:
        raise ValueError("FABRIC_WORKSPACE (name or id) is required for WEATHER_SOURCE=fabric")
    lakehouse = env("FABRIC_GOLD_LAKEHOUSE", "lh_gold")
    table = env("FABRIC_WEATHER_TABLE", "gold_weather_enriched_hourly")
    latest = db.max_ts(conn, "fabric_gold")
    since = (latest - timedelta(hours=48)) if latest else datetime.now(timezone.utc) - timedelta(days=backfill_days)
    # Spark writes timestamps as UTC-normalised microseconds; compare against a naive UTC value
    since_naive = pd.Timestamp(since).tz_convert("UTC").tz_localize(None)
    log.info("reading %s.%s from OneLake since %s", lakehouse, table, since_naive)
    raw = read_table(workspace, lakehouse, table, filters=[("ts_utc", ">", since_naive)])
    df = from_fabric_gold(raw)
    n = db.upsert(conn, df)
    return n, since, datetime.now(timezone.utc)


# ----------------------------------------------------------------------------- driver
def run_once(source: str, backfill_days: int, past_days: int, locations) -> int:
    started = datetime.now(timezone.utc)
    with db.connect(env("TSDB_DSN", "postgresql://postgres:postgres@localhost:5432/weather")) as conn:
        db.ensure_schema(conn)
        try:
            if source == "fabric":
                n, w0, w1 = run_fabric(conn, backfill_days)
            else:
                n, w0, w1 = run_api(conn, backfill_days, past_days, locations)
            db.log_run(conn, started_at=started, finished_at=datetime.now(timezone.utc), source=source,
                       window_start=w0, window_end=w1, rows_upserted=n, status="success", error=None)
            log.info("sync ok: %s rows upserted from %s (%s → %s)", n, source, w0, w1)
            return n
        except Exception as exc:
            conn.rollback()
            db.log_run(conn, started_at=started, finished_at=datetime.now(timezone.utc), source=source,
                       window_start=None, window_end=None, rows_upserted=0, status="failed", error=repr(exc)[:2000])
            raise


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--once", action="store_true", help="run a single sync and exit")
    p.add_argument("--source", choices=["api", "fabric"], default=env("WEATHER_SOURCE", "api"))
    p.add_argument("--backfill-days", type=int, default=int(env("BACKFILL_DAYS", "60")))
    p.add_argument("--past-days", type=int, default=int(env("PAST_DAYS", "3")),
                   help="api mode: re-sync this many trailing days each run (late corrections)")
    p.add_argument("--interval-minutes", type=int, default=int(env("SYNC_INTERVAL_MINUTES", "60")))
    args = p.parse_args()

    logging.basicConfig(level=env("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    locations = parse_locations(env("WEATHER_LOCATIONS", DEFAULT_LOCATIONS))

    if args.once:
        run_once(args.source, args.backfill_days, args.past_days, locations)
        return

    stop = {"flag": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))
    signal.signal(signal.SIGINT, lambda *_: stop.update(flag=True))
    log.info("scheduler started: source=%s every %s min", args.source, args.interval_minutes)
    while not stop["flag"]:
        try:
            run_once(args.source, args.backfill_days, args.past_days, locations)
        except Exception:
            log.exception("sync failed – will retry next interval")
        deadline = time.monotonic() + args.interval_minutes * 60
        while not stop["flag"] and time.monotonic() < deadline:
            time.sleep(5)
    log.info("scheduler stopped")


if __name__ == "__main__":
    main()
