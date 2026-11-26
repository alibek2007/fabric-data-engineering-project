"""Load each dataset as a pandas DataFrame shaped like its Fabric Silver table.

Sources (``DQ_SOURCE``):

* ``fabric`` — read the real Silver Delta tables from OneLake (service principal / az login).
  Taxi trips: only the newest ``source_month`` partition, optionally sampled.
* ``sample`` — no Fabric needed: pull the same public sources directly (TLC Parquet, OpenAQ,
  ECB, World Bank, Open-Meteo) and apply a *light* standardisation **without** the Silver
  cleansing rules, so the checks surface the real issues present in raw data.

``DQ_WEATHER_FROM_TSDB=true`` validates the TimescaleDB ``weather_enriched`` table instead
(the output of the weather_sync job).
"""
from __future__ import annotations

import io
import logging
import math
import os
import sys
import time
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import requests

ROOT = Path(__file__).resolve().parents[2]          # integrations/
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "weather_sync"))

log = logging.getLogger("dq.loaders")
CACHE = Path(os.getenv("DQ_CACHE_DIR", Path.home() / ".cache" / "fabric_dq"))
BOROUGH_CENTROIDS = {"Manhattan": (40.7831, -73.9712), "Brooklyn": (40.6782, -73.9442),
                     "Queens": (40.7282, -73.7949), "Bronx": (40.8448, -73.8648),
                     "Staten Island": (40.5795, -74.1502), "EWR": (40.6895, -74.1745)}
MOLECULAR_WEIGHT = {"no2": 46.0055, "o3": 47.9982, "so2": 64.066, "co": 28.010}


class SkipDataset(Exception):
    """Dataset intentionally not checked (e.g. missing API key) — reported as skipped."""


def _env(name, default=None):
    v = os.getenv(name)
    return v if v not in (None, "") else default


def _get(url, params=None, headers=None, retries=4, stream=False):
    for attempt in range(retries):
        r = requests.get(url, params=params, headers=headers, timeout=120, stream=stream)
        if r.status_code == 429 or r.status_code >= 500:
            time.sleep(int(r.headers.get("Retry-After", 2 ** attempt)))
            continue
        r.raise_for_status()
        return r
    r.raise_for_status()
    return r


# ================================================================================= fabric
def _fabric(table_key: tuple[str, str], **kw) -> pd.DataFrame:
    from common.onelake import read_table
    workspace = _env("FABRIC_WORKSPACE")
    if not workspace:
        raise SkipDataset("FABRIC_WORKSPACE not set")
    lakehouse, table = table_key
    return read_table(workspace, lakehouse, table, **kw)


def fabric_taxi_trips(max_rows: int) -> pd.DataFrame:
    from deltalake import DeltaTable
    from common.onelake import storage_options, table_uri
    uri = table_uri(_env("FABRIC_WORKSPACE"), "lh_silver", "silver_taxi_trips")
    dt = DeltaTable(uri, storage_options=storage_options())
    months = sorted({p.split("source_month=")[1].split("/")[0] for p in dt.file_uris() if "source_month=" in p})
    latest = months[-1]
    log.info("fabric taxi: newest partition source_month=%s", latest)
    df = _fabric(("lh_silver", "silver_taxi_trips"), filters=[("source_month", "==", latest)])
    return df.sample(n=min(max_rows, len(df)), random_state=42) if max_rows else df


# ================================================================================= sample
def sample_taxi_trips(max_rows: int) -> pd.DataFrame:
    """Newest published TLC month, raw → silver column names (no cleansing)."""
    CACHE.mkdir(parents=True, exist_ok=True)
    today = date.today().replace(day=1)
    for back in range(1, 7):
        y, m = today.year, today.month - back
        while m <= 0:
            y, m = y - 1, m + 12
        name = f"yellow_tripdata_{y:04d}-{m:02d}.parquet"
        path = CACHE / name
        if path.exists():
            break
        r = requests.get(f"https://d37ci6vzurychx.cloudfront.net/trip-data/{name}", stream=True, timeout=600)
        if r.status_code in (403, 404):
            continue
        r.raise_for_status()
        tmp = path.with_suffix(".part")
        with open(tmp, "wb") as fh:
            for chunk in r.iter_content(8 << 20):
                fh.write(chunk)
        tmp.replace(path)
        break
    else:
        raise RuntimeError("no TLC month found in the last 6 months")
    log.info("sample taxi: %s", path.name)
    raw = pd.read_parquet(path)
    if max_rows and len(raw) > max_rows:
        raw = raw.sample(n=max_rows, random_state=42)
    cols = {c.lower(): c for c in raw.columns}
    pick = lambda *names: raw[next(cols[n.lower()] for n in names if n.lower() in cols)]  # noqa: E731
    df = pd.DataFrame({
        "vendor_id": pick("VendorID"), "pickup_ts": pick("tpep_pickup_datetime"),
        "dropoff_ts": pick("tpep_dropoff_datetime"), "passenger_count": pick("passenger_count"),
        "trip_distance": pick("trip_distance"), "pu_location_id": pick("PULocationID"),
        "do_location_id": pick("DOLocationID"), "payment_type": pick("payment_type"),
        "fare_amount": pick("fare_amount"), "tip_amount": pick("tip_amount"),
        "total_amount": pick("total_amount"),
    })
    df["trip_duration_min"] = (df["dropoff_ts"] - df["pickup_ts"]).dt.total_seconds() / 60
    df["source_month"] = path.stem[-7:]
    return df.reset_index(drop=True)


def _nearest_borough(lat, lon) -> str | None:
    if lat is None or lon is None:
        return None
    def dist(c):
        dlat, dlon = math.radians(c[0] - lat), math.radians(c[1] - lon)
        a = math.sin(dlat / 2) ** 2 + math.cos(math.radians(lat)) * math.cos(math.radians(c[0])) * math.sin(dlon / 2) ** 2
        return 2 * 6371 * math.asin(math.sqrt(a))
    return min(BOROUGH_CENTROIDS, key=lambda b: dist(BOROUGH_CENTROIDS[b]))


def sample_air_quality(days: int = 45) -> pd.DataFrame:
    key = _env("OPENAQ_API_KEY")
    if not key:
        raise SkipDataset("OPENAQ_API_KEY not set (free key: https://explore.openaq.org/register)")
    headers = {"X-API-Key": key}
    max_sensors = int(_env("DQ_OPENAQ_MAX_SENSORS", "8"))
    locs = _get("https://api.openaq.org/v3/locations", {"coordinates": "40.7831,-73.9712", "radius": 25000,
                                                         "limit": 1000}, headers).json()["results"]
    sensors = [(loc, s) for loc in locs for s in loc.get("sensors", []) if s["parameter"]["name"] in ("pm25", "no2", "o3")]
    sensors.sort(key=lambda ls: (ls[0].get("datetimeLast") or {}).get("utc") or "", reverse=True)  # active first
    rows = []
    date_from = (date.today() - timedelta(days=days)).isoformat()
    for loc, s in sensors[:max_sensors]:
        res = _get(f"https://api.openaq.org/v3/sensors/{s['id']}/days",
                   {"date_from": date_from, "limit": 1000}, headers).json()["results"]
        coords = loc.get("coordinates") or {}
        for d in res:
            param, unit = s["parameter"]["name"], (s["parameter"].get("units") or "").lower()
            v = d.get("value")
            if v is not None and unit in ("ppm", "ppb") and param in MOLECULAR_WEIGHT:
                v = v * (1000 if unit == "ppm" else 1) * MOLECULAR_WEIGHT[param] / 24.45
            rows.append({
                "location_id": loc["id"], "sensor_id": s["id"], "location_name": loc.get("name"),
                "borough": _nearest_borough(coords.get("latitude"), coords.get("longitude")),
                "parameter": param, "value_ugm3": v,
                "measure_date": ((d.get("period") or {}).get("datetimeFrom") or {}).get("local", "")[:10] or None,
                "percent_complete": (d.get("coverage") or {}).get("percentComplete"),
            })
        time.sleep(0.3)
    df = pd.DataFrame(rows)
    df["measure_date"] = pd.to_datetime(df["measure_date"])
    return df


def sample_fx_rates(days: int = 500) -> pd.DataFrame:
    start = (date.today() - timedelta(days=days)).isoformat()
    text = _get("https://data-api.ecb.europa.eu/service/data/EXR/D.USD.EUR.SP00.A",
                {"format": "csvdata", "startPeriod": start}).text
    ecb = pd.read_csv(io.StringIO(text), usecols=["TIME_PERIOD", "OBS_VALUE"])
    ecb["rate_date"] = pd.to_datetime(ecb["TIME_PERIOD"])
    cal = pd.DataFrame({"fx_date": pd.date_range(ecb["rate_date"].min(), pd.Timestamp(date.today()), freq="D")})
    df = cal.merge(ecb[["rate_date", "OBS_VALUE"]], left_on="fx_date", right_on="rate_date", how="left")
    df["is_published_rate"] = df["OBS_VALUE"].notna()
    df["usd_per_eur"] = df["OBS_VALUE"].ffill()
    df["eur_per_usd"] = 1 / df["usd_per_eur"]
    return df[["fx_date", "usd_per_eur", "eur_per_usd", "is_published_rate"]]


def sample_gdp() -> pd.DataFrame:
    meta, records = _get("https://api.worldbank.org/v2/country/USA;EMU;DEU;GBR;CHN;JPN/indicator/NY.GDP.MKTP.CD",
                         {"format": "json", "per_page": 20000, "date": f"2000:{date.today().year}"}).json()
    df = pd.DataFrame([{"country_iso3": r["countryiso3code"], "country_name": r["country"]["value"],
                        "year": int(r["date"]), "gdp_usd": r["value"]} for r in records])
    df = df.sort_values(["country_iso3", "year"])
    df["gdp_growth_pct"] = df.groupby("country_iso3")["gdp_usd"].pct_change(fill_method=None) * 100
    return df.reset_index(drop=True)


def sample_weather(days: int = 30) -> pd.DataFrame:
    from sync_weather import WEATHER_VARS, http_json
    from enrich import from_open_meteo
    end, start = date.today(), date.today() - timedelta(days=days)
    body = http_json("https://api.open-meteo.com/v1/forecast", {
        "latitude": 40.7789, "longitude": -73.9692, "hourly": ",".join(WEATHER_VARS), "timezone": "GMT",
        "wind_speed_unit": "kmh", "start_date": start.isoformat(), "end_date": end.isoformat()})
    df = from_open_meteo(body, "NYC Central Park")
    return df[df["ts_utc"] <= pd.Timestamp.now(tz="UTC")]


def tsdb_weather(days: int = 30) -> pd.DataFrame:
    import psycopg
    dsn = _env("TSDB_DSN")
    if not dsn:
        raise SkipDataset("TSDB_DSN not set")
    with psycopg.connect(dsn) as conn:
        cur = conn.execute("SELECT * FROM weather_enriched WHERE ts_utc >= now() - make_interval(days => %s)", (days,))
        cols = [c.name for c in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)


# ================================================================================ registry
def load(name: str, source: str | None = None):
    """Return a DataFrame, or the exception explaining why the dataset could not be loaded."""
    source = source or _env("DQ_SOURCE", "sample")
    max_rows = int(_env("DQ_TAXI_MAX_ROWS", "300000"))
    try:
        if name == "weather" and _env("DQ_WEATHER_FROM_TSDB", "false").lower() == "true":
            return tsdb_weather()
        if source == "fabric":
            from .suites import all_specs
            if name == "taxi_trips":
                return fabric_taxi_trips(max_rows)
            return _fabric(all_specs()[name].fabric_table)
        return {"taxi_trips": lambda: sample_taxi_trips(max_rows), "air_quality": sample_air_quality,
                "fx_rates": sample_fx_rates, "gdp": sample_gdp, "weather": sample_weather}[name]()
    except Exception as exc:          # surfaced in the report instead of crashing the bot
        log.warning("loading %s from %s failed: %s", name, source, exc)
        return exc


DATASETS = ["taxi_trips", "air_quality", "fx_rates", "gdp", "weather"]
