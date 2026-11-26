"""TimescaleDB access for the weather sync job: schema, idempotent upsert, run log."""
from __future__ import annotations

import io
import logging
from datetime import datetime

import pandas as pd
import psycopg

from enrich import OUTPUT_COLUMNS

log = logging.getLogger("weather_sync.db")

COLUMN_TYPES = {
    "ts_utc": "timestamptz NOT NULL", "location_name": "text NOT NULL", "ts_local": "timestamp",
    "date_local": "date", "hour_local": "smallint",
    "temperature_c": "double precision", "apparent_temperature_c": "double precision",
    "relative_humidity_pct": "double precision", "dew_point_c": "double precision",
    "precipitation_mm": "double precision", "rain_mm": "double precision", "snowfall_cm": "double precision",
    "cloud_cover_pct": "double precision", "wind_speed_kmh": "double precision",
    "wind_gusts_kmh": "double precision", "wind_direction_deg": "double precision",
    "surface_pressure_hpa": "double precision", "weather_code": "smallint",
    "weather_category": "text", "temp_band": "text", "precip_intensity": "text",
    "is_precipitating": "boolean", "precip_24h_mm": "double precision", "temp_change_3h_c": "double precision",
    "feels_like_delta_c": "double precision", "is_severe": "boolean",
    "pm25_ugm3": "double precision", "no2_ugm3": "double precision", "o3_ugm3": "double precision",
    "taxi_trips": "integer", "taxi_revenue_usd": "double precision", "avg_fare_usd": "double precision",
    "avg_trip_minutes": "double precision", "avg_speed_mph": "double precision",
    "trips_vs_baseline": "double precision", "source": "text NOT NULL",
}
assert list(COLUMN_TYPES) == OUTPUT_COLUMNS, "db schema and enrich.OUTPUT_COLUMNS diverged"

DDL = f"""
CREATE TABLE IF NOT EXISTS weather_enriched (
    {", ".join(f"{c} {t}" for c, t in COLUMN_TYPES.items())},
    ingested_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (location_name, ts_utc)
);
CREATE TABLE IF NOT EXISTS sync_runs (
    run_id        bigserial PRIMARY KEY,
    started_at    timestamptz NOT NULL,
    finished_at   timestamptz,
    source        text NOT NULL,
    window_start  timestamptz,
    window_end    timestamptz,
    rows_upserted integer,
    status        text NOT NULL,
    error         text
);
"""


def connect(dsn: str) -> psycopg.Connection:
    return psycopg.connect(dsn, autocommit=False)


def ensure_schema(conn: psycopg.Connection) -> bool:
    """Create tables; turn weather_enriched into a hypertable when TimescaleDB is installed."""
    with conn.cursor() as cur:
        cur.execute(DDL)
        cur.execute("SELECT 1 FROM pg_available_extensions WHERE name = 'timescaledb'")
        has_timescale = cur.fetchone() is not None
        if has_timescale:
            cur.execute("CREATE EXTENSION IF NOT EXISTS timescaledb")
            cur.execute("SELECT create_hypertable('weather_enriched', by_range('ts_utc', INTERVAL '30 days'), "
                        "if_not_exists => TRUE, migrate_data => TRUE)")
    conn.commit()
    if has_timescale:
        _timescale_extras(conn)
    log.info("schema ready (timescaledb=%s)", has_timescale)
    return has_timescale


def _timescale_extras(conn: psycopg.Connection) -> None:
    """Daily continuous aggregate + compression of old chunks (best effort, idempotent)."""
    statements = [
        """CREATE MATERIALIZED VIEW IF NOT EXISTS weather_daily
           WITH (timescaledb.continuous) AS
           SELECT time_bucket(INTERVAL '1 day', ts_utc) AS day, location_name, source,
                  avg(temperature_c) AS avg_temperature_c, min(temperature_c) AS min_temperature_c,
                  max(temperature_c) AS max_temperature_c, sum(precipitation_mm) AS precipitation_mm,
                  sum(snowfall_cm) AS snowfall_cm, max(wind_gusts_kmh) AS max_wind_gust_kmh,
                  avg(pm25_ugm3) AS avg_pm25_ugm3, sum(taxi_trips) AS taxi_trips,
                  count(*) FILTER (WHERE is_severe) AS severe_hours
           FROM weather_enriched GROUP BY 1, 2, 3 WITH NO DATA""",
        """SELECT add_continuous_aggregate_policy('weather_daily', start_offset => INTERVAL '30 days',
           end_offset => INTERVAL '1 hour', schedule_interval => INTERVAL '1 hour', if_not_exists => TRUE)""",
        """ALTER TABLE weather_enriched SET (timescaledb.compress,
           timescaledb.compress_segmentby = 'location_name, source', timescaledb.compress_orderby = 'ts_utc DESC')""",
        "SELECT add_compression_policy('weather_enriched', INTERVAL '180 days', if_not_exists => TRUE)",
    ]
    if conn.execute("SELECT to_regclass('weather_daily')").fetchone()[0] is not None:
        conn.commit()
        return                                   # already configured on an earlier run
    conn.commit()
    conn.autocommit = True                       # continuous aggregates refuse transaction blocks
    try:
        for sql in statements:
            try:
                conn.execute(sql)
            except psycopg.Error as exc:
                log.warning("timescale extra skipped (%s…): %s", " ".join(sql.split()[:4]), exc)
    finally:
        conn.autocommit = False


def max_ts(conn: psycopg.Connection, source: str) -> datetime | None:
    with conn.cursor() as cur:
        cur.execute("SELECT max(ts_utc) FROM weather_enriched WHERE source = %s", (source,))
        return cur.fetchone()[0]


def upsert(conn: psycopg.Connection, df: pd.DataFrame) -> int:
    """COPY into a temp table, then INSERT … ON CONFLICT DO UPDATE (idempotent re-runs)."""
    if df.empty:
        return 0
    df = df[OUTPUT_COLUMNS].copy()
    df["ts_utc"] = pd.to_datetime(df["ts_utc"], utc=True)
    for col in ("taxi_trips", "weather_code", "hour_local"):
        df[col] = pd.to_numeric(df[col], errors="coerce").round().astype("Int64")
    buf = io.StringIO()
    df.to_csv(buf, index=False, header=False, na_rep="\\N", date_format="%Y-%m-%d %H:%M:%S%z")
    buf.seek(0)
    cols = ", ".join(OUTPUT_COLUMNS)
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in OUTPUT_COLUMNS if c not in ("location_name", "ts_utc"))
    with conn.cursor() as cur:
        cur.execute("CREATE TEMP TABLE _stage (LIKE weather_enriched INCLUDING DEFAULTS) ON COMMIT DROP")
        with cur.copy(f"COPY _stage ({cols}) FROM STDIN WITH (FORMAT csv, NULL '\\N')") as copy:
            copy.write(buf.read())
        cur.execute(f"""
            INSERT INTO weather_enriched ({cols})
            SELECT DISTINCT ON (location_name, ts_utc) {cols} FROM _stage
            ORDER BY location_name, ts_utc
            ON CONFLICT (location_name, ts_utc) DO UPDATE SET {updates}, ingested_at = now()""")
        n = cur.rowcount
    conn.commit()
    return n


def log_run(conn: psycopg.Connection, **fields) -> None:
    keys = ", ".join(fields)
    vals = ", ".join(["%s"] * len(fields))
    with conn.cursor() as cur:
        cur.execute(f"INSERT INTO sync_runs ({keys}) VALUES ({vals})", tuple(fields.values()))
    conn.commit()
