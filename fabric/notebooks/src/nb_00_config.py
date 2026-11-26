# %% [markdown]
# # nb_00_config — shared configuration & helpers
#
# Every other notebook starts with `%run nb_00_config`. It defines:
#
# * the names of the three medallion lakehouses (`lh_bronze`, `lh_silver`, `lh_gold`);
# * OneLake path helpers so notebooks can read/write any lakehouse in the workspace
#   **without** depending on the attached "default lakehouse";
# * small utilities (Delta upsert, audit columns, logging) reused by all layers.
#
# Nothing in here touches data, so it is safe to run repeatedly.

# %%
from datetime import datetime, timezone, date
import json

from pyspark.sql import DataFrame, functions as F, types as T, Window

# ---- Workspace / lakehouse names ------------------------------------------------
LH_BRONZE = "lh_bronze"
LH_SILVER = "lh_silver"
LH_GOLD = "lh_gold"

# Fabric exposes the current workspace id as a Spark conf.
WORKSPACE_ID = spark.conf.get("trident.workspace.id")
ONELAKE_HOST = "onelake.dfs.fabric.microsoft.com"

# ---- Business configuration -----------------------------------------------------
NYC_TZ = "America/New_York"
TAXI_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
TAXI_ZONE_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
TAXI_DATASET = "yellow"                         # yellow | green | fhvhv
TAXI_START_MONTH = "2024-01"                    # first month to ingest (inclusive)
TAXI_MONTHS_BACK_LIMIT = 2                      # TLC publishes with ~2 months lag
PM_PARAMETERS = ["pm25", "no2", "o3", "pm10", "co", "so2"]

# Weather point(s) used for the enrichment (Central Park = NOAA reference station).
WEATHER_LOCATIONS = [
    {"location_name": "NYC Central Park", "latitude": 40.7789, "longitude": -73.9692},
]

# Approximate borough centroids, used to map OpenAQ stations to a borough.
BOROUGH_CENTROIDS = {
    "Manhattan": (40.7831, -73.9712),
    "Brooklyn": (40.6782, -73.9442),
    "Queens": (40.7282, -73.7949),
    "Bronx": (40.8448, -73.8648),
    "Staten Island": (40.5795, -74.1502),
    "EWR": (40.6895, -74.1745),
}

# %%
def lh_path(lakehouse: str, sub_path: str = "") -> str:
    """abfss path inside a lakehouse of the current workspace."""
    return f"abfss://{WORKSPACE_ID}@{ONELAKE_HOST}/{lakehouse}.Lakehouse/{sub_path}".rstrip("/")


def table_path(lakehouse: str, table: str) -> str:
    return lh_path(lakehouse, f"Tables/{table}")


def files_path(lakehouse: str, sub_path: str = "") -> str:
    return lh_path(lakehouse, f"Files/{sub_path}")


def table_exists(lakehouse: str, table: str) -> bool:
    try:
        return notebookutils.fs.exists(table_path(lakehouse, table) + "/_delta_log")
    except Exception:
        return False


def read_table(lakehouse: str, table: str) -> DataFrame:
    return spark.read.format("delta").load(table_path(lakehouse, table))


def write_table(df: DataFrame, lakehouse: str, table: str, mode: str = "overwrite",
                partition_by=None) -> None:
    """Write a Delta table into <lakehouse>/Tables/<table> (auto-registered by Fabric)."""
    writer = (df.write.format("delta").mode(mode)
              .option("overwriteSchema", "true" if mode == "overwrite" else "false")
              .option("mergeSchema", "true"))
    if partition_by:
        writer = writer.partitionBy(*([partition_by] if isinstance(partition_by, str) else partition_by))
    writer.save(table_path(lakehouse, table))
    log(f"wrote {lakehouse}.{table} (mode={mode})")


def upsert_table(df: DataFrame, lakehouse: str, table: str, keys: list, partition_by=None) -> None:
    """Idempotent MERGE on business keys; creates the table on first run."""
    from delta.tables import DeltaTable
    if not table_exists(lakehouse, table):
        write_table(df, lakehouse, table, "overwrite", partition_by)
        return
    target = DeltaTable.forPath(spark, table_path(lakehouse, table))
    cond = " AND ".join([f"t.`{k}` <=> s.`{k}`" for k in keys])
    (target.alias("t").merge(df.alias("s"), cond)
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    log(f"merged into {lakehouse}.{table} on {keys}")


def with_audit(df: DataFrame, source: str) -> DataFrame:
    return (df.withColumn("_source", F.lit(source))
              .withColumn("_processed_at", F.current_timestamp()))


def log(msg: str) -> None:
    print(f"[{datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S}Z] {msg}")


def month_range(start_month: str, end_month: str) -> list:
    """['2024-01', ..., end_month] inclusive."""
    y, m = map(int, start_month.split("-"))
    ey, em = map(int, end_month.split("-"))
    out = []
    while (y, m) <= (ey, em):
        out.append(f"{y:04d}-{m:02d}")
        m += 1
        if m == 13:
            y, m = y + 1, 1
    return out


def latest_available_taxi_month() -> str:
    today = date.today()
    y, m = today.year, today.month - TAXI_MONTHS_BACK_LIMIT
    while m <= 0:
        y, m = y - 1, m + 12
    return f"{y:04d}-{m:02d}"


spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.parquet.int96RebaseModeInRead", "CORRECTED")
spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
log(f"config loaded — workspace={WORKSPACE_ID}, lakehouses={LH_BRONZE}/{LH_SILVER}/{LH_GOLD}")
