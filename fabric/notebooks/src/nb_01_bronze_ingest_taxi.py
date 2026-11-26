# %% [markdown]
# # nb_01_bronze_ingest_taxi — NYC TLC monthly Parquet → Bronze (Files)
#
# **Primary path:** the Data Factory pipeline `pl_ingest_nyc_taxi` (Copy activity, HTTP → Lakehouse).
# This notebook does the same job and is used (a) for the initial historical backfill and
# (b) as a fallback when the Copy activity is not available on the capacity.
#
# Output layout (raw, untouched files — Bronze is immutable):
# ```
# lh_bronze/Files/bronze/nyc_taxi/yellow/year=2024/yellow_tripdata_2024-01.parquet
# lh_bronze/Files/bronze/nyc_taxi/reference/taxi_zone_lookup.csv
# lh_bronze/Tables/bronze_ingestion_log   (one row per downloaded file)
# ```

# %% [parameters]
start_month = ""        # e.g. "2024-01"; empty → TAXI_START_MONTH from config
end_month = ""          # e.g. "2025-06"; empty → latest month TLC has published
overwrite = False       # re-download files that already exist

# %%
%run nb_00_config

# %%
import os
import tempfile
import requests

start_month = start_month or TAXI_START_MONTH
end_month = end_month or latest_available_taxi_month()
months = month_range(start_month, end_month)
log(f"ingesting {TAXI_DATASET} taxi months {months[0]} … {months[-1]} ({len(months)} files)")


def download_to_onelake(url: str, target: str) -> dict:
    """Stream an HTTP file to local disk, then copy it into OneLake."""
    if not overwrite and notebookutils.fs.exists(target):
        return {"url": url, "target": target, "status": "skipped_exists", "bytes": None}
    with requests.get(url, stream=True, timeout=600) as r:
        if r.status_code in (403, 404):        # month not published yet
            return {"url": url, "target": target, "status": f"not_available_{r.status_code}", "bytes": None}
        r.raise_for_status()
        fd, local = tempfile.mkstemp(suffix=os.path.basename(target))
        size = 0
        with os.fdopen(fd, "wb") as fh:
            for chunk in r.iter_content(chunk_size=8 * 1024 * 1024):
                fh.write(chunk)
                size += len(chunk)
    notebookutils.fs.cp(f"file:{local}", target)
    os.remove(local)
    return {"url": url, "target": target, "status": "downloaded", "bytes": size}

# %%
results = []
for ym in months:
    year = ym[:4]
    fname = f"{TAXI_DATASET}_tripdata_{ym}.parquet"
    url = f"{TAXI_BASE_URL}/{fname}"
    target = files_path(LH_BRONZE, f"bronze/nyc_taxi/{TAXI_DATASET}/year={year}/{fname}")
    res = download_to_onelake(url, target)
    log(f"{ym}: {res['status']}")
    results.append({**res, "dataset": f"nyc_taxi_{TAXI_DATASET}", "period": ym})

zone = download_to_onelake(TAXI_ZONE_URL, files_path(LH_BRONZE, "bronze/nyc_taxi/reference/taxi_zone_lookup.csv"))
results.append({**zone, "dataset": "nyc_taxi_zone_lookup", "period": None})

# %%
log_schema = T.StructType([
    T.StructField("dataset", T.StringType()), T.StructField("period", T.StringType()),
    T.StructField("url", T.StringType()), T.StructField("target", T.StringType()),
    T.StructField("status", T.StringType()), T.StructField("bytes", T.LongType()),
])
log_df = (spark.createDataFrame([{k: r.get(k) for k in log_schema.fieldNames()} for r in results], log_schema)
          .withColumn("ingested_at", F.current_timestamp()))
write_table(log_df, LH_BRONZE, "bronze_ingestion_log", mode="append")
display(log_df)

downloaded = [r for r in results if r["status"] == "downloaded"]
notebookutils.notebook.exit(json.dumps({"downloaded": len(downloaded), "months": months}))
