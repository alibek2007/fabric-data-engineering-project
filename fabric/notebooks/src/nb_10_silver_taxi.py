# %% [markdown]
# # nb_10_silver_taxi — standardise, validate & de-duplicate NYC taxi trips
#
# Input  : `lh_bronze/Files/bronze/nyc_taxi/<dataset>/year=*/…parquet`, `…/reference/taxi_zone_lookup.csv`
# Output : `lh_silver.silver_taxi_trips` (partitioned by `source_month`),
#          `lh_silver.silver_taxi_trips_quarantine` (rows failing business rules, with a reason),
#          `lh_silver.silver_taxi_zones`
#
# **Why per-file casting?** TLC files drift between years (`passenger_count` long vs double,
# `airport_fee` vs `Airport_fee`, `cbd_congestion_fee` added in 2025). Each file is read on its own,
# columns are renamed/cast to one canonical schema and only then unioned.
#
# **Incremental:** only months not yet present in Silver are processed (unless `full_refresh=True`);
# each processed month is atomically replaced with Delta `replaceWhere`, so re-runs are idempotent.

# %% [parameters]
full_refresh = False
months_filter = ""      # optional comma separated list, e.g. "2025-05,2025-06"

# %%
%run nb_00_config

# %%
import re
from functools import reduce

CANONICAL = [  # (canonical name, spark type, candidate source names)
    ("vendor_id", "int", ["VendorID"]),
    ("pickup_ts", "timestamp", ["tpep_pickup_datetime", "lpep_pickup_datetime"]),
    ("dropoff_ts", "timestamp", ["tpep_dropoff_datetime", "lpep_dropoff_datetime"]),
    ("passenger_count", "int", ["passenger_count"]),
    ("trip_distance", "double", ["trip_distance"]),
    ("rate_code_id", "int", ["RatecodeID"]),
    ("store_and_fwd_flag", "string", ["store_and_fwd_flag"]),
    ("pu_location_id", "int", ["PULocationID"]),
    ("do_location_id", "int", ["DOLocationID"]),
    ("payment_type", "int", ["payment_type"]),
    ("fare_amount", "double", ["fare_amount"]),
    ("extra", "double", ["extra"]),
    ("mta_tax", "double", ["mta_tax"]),
    ("tip_amount", "double", ["tip_amount"]),
    ("tolls_amount", "double", ["tolls_amount"]),
    ("improvement_surcharge", "double", ["improvement_surcharge"]),
    ("total_amount", "double", ["total_amount"]),
    ("congestion_surcharge", "double", ["congestion_surcharge"]),
    ("airport_fee", "double", ["airport_fee", "Airport_fee"]),
    ("cbd_congestion_fee", "double", ["cbd_congestion_fee"]),
]


def standardise(df: DataFrame, source_month: str, source_file: str) -> DataFrame:
    cols_lower = {c.lower(): c for c in df.columns}
    exprs = []
    for name, typ, candidates in CANONICAL:
        src = next((cols_lower[c.lower()] for c in candidates if c.lower() in cols_lower), None)
        exprs.append((F.col(f"`{src}`") if src else F.lit(None)).cast(typ).alias(name))
    return (df.select(*exprs)
              .withColumn("source_month", F.lit(source_month))
              .withColumn("source_file", F.lit(source_file)))

# %%
taxi_root = files_path(LH_BRONZE, f"bronze/nyc_taxi/{TAXI_DATASET}")
files = []
for year_dir in notebookutils.fs.ls(taxi_root):
    if year_dir.isDir:
        files += [f.path for f in notebookutils.fs.ls(year_dir.path) if f.name.endswith(".parquet")]

file_by_month = {re.search(r"(\d{4}-\d{2})\.parquet$", p).group(1): p for p in files}
wanted = set(m.strip() for m in months_filter.split(",") if m.strip()) or set(file_by_month)

already = set()
if table_exists(LH_SILVER, "silver_taxi_trips") and not full_refresh:
    already = {r[0] for r in read_table(LH_SILVER, "silver_taxi_trips").select("source_month").distinct().collect()}
to_process = sorted(m for m in wanted if m in file_by_month and (full_refresh or months_filter or m not in already))
log(f"bronze files: {len(file_by_month)}, already in silver: {len(already)}, to process: {to_process}")

# %%
if not to_process:
    notebookutils.notebook.exit(json.dumps({"processed_months": []}))

raw = reduce(DataFrame.unionByName,
             [standardise(spark.read.parquet(file_by_month[m]), m, file_by_month[m].split("/")[-1])
              for m in to_process])

trips = (raw
    .withColumn("trip_duration_min", (F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts")) / 60.0)
    .withColumn("avg_speed_mph", F.when(F.col("trip_duration_min") > 0,
                                        F.col("trip_distance") / (F.col("trip_duration_min") / 60.0)))
    .withColumn("pickup_date", F.to_date("pickup_ts"))
    .withColumn("pickup_hour", F.hour("pickup_ts"))
    .withColumn("pickup_dow", F.dayofweek("pickup_ts"))             # 1 = Sunday … 7 = Saturday
    .withColumn("is_weekend", F.col("pickup_dow").isin(1, 7))
    .withColumn("pickup_month", F.date_format("pickup_ts", "yyyy-MM"))
    .withColumn("store_and_fwd_flag", F.upper(F.trim("store_and_fwd_flag")))
    .withColumn("passenger_count", F.coalesce("passenger_count", F.lit(1)))  # TLC: null ≈ unknown → 1
)

# Business rules → reason codes (first failing rule wins).
dq_reason = (
    F.when(F.col("pickup_ts").isNull() | F.col("dropoff_ts").isNull(), "missing_timestamp")
     .when(F.col("pickup_month") != F.col("source_month"), "pickup_outside_file_month")
     .when(F.col("trip_duration_min") < 1, "duration_lt_1min")
     .when(F.col("trip_duration_min") > 360, "duration_gt_6h")
     .when((F.col("trip_distance") <= 0) | (F.col("trip_distance") > 200), "distance_out_of_range")
     .when((F.col("fare_amount") < 0) | (F.col("total_amount") < 0), "negative_amount")
     .when(F.col("total_amount") > 1000, "amount_gt_1000")
     .when(F.col("avg_speed_mph") > 80, "speed_gt_80mph")
     .when(F.col("pu_location_id").isNull() | F.col("do_location_id").isNull(), "missing_zone")
)
checked = trips.withColumn("dq_reason", dq_reason)

dedup_keys = ["vendor_id", "pickup_ts", "dropoff_ts", "pu_location_id", "do_location_id",
              "trip_distance", "total_amount", "passenger_count"]
valid = (checked.filter(F.col("dq_reason").isNull()).drop("dq_reason", "pickup_month")
         .dropDuplicates(dedup_keys)
         .withColumn("trip_id", F.sha2(F.concat_ws("|", *[F.col(c).cast("string") for c in dedup_keys]), 256)))
quarantine = checked.filter(F.col("dq_reason").isNotNull()).drop("pickup_month")

# %%
month_list = ", ".join(f"'{m}'" for m in to_process)
for df, table in [(with_audit(valid, "tlc_parquet"), "silver_taxi_trips"),
                  (with_audit(quarantine, "tlc_parquet"), "silver_taxi_trips_quarantine")]:
    if table_exists(LH_SILVER, table) and not full_refresh:
        (df.write.format("delta").mode("overwrite")
           .option("replaceWhere", f"source_month IN ({month_list})")
           .save(table_path(LH_SILVER, table)))
        log(f"replaced months {to_process} in {table}")
    else:
        write_table(df, LH_SILVER, table, mode="overwrite", partition_by="source_month")

# %% [markdown]
# ## Zone reference data

# %%
zones = (spark.read.option("header", True).csv(files_path(LH_BRONZE, "bronze/nyc_taxi/reference/taxi_zone_lookup.csv"))
         .select(F.col("LocationID").cast("int").alias("location_id"),
                 F.trim("Borough").alias("borough"),
                 F.trim("Zone").alias("zone"),
                 F.trim("service_zone").alias("service_zone"))
         .withColumn("borough", F.when(F.col("borough").isin("Unknown", "N/A") | F.col("borough").isNull(), "Unknown")
                                 .otherwise(F.col("borough")))
         .withColumn("is_airport", F.col("zone").rlike("(?i)airport") | (F.col("service_zone") == "Airports"))
         .dropDuplicates(["location_id"]))
write_table(with_audit(zones, "tlc_zone_lookup"), LH_SILVER, "silver_taxi_zones")

# %%
stats = (read_table(LH_SILVER, "silver_taxi_trips").filter(F.col("source_month").isin(to_process))
         .groupBy("source_month").agg(F.count("*").alias("valid_trips"))
         .join(read_table(LH_SILVER, "silver_taxi_trips_quarantine").filter(F.col("source_month").isin(to_process))
               .groupBy("source_month").agg(F.count("*").alias("quarantined")), "source_month", "left")
         .withColumn("quarantine_pct", F.round(100 * F.col("quarantined") / (F.col("valid_trips") + F.col("quarantined")), 2))
         .orderBy("source_month"))
display(stats)
notebookutils.notebook.exit(json.dumps({"processed_months": to_process}))
