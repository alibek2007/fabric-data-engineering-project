# %% [markdown]
# # nb_11_silver_air_quality — OpenAQ daily measurements → Silver
#
# * de-duplicates appended Bronze loads (latest `ingested_at` wins per sensor × day);
# * normalises gas concentrations to **µg/m³** (ppm/ppb → µg/m³ at 25 °C, 1 atm);
# * maps every station to the nearest NYC borough (haversine distance to borough centroids),
#   which is the grain used to correlate with taxi demand;
# * flags days with < 75 % hourly coverage and derives the US EPA PM2.5 AQI category.
#
# Output: `lh_silver.silver_air_quality_daily`, `lh_silver.silver_air_quality_locations`

# %%
%run nb_00_config

# %%
import math

# molecular weights (g/mol) for ppb → µg/m³ : µg/m³ = ppb × MW / 24.45
MOLECULAR_WEIGHT = {"no2": 46.0055, "o3": 47.9982, "so2": 64.066, "co": 28.010}

bronze = read_table(LH_BRONZE, "bronze_openaq_daily")
latest = Window.partitionBy("sensor_id", "datetime_from_utc").orderBy(F.col("ingested_at").desc())
aq = (bronze.filter(F.col("value").isNotNull() & F.col("datetime_from_utc").isNotNull())
      .withColumn("_rn", F.row_number().over(latest)).filter("_rn = 1").drop("_rn"))

unit = F.lower(F.regexp_replace(F.col("units"), "[^A-Za-z³/]", ""))
mw = F.create_map(*[x for k, v in MOLECULAR_WEIGHT.items() for x in (F.lit(k), F.lit(v))])
aq = (aq
    .withColumn("parameter", F.lower(F.trim("parameter")))
    .withColumn("units_original", F.col("units"))
    .withColumn("value_original", F.col("value"))
    .withColumn("value_ugm3",
        F.when(unit == "ppm", F.col("value") * 1000 * mw[F.col("parameter")] / 24.45)
         .when(unit == "ppb", F.col("value") * mw[F.col("parameter")] / 24.45)
         .otherwise(F.col("value")))
    .withColumn("unit", F.lit("µg/m³"))
    # local calendar date of the daily period (OpenAQ returns e.g. 2025-01-01T00:00:00-05:00)
    .withColumn("measure_date", F.to_date(F.substring("datetime_from_local", 1, 10)))
    .withColumn("is_low_coverage", F.coalesce(F.col("percent_complete") < 75, F.lit(True)))
    .filter(F.col("value_ugm3") >= 0)
)

# %% [markdown]
# ### Borough assignment (nearest centroid)

# %%
centroids = spark.createDataFrame([(b, lat, lon) for b, (lat, lon) in BOROUGH_CENTROIDS.items()],
                                  "borough string, b_lat double, b_lon double")


def haversine_km(lat1, lon1, lat2, lon2):
    dlat, dlon = F.radians(lat2 - lat1), F.radians(lon2 - lon1)
    a = F.sin(dlat / 2) ** 2 + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.sin(dlon / 2) ** 2
    return 2 * 6371.0 * F.asin(F.sqrt(a))


stations = aq.select("location_id", "location_name", "locality", "latitude", "longitude").dropDuplicates(["location_id"])
nearest = Window.partitionBy("location_id").orderBy("distance_km")
locations = (stations.crossJoin(centroids)
             .withColumn("distance_km", haversine_km(F.col("latitude"), F.col("longitude"), F.col("b_lat"), F.col("b_lon")))
             .withColumn("_rn", F.row_number().over(nearest)).filter("_rn = 1")
             .select("location_id", "location_name", "locality", "latitude", "longitude", "borough",
                     F.round("distance_km", 2).alias("distance_to_borough_centroid_km")))
write_table(with_audit(locations, "openaq"), LH_SILVER, "silver_air_quality_locations")

# %%
pm25_aqi = (F.when(F.col("parameter") != "pm25", None)
            .when(F.col("value_ugm3") <= 9.0, "Good")
            .when(F.col("value_ugm3") <= 35.4, "Moderate")
            .when(F.col("value_ugm3") <= 55.4, "Unhealthy for Sensitive Groups")
            .when(F.col("value_ugm3") <= 125.4, "Unhealthy")
            .when(F.col("value_ugm3") <= 225.4, "Very Unhealthy")
            .otherwise("Hazardous"))

silver_aq = (aq.join(locations.select("location_id", "borough"), "location_id", "left")
             .withColumn("aqi_category", pm25_aqi)
             .select("location_id", "sensor_id", "location_name", "borough", "latitude", "longitude",
                     "parameter", "measure_date", "value_ugm3", "unit", "value_original", "units_original",
                     "summary_min", "summary_max", "summary_median", "observed_count", "percent_complete",
                     "is_low_coverage", "aqi_category", "ingested_at"))
write_table(with_audit(silver_aq, "openaq"), LH_SILVER, "silver_air_quality_daily", partition_by="parameter")

display(silver_aq.groupBy("parameter", "borough").agg(
    F.count("*").alias("days"), F.round(F.avg("value_ugm3"), 2).alias("avg_ugm3"),
    F.min("measure_date").alias("from"), F.max("measure_date").alias("to")).orderBy("parameter", "borough"))
