# %% [markdown]
# # nb_13_silver_weather — Open-Meteo hourly weather → Silver (enriched)
#
# Weather is the "replicable framework" extension from the project scope and the source of the
# **enriched weather** series that the external job copies into TimescaleDB (see
# `integrations/weather_sync`). The derivation rules below are mirrored 1:1 in
# `integrations/weather_sync/enrich.py`, so Fabric and the standalone job produce identical columns.
#
# | Feature | Rule |
# |---|---|
# | `ts_local` | UTC → America/New_York (taxi timestamps are local wall-clock time) |
# | `weather_category` | WMO code → clear / cloudy / fog / drizzle / rain / snow / thunderstorm |
# | `temp_band` | freezing < 0 °C ≤ cold < 10 ≤ mild < 20 ≤ warm < 27 ≤ hot |
# | `precip_intensity` | none < 0.1 mm/h ≤ light < 2.5 ≤ moderate < 7.6 ≤ heavy |
# | `precip_24h_mm` | rolling 24 h precipitation sum |
# | `temp_change_3h_c` | temperature now − 3 h ago |
# | `is_severe` | thunderstorm, gusts ≥ 60 km/h, heavy rain or snowfall ≥ 2 cm/h |
#
# Output: `lh_silver.silver_weather_hourly`

# %%
%run nb_00_config

# %%
raw = read_table(LH_BRONZE, "bronze_weather_hourly")
w_latest = Window.partitionBy("location_name", "time_utc").orderBy(F.col("ingested_at").desc())
wx = (raw.withColumn("_rn", F.row_number().over(w_latest)).filter("_rn = 1").drop("_rn")
         .filter(F.col("temperature_2m").isNotNull())
         .withColumn("ts_utc", F.to_timestamp("time_utc", "yyyy-MM-dd'T'HH:mm"))
         .withColumn("ts_local", F.from_utc_timestamp("ts_utc", NYC_TZ)))

code = F.col("weather_code").cast("int")
weather_category = (F.when(code == 0, "clear").when(code.isin(1, 2, 3), "cloudy")
                    .when(code.isin(45, 48), "fog").when(code.between(51, 57), "drizzle")
                    .when(code.between(61, 67) | code.between(80, 82), "rain")
                    .when(code.between(71, 77) | code.isin(85, 86), "snow")
                    .when(code >= 95, "thunderstorm").otherwise("unknown"))
t = F.col("temperature_2m")
temp_band = (F.when(t < 0, "freezing").when(t < 10, "cold").when(t < 20, "mild")
             .when(t < 27, "warm").otherwise("hot"))
p = F.col("precipitation")
precip_intensity = (F.when(p < 0.1, "none").when(p < 2.5, "light")
                    .when(p < 7.6, "moderate").otherwise("heavy"))

w_loc = Window.partitionBy("location_name").orderBy("ts_utc")
silver_wx = (wx
    .withColumn("weather_category", weather_category)
    .withColumn("temp_band", temp_band)
    .withColumn("precip_intensity", precip_intensity)
    .withColumn("is_precipitating", p >= 0.1)
    .withColumn("precip_24h_mm", F.round(F.sum(p).over(w_loc.rowsBetween(-23, 0)), 2))
    .withColumn("temp_change_3h_c", F.round(t - F.lag(t, 3).over(w_loc), 2))
    .withColumn("feels_like_delta_c", F.round(F.col("apparent_temperature") - t, 2))
    .withColumn("is_severe", (code >= 95) | (F.col("wind_gusts_10m") >= 60) | (p >= 7.6) | (F.col("snowfall") >= 2))
    .withColumn("date_local", F.to_date("ts_local"))
    .withColumn("hour_local", F.hour("ts_local"))
    .select("location_name", "latitude", "longitude", "ts_utc", "ts_local", "date_local", "hour_local",
            F.col("temperature_2m").alias("temperature_c"),
            F.col("apparent_temperature").alias("apparent_temperature_c"),
            F.col("relative_humidity_2m").alias("relative_humidity_pct"),
            F.col("dew_point_2m").alias("dew_point_c"),
            F.col("precipitation").alias("precipitation_mm"), F.col("rain").alias("rain_mm"),
            F.col("snowfall").alias("snowfall_cm"), F.col("cloud_cover").alias("cloud_cover_pct"),
            F.col("wind_speed_10m").alias("wind_speed_kmh"), F.col("wind_gusts_10m").alias("wind_gusts_kmh"),
            F.col("wind_direction_10m").alias("wind_direction_deg"),
            F.col("surface_pressure").alias("surface_pressure_hpa"),
            F.col("weather_code").cast("int").alias("weather_code"),
            "weather_category", "temp_band", "precip_intensity", "is_precipitating", "precip_24h_mm",
            "temp_change_3h_c", "feels_like_delta_c", "is_severe"))

write_table(with_audit(silver_wx, "open_meteo_archive"), LH_SILVER, "silver_weather_hourly")
display(silver_wx.groupBy("weather_category").agg(F.count("*").alias("hours"),
        F.round(F.avg("temperature_c"), 1).alias("avg_temp_c")).orderBy(F.desc("hours")))
