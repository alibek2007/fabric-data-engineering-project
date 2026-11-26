# %% [markdown]
# # nb_20_gold_model — Silver → Gold (dimensions, facts, analytical marts)
#
# Builds the Gold Delta tables in `lh_gold`. The Fabric Warehouse (`wh_analytics`) then loads its
# star schema from these tables with `dbo.usp_load_star_schema` (cross-database T-SQL).
#
# | Table | Grain | Purpose |
# |---|---|---|
# | `gold_dim_date` | day | calendar attributes, season |
# | `gold_dim_zone` | taxi zone | borough / zone / airport flag |
# | `gold_dim_fx` | day | USD↔EUR rate (forward-filled) |
# | `gold_dim_gdp` | country × year | GDP USD, YoY growth |
# | `gold_fact_taxi_daily` | day × pickup zone | trips, fares, revenue USD & EUR |
# | `gold_fact_air_quality_daily` | day × borough × pollutant | avg / max concentration |
# | `gold_fact_weather_daily` | day | temperature, precipitation, severe hours |
# | `gold_weather_enriched_hourly` | hour | weather + taxi demand + air quality → **exported to TimescaleDB** |
# | `gold_mobility_air_quality_daily` | day × borough | joined mart for correlation analysis |
# | `gold_correlation_summary` | borough × pollutant × lag | Pearson r between trips and pollution |
# | `gold_hourly_profile_by_pollution` | hour of day × pollution level | demand profile on high vs normal PM2.5 days |

# %%
%run nb_00_config

# %%
trips = read_table(LH_SILVER, "silver_taxi_trips")
zones = read_table(LH_SILVER, "silver_taxi_zones")
fx = read_table(LH_SILVER, "silver_fx_daily")
gdp = read_table(LH_SILVER, "silver_gdp_yearly")
aq = read_table(LH_SILVER, "silver_air_quality_daily") if table_exists(LH_SILVER, "silver_air_quality_daily") else None
wx = read_table(LH_SILVER, "silver_weather_hourly") if table_exists(LH_SILVER, "silver_weather_hourly") else None


def date_key(col):
    return F.date_format(col, "yyyyMMdd").cast("int")

# %% [markdown]
# ## Dimensions

# %%
d = trips.agg(F.min("pickup_date").alias("lo"), F.max("pickup_date").alias("hi")).first()
lo = min(d.lo, date(2020, 1, 1))
hi = max(d.hi, date.today())
dim_date = (spark.sql(f"SELECT explode(sequence(to_date('{lo}'), to_date('{hi}'), interval 1 day)) AS date")
    .withColumn("date_key", date_key("date"))
    .withColumn("year", F.year("date")).withColumn("quarter", F.quarter("date"))
    .withColumn("month", F.month("date")).withColumn("month_name", F.date_format("date", "MMMM"))
    .withColumn("year_month", F.date_format("date", "yyyy-MM"))
    .withColumn("day", F.dayofmonth("date")).withColumn("day_of_week", F.dayofweek("date"))
    .withColumn("day_name", F.date_format("date", "EEEE"))
    .withColumn("week_of_year", F.weekofyear("date"))
    .withColumn("is_weekend", F.dayofweek("date").isin(1, 7))
    .withColumn("season", F.when(F.month("date").isin(12, 1, 2), "Winter").when(F.month("date").isin(3, 4, 5), "Spring")
                           .when(F.month("date").isin(6, 7, 8), "Summer").otherwise("Autumn")))
write_table(dim_date, LH_GOLD, "gold_dim_date")

dim_zone = zones.select(F.col("location_id").alias("zone_key"), "borough", "zone", "service_zone", "is_airport")
write_table(dim_zone, LH_GOLD, "gold_dim_zone")

dim_fx = fx.select(date_key("fx_date").alias("date_key"), "fx_date", "usd_per_eur", "eur_per_usd",
                   "usd_per_eur_30d_avg", "is_published_rate")
write_table(dim_fx, LH_GOLD, "gold_dim_fx")

dim_gdp = gdp.select("country_iso3", "country_name", "year", "gdp_usd", "gdp_growth_pct", "is_reported")
write_table(dim_gdp, LH_GOLD, "gold_dim_gdp")

# %% [markdown]
# ## FactTaxiDaily (day × pickup zone) — revenue in USD and EUR

# %%
trips_fx = trips.join(F.broadcast(fx.select(F.col("fx_date").alias("pickup_date"), "eur_per_usd")), "pickup_date", "left")
fact_taxi_daily = (trips_fx.groupBy("pickup_date", F.col("pu_location_id").alias("zone_key"))
    .agg(F.count("*").alias("trip_count"),
         F.sum("passenger_count").alias("passenger_count"),
         F.round(F.sum("trip_distance"), 2).alias("total_distance_mi"),
         F.round(F.sum("fare_amount"), 2).alias("fare_amount_usd"),
         F.round(F.sum("tip_amount"), 2).alias("tip_amount_usd"),
         F.round(F.sum("total_amount"), 2).alias("total_revenue_usd"),
         F.round(F.sum(F.col("total_amount") * F.col("eur_per_usd")), 2).alias("total_revenue_eur"),
         F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
         F.round(F.avg("trip_distance"), 3).alias("avg_distance_mi"),
         F.sum(F.when(F.col("payment_type") == 1, 1).otherwise(0)).alias("card_trip_count"),
         F.sum(F.when(F.col("airport_fee") > 0, 1).otherwise(0)).alias("airport_trip_count"))
    .withColumn("avg_revenue_per_trip_usd", F.round(F.col("total_revenue_usd") / F.col("trip_count"), 4))
    .withColumn("avg_revenue_per_trip_eur", F.round(F.col("total_revenue_eur") / F.col("trip_count"), 4))
    .withColumn("date_key", date_key("pickup_date")))
write_table(fact_taxi_daily, LH_GOLD, "gold_fact_taxi_daily")

# %% [markdown]
# ## FactAirQualityDaily (day × borough × pollutant)

# %%
if aq is not None:
    fact_aq = (aq.filter(~F.col("is_low_coverage"))
        .groupBy("measure_date", "borough", "parameter")
        .agg(F.round(F.avg("value_ugm3"), 3).alias("avg_value_ugm3"),
             F.round(F.max("value_ugm3"), 3).alias("max_value_ugm3"),
             F.round(F.min("value_ugm3"), 3).alias("min_value_ugm3"),
             F.countDistinct("location_id").alias("station_count"))
        .withColumn("date_key", date_key("measure_date")))
    write_table(fact_aq, LH_GOLD, "gold_fact_air_quality_daily")
else:
    log("silver_air_quality_daily missing – skipping air-quality facts")

# %% [markdown]
# ## FactWeatherDaily & enriched hourly weather (exported to TimescaleDB)

# %%
if wx is not None:
    city_wx = wx.filter(F.col("location_name") == WEATHER_LOCATIONS[0]["location_name"])
    fact_wx = (city_wx.groupBy("date_local")
        .agg(F.round(F.avg("temperature_c"), 2).alias("avg_temperature_c"),
             F.round(F.min("temperature_c"), 2).alias("min_temperature_c"),
             F.round(F.max("temperature_c"), 2).alias("max_temperature_c"),
             F.round(F.sum("precipitation_mm"), 2).alias("total_precipitation_mm"),
             F.round(F.sum("snowfall_cm"), 2).alias("total_snowfall_cm"),
             F.round(F.max("wind_gusts_kmh"), 1).alias("max_wind_gust_kmh"),
             F.round(F.avg("relative_humidity_pct"), 1).alias("avg_humidity_pct"),
             F.sum(F.col("is_precipitating").cast("int")).alias("precipitation_hours"),
             F.sum(F.col("is_severe").cast("int")).alias("severe_hours"),
             F.mode("weather_category").alias("dominant_weather_category"))
        .withColumn("date_key", date_key("date_local")))
    write_table(fact_wx, LH_GOLD, "gold_fact_weather_daily")

    # Hourly city-wide taxi demand (local wall-clock hour)
    taxi_hourly = (trips.withColumn("ts_local", F.date_trunc("hour", "pickup_ts"))
        .groupBy("ts_local")
        .agg(F.count("*").alias("taxi_trips"),
             F.round(F.sum("total_amount"), 2).alias("taxi_revenue_usd"),
             F.round(F.avg("fare_amount"), 3).alias("avg_fare_usd"),
             F.round(F.avg("trip_duration_min"), 3).alias("avg_trip_minutes"),
             F.round(F.avg("avg_speed_mph"), 3).alias("avg_speed_mph")))

    # baseline = average trips for the same hour-of-week → "how unusual is demand in this weather?"
    how = Window.partitionBy(F.dayofweek("ts_local"), F.hour("ts_local"))
    taxi_hourly = taxi_hourly.withColumn(
        "trips_vs_baseline", F.round(F.col("taxi_trips") / F.avg("taxi_trips").over(how), 4))

    aq_city = None
    if aq is not None:
        aq_city = (aq.filter(F.col("parameter").isin("pm25", "no2") & ~F.col("is_low_coverage"))
                   .groupBy("measure_date").pivot("parameter", ["pm25", "no2"]).agg(F.round(F.avg("value_ugm3"), 3))
                   .withColumnRenamed("pm25", "pm25_daily_ugm3").withColumnRenamed("no2", "no2_daily_ugm3"))

    enriched = (city_wx.withColumn("ts_local_hour", F.date_trunc("hour", "ts_local"))
                .join(taxi_hourly, F.col("ts_local_hour") == taxi_hourly.ts_local, "left")
                .drop(taxi_hourly.ts_local).drop("ts_local_hour"))
    if aq_city is not None:
        enriched = enriched.join(aq_city, enriched.date_local == aq_city.measure_date, "left").drop("measure_date")
    else:
        enriched = (enriched.withColumn("pm25_daily_ugm3", F.lit(None).cast("double"))
                            .withColumn("no2_daily_ugm3", F.lit(None).cast("double")))
    enriched = (enriched
        .withColumn("date_key", date_key("date_local"))
        .withColumn("source", F.lit("fabric_gold"))
        .withColumn("_updated_at", F.current_timestamp()))
    write_table(enriched, LH_GOLD, "gold_weather_enriched_hourly")
else:
    log("silver_weather_hourly missing – skipping weather facts")

# %% [markdown]
# ## Analytical marts: mobility × air quality

# %%
if aq is not None:
    taxi_borough = (fact_taxi_daily.join(F.broadcast(dim_zone), "zone_key")
        .groupBy("pickup_date", "borough")
        .agg(F.sum("trip_count").alias("trip_count"), F.round(F.sum("total_revenue_usd"), 2).alias("revenue_usd"),
             F.round(F.sum("total_revenue_eur"), 2).alias("revenue_eur")))
    aq_borough = (fact_aq.filter(F.col("parameter").isin("pm25", "no2", "o3"))
                  .groupBy("measure_date", "borough").pivot("parameter", ["pm25", "no2", "o3"]).agg(F.first("avg_value_ugm3")))
    mart = (taxi_borough.join(aq_borough, (taxi_borough.pickup_date == aq_borough.measure_date)
                              & (taxi_borough.borough == aq_borough.borough), "inner")
            .select(taxi_borough.pickup_date.alias("date"), taxi_borough.borough, "trip_count", "revenue_usd",
                    "revenue_eur", F.col("pm25").alias("pm25_ugm3"), F.col("no2").alias("no2_ugm3"),
                    F.col("o3").alias("o3_ugm3")))
    if wx is not None:
        mart = mart.join(fact_wx.select(F.col("date_local").alias("date"), "avg_temperature_c",
                                        "total_precipitation_mm", "dominant_weather_category"), "date", "left")
    mart = mart.withColumn("date_key", date_key("date"))
    write_table(mart, LH_GOLD, "gold_mobility_air_quality_daily")

    # Pearson correlation trips ↔ pollutant, same day and with 1-day lag (pollution the day after traffic)
    w_b = Window.partitionBy("borough").orderBy("date")
    lagged = (mart.withColumn("pm25_next_day", F.lead("pm25_ugm3").over(w_b))
                  .withColumn("no2_next_day", F.lead("no2_ugm3").over(w_b)))
    corr_rows = []
    for pollutant, cols in {"pm25": ("pm25_ugm3", "pm25_next_day"), "no2": ("no2_ugm3", "no2_next_day")}.items():
        for lag_days, col in zip((0, 1), cols):
            corr_rows.append(lagged.groupBy("borough").agg(
                F.lit(pollutant).alias("pollutant"), F.lit(lag_days).alias("lag_days"),
                F.round(F.corr("trip_count", col), 4).alias("pearson_r"),
                F.count(F.col(col)).alias("n_days")))
    from functools import reduce
    corr = reduce(DataFrame.unionByName, corr_rows)
    write_table(corr, LH_GOLD, "gold_correlation_summary")
    display(corr.orderBy("pollutant", "lag_days", "borough"))

    # Hour-of-day demand on high-PM2.5 days (top quartile) vs other days
    city_pm = mart.groupBy("date").agg(F.avg("pm25_ugm3").alias("pm25"))
    q75 = city_pm.approxQuantile("pm25", [0.75], 0.01)[0] if city_pm.count() else None
    if q75 is not None:
        level = city_pm.withColumn("pollution_level", F.when(F.col("pm25") >= q75, "high_pm25").otherwise("normal"))
        profile = (trips.groupBy("pickup_date", "pickup_hour").agg(F.count("*").alias("trips"))
                   .join(level, F.col("pickup_date") == level["date"])
                   .groupBy("pickup_hour", "pollution_level")
                   .agg(F.round(F.avg("trips"), 1).alias("avg_trips"), F.countDistinct("pickup_date").alias("n_days"))
                   .withColumn("pm25_threshold_ugm3", F.lit(round(q75, 3))))
        write_table(profile, LH_GOLD, "gold_hourly_profile_by_pollution")

log("gold model complete")
