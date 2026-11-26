# %% [markdown]
# # nb_12_silver_economy — ECB USD/EUR FX & World Bank GDP → Silver
#
# * **FX:** ECB publishes reference rates on TARGET business days only. Taxis run every day, so
#   the series is expanded to a full calendar and gaps (weekends/holidays) are forward-filled with
#   the last published rate. `is_published_rate` tells the two apart.
#   ECB quotes **USD per 1 EUR**; `eur_per_usd = 1 / usd_per_eur` is what converts taxi revenue.
# * **GDP:** latest load wins per country × year; adds year-over-year growth.
#
# Output: `lh_silver.silver_fx_daily`, `lh_silver.silver_gdp_yearly`

# %%
%run nb_00_config

# %%
fx_raw = read_table(LH_BRONZE, "bronze_ecb_fx")
w_latest = Window.partitionBy("time_period").orderBy(F.col("ingested_at").desc())
fx = (fx_raw.filter(F.col("obs_value").isNotNull())
      .withColumn("_rn", F.row_number().over(w_latest)).filter("_rn = 1")
      .select(F.to_date("time_period").alias("rate_date"), F.col("obs_value").alias("usd_per_eur")))

bounds = fx.agg(F.min("rate_date").alias("lo"), F.max("rate_date").alias("hi")).first()
calendar = spark.sql(f"SELECT explode(sequence(to_date('{bounds.lo}'), greatest(to_date('{bounds.hi}'), current_date()), "
                     f"interval 1 day)) AS fx_date")

ffill = Window.orderBy("fx_date").rowsBetween(Window.unboundedPreceding, 0)
fx_daily = (calendar.join(fx, calendar.fx_date == fx.rate_date, "left")
            .withColumn("is_published_rate", F.col("usd_per_eur").isNotNull())
            .withColumn("source_rate_date", F.last("rate_date", ignorenulls=True).over(ffill))
            .withColumn("usd_per_eur", F.last("usd_per_eur", ignorenulls=True).over(ffill))
            .withColumn("eur_per_usd", F.round(1 / F.col("usd_per_eur"), 6))
            .withColumn("usd_per_eur_30d_avg", F.round(F.avg("usd_per_eur").over(
                Window.orderBy("fx_date").rowsBetween(-29, 0)), 6))
            .select("fx_date", "usd_per_eur", "eur_per_usd", "usd_per_eur_30d_avg",
                    "is_published_rate", "source_rate_date"))
write_table(with_audit(fx_daily, "ecb_exr"), LH_SILVER, "silver_fx_daily")

# %%
gdp_raw = read_table(LH_BRONZE, "bronze_worldbank_gdp")
w_gdp = Window.partitionBy("country_iso3", "year").orderBy(F.col("ingested_at").desc())
yoy = Window.partitionBy("country_iso3").orderBy("year")
gdp = (gdp_raw.filter(F.col("country_iso3").isNotNull() & (F.col("country_iso3") != ""))
       .withColumn("_rn", F.row_number().over(w_gdp)).filter("_rn = 1")
       .select("country_iso3", "country_name", "indicator_id", F.col("year").cast("int").alias("year"),
               F.col("value").alias("gdp_usd"))
       .withColumn("gdp_usd_prev", F.lag("gdp_usd").over(yoy))
       .withColumn("gdp_growth_pct", F.round(100 * (F.col("gdp_usd") / F.col("gdp_usd_prev") - 1), 3))
       .withColumn("is_reported", F.col("gdp_usd").isNotNull())
       .drop("gdp_usd_prev"))
write_table(with_audit(gdp, "worldbank_api"), LH_SILVER, "silver_gdp_yearly")

display(gdp.filter("country_iso3 = 'USA'").orderBy(F.col("year").desc()).limit(10))
display(fx_daily.orderBy(F.col("fx_date").desc()).limit(10))
