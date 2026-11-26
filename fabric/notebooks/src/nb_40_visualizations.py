# %% [markdown]
# # nb_40_visualizations — notebook dashboards (Phase 4)
#
# Notebook alternative to the Power BI report (`fabric/powerbi/`). Four dashboards:
#
# 1. **Mobility** — trips/day, average fare, busiest pickup zones, hour × weekday heatmap
# 2. **Air quality** — PM2.5 / NO2 trends by borough
# 3. **Mobility vs air quality** — overlay of trips and pollution spikes + correlation table
# 4. **Economic impact** — revenue USD vs EUR, FX rate, GDP context
#
# Reads only Gold tables, converts small aggregates to pandas and plots with matplotlib.

# %%
%run nb_00_config

# %%
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
import pandas as pd

plt.rcParams.update({"figure.figsize": (14, 4.5), "axes.grid": True, "grid.alpha": .3,
                     "axes.spines.top": False, "axes.spines.right": False})

fact_taxi = read_table(LH_GOLD, "gold_fact_taxi_daily")
dim_zone = read_table(LH_GOLD, "gold_dim_zone")

# %% [markdown]
# ## 1 · Mobility dashboard

# %%
daily = (fact_taxi.groupBy("pickup_date")
         .agg(F.sum("trip_count").alias("trips"), F.sum("total_revenue_usd").alias("revenue_usd"),
              F.sum("fare_amount_usd").alias("fare_usd"))
         .withColumn("avg_fare", F.col("fare_usd") / F.col("trips"))
         .orderBy("pickup_date").toPandas())
daily["pickup_date"] = pd.to_datetime(daily["pickup_date"])

fig, ax1 = plt.subplots()
ax1.plot(daily.pickup_date, daily.trips, lw=.8, color="#2a6fdb", label="trips / day")
ax1.plot(daily.pickup_date, daily.trips.rolling(7).mean(), lw=2, color="#0b3d91", label="7-day average")
ax1.set_ylabel("trips per day")
ax2 = ax1.twinx()
ax2.plot(daily.pickup_date, daily.avg_fare, color="#e07a1f", lw=1.2, label="average fare (USD)")
ax2.set_ylabel("average fare, USD")
ax1.set_title("NYC yellow taxi — daily trips and average fare")
fig.legend(loc="upper left", bbox_to_anchor=(.07, .9))
plt.show()

top_zones = (fact_taxi.groupBy("zone_key").agg(F.sum("trip_count").alias("trips"))
             .join(dim_zone, "zone_key").orderBy(F.desc("trips")).limit(15).toPandas())
plt.figure(figsize=(10, 5.5))
plt.barh(top_zones.zone + " (" + top_zones.borough + ")", top_zones.trips, color="#2a6fdb")
plt.gca().invert_yaxis()
plt.title("Busiest pickup zones (all months)")
plt.xlabel("trips")
plt.show()

heat = (read_table(LH_SILVER, "silver_taxi_trips").groupBy("pickup_dow", "pickup_hour").count().toPandas()
        .pivot(index="pickup_dow", columns="pickup_hour", values="count").sort_index())
plt.figure(figsize=(14, 3.8))
plt.imshow(heat.values, aspect="auto", cmap="Blues")
plt.yticks(range(7), ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"])
plt.xticks(range(24))
plt.colorbar(label="trips")
plt.title("Peak travel times — trips by weekday × hour (rush hours, late-night weekends)")
plt.xlabel("pickup hour")
plt.show()

# %% [markdown]
# ## 2 · Air quality dashboard

# %%
if table_exists(LH_GOLD, "gold_fact_air_quality_daily"):
    aq = (read_table(LH_GOLD, "gold_fact_air_quality_daily").filter(F.col("parameter").isin("pm25", "no2"))
          .toPandas())
    aq["measure_date"] = pd.to_datetime(aq["measure_date"])
    fig, axes = plt.subplots(1, 2, figsize=(16, 4.5), sharex=True)
    for ax, param, limit in [(axes[0], "pm25", 9.0), (axes[1], "no2", 100 * 1.88)]:
        sub = aq[aq.parameter == param].pivot_table(index="measure_date", columns="borough", values="avg_value_ugm3")
        sub.rolling(7, min_periods=1).mean().plot(ax=ax, lw=1.3)
        ax.axhline(limit, ls="--", color="crimson", lw=1, label="EPA annual standard" if param == "pm25" else "EPA 1-h NO2")
        ax.set_title(f"{param.upper()} — 7-day rolling mean by borough (µg/m³)")
        ax.legend(fontsize=8)
    plt.show()

# %% [markdown]
# ## 3 · Mobility vs air quality correlation

# %%
if table_exists(LH_GOLD, "gold_mobility_air_quality_daily"):
    mart = (read_table(LH_GOLD, "gold_mobility_air_quality_daily").groupBy("date")
            .agg(F.sum("trip_count").alias("trips"), F.avg("pm25_ugm3").alias("pm25"), F.avg("no2_ugm3").alias("no2"))
            .orderBy("date").toPandas())
    mart["date"] = pd.to_datetime(mart["date"])
    spikes = mart[mart.pm25 >= mart.pm25.quantile(.9)]
    fig, ax1 = plt.subplots()
    ax1.plot(mart.date, mart.trips, color="#2a6fdb", lw=1, label="taxi trips")
    ax1.set_ylabel("trips / day")
    ax2 = ax1.twinx()
    ax2.plot(mart.date, mart.pm25, color="#7b3294", lw=1, label="PM2.5 (city avg)")
    ax2.scatter(spikes.date, spikes.pm25, color="crimson", s=18, zorder=3, label="PM2.5 spike (top 10 %)")
    ax2.set_ylabel("PM2.5 µg/m³")
    ax1.set_title("Taxi demand overlaid with pollution spikes")
    fig.legend(loc="upper left", bbox_to_anchor=(.07, .9))
    plt.show()

    fig, axes = plt.subplots(1, 2, figsize=(14, 4.5))
    for ax, col in zip(axes, ["pm25", "no2"]):
        ax.scatter(mart.trips, mart[col], s=8, alpha=.5)
        ax.set_xlabel("trips / day")
        ax.set_ylabel(f"{col.upper()} µg/m³")
        ax.set_title(f"trips vs {col.upper()} — r = {mart.trips.corr(mart[col]):.3f}")
    plt.show()
    display(read_table(LH_GOLD, "gold_correlation_summary").orderBy("pollutant", "lag_days", "borough"))

if table_exists(LH_GOLD, "gold_hourly_profile_by_pollution"):
    prof = read_table(LH_GOLD, "gold_hourly_profile_by_pollution").toPandas()
    prof.pivot(index="pickup_hour", columns="pollution_level", values="avg_trips").plot(marker="o", figsize=(12, 4))
    plt.title("Hour-of-day demand on high-PM2.5 days vs normal days")
    plt.ylabel("avg trips per hour")
    plt.show()

# %% [markdown]
# ## 4 · Economic impact dashboard

# %%
econ = (fact_taxi.groupBy(F.date_format("pickup_date", "yyyy-MM").alias("month"))
        .agg(F.sum("total_revenue_usd").alias("revenue_usd"), F.sum("total_revenue_eur").alias("revenue_eur"),
             F.sum("trip_count").alias("trips"))
        .withColumn("rev_per_trip_usd", F.col("revenue_usd") / F.col("trips"))
        .withColumn("rev_per_trip_eur", F.col("revenue_eur") / F.col("trips"))
        .orderBy("month").toPandas())
fx_m = (read_table(LH_GOLD, "gold_dim_fx").groupBy(F.date_format("fx_date", "yyyy-MM").alias("month"))
        .agg(F.avg("usd_per_eur").alias("usd_per_eur")).toPandas())
econ = econ.merge(fx_m, on="month", how="left")

fig, axes = plt.subplots(1, 2, figsize=(16, 4.5))
axes[0].bar(econ.month, econ.revenue_usd / 1e6, label="USD", alpha=.8)
axes[0].bar(econ.month, econ.revenue_eur / 1e6, label="EUR", alpha=.8, width=.5)
axes[0].set_title("Monthly taxi revenue, millions")
axes[0].tick_params(axis="x", rotation=90)
axes[0].legend()
axes[1].plot(econ.month, econ.rev_per_trip_usd, marker="o", label="avg revenue / trip USD")
axes[1].plot(econ.month, econ.rev_per_trip_eur, marker="o", label="avg revenue / trip EUR")
ax_fx = axes[1].twinx()
ax_fx.plot(econ.month, econ.usd_per_eur, color="grey", ls="--", label="USD per EUR")
axes[1].set_title("Revenue per trip — currency effect")
axes[1].tick_params(axis="x", rotation=90)
axes[1].legend(loc="upper left")
plt.show()

gdp = read_table(LH_GOLD, "gold_dim_gdp").filter("year >= 2015").toPandas()
plt.figure(figsize=(12, 4))
for iso, g in gdp.groupby("country_iso3"):
    plt.plot(g.year, g.gdp_usd / 1e12, marker="o", label=iso)
plt.title("GDP context (current USD, trillions)")
plt.legend()
plt.show()
