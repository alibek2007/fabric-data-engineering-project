"""Declarative Great Expectations suites for every Silver dataset.

Each dataset maps to a list of ``Check`` entries (GX expectation class name + kwargs + a
human description used in the Telegram/HTML report). Specs are engine-agnostic: the same
definitions run on pandas (bot / CLI) and on Spark (Fabric notebook nb_30_data_quality_gx).

Categories used in reports:  schema · completeness · validity · uniqueness · distribution · freshness · volume
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date

PAYMENT_TYPES = [0, 1, 2, 3, 4, 5, 6]
BOROUGHS = ["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island", "EWR", "Unknown"]
POLLUTANTS = ["pm25", "pm10", "no2", "o3", "so2", "co"]
WEATHER_CATEGORIES = ["clear", "cloudy", "fog", "drizzle", "rain", "snow", "thunderstorm", "unknown"]


@dataclass(frozen=True)
class Check:
    expectation: str            # class name in great_expectations.expectations
    kwargs: dict
    description: str
    category: str
    severity: str = "error"     # error → fails the dataset; warning → reported only


@dataclass
class DatasetSpec:
    name: str
    title: str
    fabric_table: tuple[str, str]           # (lakehouse, table) in Fabric
    checks: list[Check] = field(default_factory=list)


def _c(expectation, category, description, severity="error", **kwargs) -> Check:
    return Check(expectation, kwargs, description, category, severity)


def taxi_trips() -> DatasetSpec:
    return DatasetSpec("taxi_trips", "NYC taxi trips", ("lh_silver", "silver_taxi_trips"), [
        _c("ExpectTableRowCountToBeBetween", "volume", "Batch holds a realistic number of trips",
           min_value=10_000, max_value=100_000_000),
        *[_c("ExpectColumnToExist", "schema", f"Column `{c}` exists", column=c)
          for c in ("pickup_ts", "dropoff_ts", "pu_location_id", "do_location_id", "fare_amount", "total_amount")],
        *[_c("ExpectColumnValuesToNotBeNull", "completeness", f"`{c}` is never null", column=c)
          for c in ("pickup_ts", "dropoff_ts", "pu_location_id", "do_location_id", "total_amount")],
        _c("ExpectColumnValuesToNotBeNull", "completeness", "≥ 95 % of trips have a passenger count",
           severity="warning", column="passenger_count", mostly=0.95),
        _c("ExpectColumnValuesToBeBetween", "validity", "Fare between $0 and $500 (99.9 %)",
           column="fare_amount", min_value=0, max_value=500, mostly=0.999),
        _c("ExpectColumnValuesToBeBetween", "validity", "Total amount between $0 and $1 000 (99.9 %)",
           column="total_amount", min_value=0, max_value=1000, mostly=0.999),
        _c("ExpectColumnValuesToBeBetween", "validity", "Trip distance 0–100 miles (99.9 %)",
           column="trip_distance", min_value=0, max_value=100, mostly=0.999),
        _c("ExpectColumnValuesToBeBetween", "validity", "Trip duration 1–360 minutes (99 %)",
           column="trip_duration_min", min_value=1, max_value=360, mostly=0.99),
        _c("ExpectColumnValuesToBeBetween", "validity", "Passenger count 0–9",
           column="passenger_count", min_value=0, max_value=9, mostly=0.999),
        _c("ExpectColumnValuesToBeBetween", "validity", "Pickup zone is a valid TLC LocationID (1–265)",
           column="pu_location_id", min_value=1, max_value=265),
        _c("ExpectColumnValuesToBeInSet", "validity", "Payment type is a documented TLC code",
           column="payment_type", value_set=PAYMENT_TYPES, mostly=0.999),
        _c("ExpectColumnPairValuesAToBeGreaterThanB", "validity", "Drop-off happens after pick-up (99.9 %)",
           column_A="dropoff_ts", column_B="pickup_ts", or_equal=False, mostly=0.999),
        _c("ExpectColumnMeanToBeBetween", "distribution", "Mean fare is $10–$40",
           column="fare_amount", min_value=10, max_value=40),
        _c("ExpectColumnMedianToBeBetween", "distribution", "Median trip distance is 0.8–5 miles",
           column="trip_distance", min_value=0.8, max_value=5),
        _c("ExpectColumnQuantileValuesToBeBetween", "distribution", "Trip-duration quartiles look normal",
           column="trip_duration_min",
           quantile_ranges={"quantiles": [0.25, 0.5, 0.75],
                            "value_ranges": [[3, 12], [7, 20], [12, 35]]}),
        _c("ExpectColumnStdevToBeBetween", "distribution", "Total-amount spread (stdev) is $5–$60",
           column="total_amount", min_value=5, max_value=60),
        _c("ExpectColumnProportionOfUniqueValuesToBeBetween", "uniqueness",
           "Pickup timestamps are diverse (not a replayed batch)", column="pickup_ts", min_value=0.05),
    ])


def air_quality() -> DatasetSpec:
    pm25 = _row_condition("parameter", "pm25")
    return DatasetSpec("air_quality", "OpenAQ daily air quality", ("lh_silver", "silver_air_quality_daily"), [
        _c("ExpectTableRowCountToBeBetween", "volume", "At least 30 station-days", min_value=30),
        *[_c("ExpectColumnValuesToNotBeNull", "completeness", f"`{c}` is never null", column=c)
          for c in ("sensor_id", "parameter", "measure_date", "value_ugm3")],
        _c("ExpectColumnValuesToBeInSet", "validity", "Pollutant code is known", column="parameter", value_set=POLLUTANTS),
        _c("ExpectColumnValuesToBeInSet", "validity", "Station mapped to an NYC borough",
           column="borough", value_set=BOROUGHS),
        _c("ExpectColumnValuesToBeBetween", "validity", "Concentration 0–500 µg/m³ (99.9 %)",
           column="value_ugm3", min_value=0, max_value=500, mostly=0.999),
        _c("ExpectColumnValuesToBeBetween", "validity", "Coverage 0–100 %",
           column="percent_complete", min_value=0, max_value=100.5),
        _c("ExpectCompoundColumnsToBeUnique", "uniqueness", "One row per sensor and day",
           column_list=["sensor_id", "measure_date"]),
        _c("ExpectColumnMeanToBeBetween", "distribution", "Mean PM2.5 is 2–35 µg/m³",
           column="value_ugm3", min_value=2, max_value=35, **pm25),
        _c("ExpectColumnValuesToBeBetween", "distribution", "Daily PM2.5 below 'Very Unhealthy' (125 µg/m³) on 99 % of days",
           severity="warning", column="value_ugm3", max_value=125.4, mostly=0.99, **pm25),
        _c("ExpectColumnMinToBeBetween", "freshness", "Newest measurement is at most 7 days old",
           column="age_days", max_value=7),
    ])


def fx_rates() -> DatasetSpec:
    return DatasetSpec("fx_rates", "ECB USD/EUR reference rate", ("lh_silver", "silver_fx_daily"), [
        _c("ExpectTableRowCountToBeBetween", "volume", "At least one year of daily rates", min_value=250),
        _c("ExpectColumnValuesToNotBeNull", "completeness", "Every calendar day has a rate (forward-filled)",
           column="usd_per_eur"),
        _c("ExpectColumnValuesToBeUnique", "uniqueness", "One row per date", column="fx_date"),
        _c("ExpectColumnValuesToBeBetween", "validity", "USD per EUR within 0.8–1.6",
           column="usd_per_eur", min_value=0.8, max_value=1.6),
        _c("ExpectColumnValuesToBeBetween", "distribution", "Day-over-day move below 3 %",
           column="pct_change_abs", min_value=0, max_value=3, mostly=0.999),
        _c("ExpectColumnStdevToBeBetween", "distribution", "Rate volatility (stdev) is plausible",
           column="usd_per_eur", min_value=0.001, max_value=0.2),
        _c("ExpectColumnMinToBeBetween", "freshness", "Latest published rate at most 5 days old",
           column="age_days", max_value=5),
    ])


def gdp() -> DatasetSpec:
    this_year = date.today().year
    return DatasetSpec("gdp", "World Bank GDP", ("lh_silver", "silver_gdp_yearly"), [
        _c("ExpectTableRowCountToBeBetween", "volume", "Several countries × years", min_value=20),
        _c("ExpectColumnValuesToBeInSet", "validity", "Only the configured countries",
           column="country_iso3", value_set=["USA", "EMU", "DEU", "GBR", "CHN", "JPN"]),
        _c("ExpectColumnValuesToBeBetween", "validity", f"Year between 2000 and {this_year}",
           column="year", min_value=2000, max_value=this_year),
        _c("ExpectCompoundColumnsToBeUnique", "uniqueness", "One row per country and year",
           column_list=["country_iso3", "year"]),
        _c("ExpectColumnValuesToNotBeNull", "completeness", "GDP reported for ≥ 90 % of country-years",
           severity="warning", column="gdp_usd", mostly=0.9),
        _c("ExpectColumnValuesToBeBetween", "validity", "GDP between $10 bn and $60 tn",
           column="gdp_usd", min_value=1e10, max_value=6e13),
        _c("ExpectColumnValuesToBeBetween", "distribution", "YoY growth within ±30 %",
           column="gdp_growth_pct", min_value=-30, max_value=30, mostly=0.98),
    ])


def weather() -> DatasetSpec:
    return DatasetSpec("weather", "Hourly weather (enriched)", ("lh_silver", "silver_weather_hourly"), [
        _c("ExpectTableRowCountToBeBetween", "volume", "At least 2 days of hourly rows", min_value=48),
        *[_c("ExpectColumnValuesToNotBeNull", "completeness", f"`{c}` is never null", column=c)
          for c in ("ts_utc", "temperature_c", "relative_humidity_pct", "precipitation_mm", "weather_code")],
        _c("ExpectCompoundColumnsToBeUnique", "uniqueness", "One row per location and hour",
           column_list=["location_name", "ts_utc"]),
        _c("ExpectColumnValuesToBeBetween", "validity", "Temperature −35…45 °C",
           column="temperature_c", min_value=-35, max_value=45),
        _c("ExpectColumnValuesToBeBetween", "validity", "Humidity 0–100 %",
           column="relative_humidity_pct", min_value=0, max_value=100),
        _c("ExpectColumnValuesToBeBetween", "validity", "Hourly precipitation 0–100 mm",
           column="precipitation_mm", min_value=0, max_value=100),
        _c("ExpectColumnValuesToBeBetween", "validity", "Wind gusts 0–200 km/h",
           column="wind_gusts_kmh", min_value=0, max_value=200),
        _c("ExpectColumnValuesToBeInSet", "validity", "Weather category is known",
           column="weather_category", value_set=WEATHER_CATEGORIES),
        _c("ExpectColumnMeanToBeBetween", "distribution", "Mean temperature −15…35 °C",
           column="temperature_c", min_value=-15, max_value=35),
        _c("ExpectColumnStdevToBeBetween", "distribution", "Temperature varies (stdev 0.5–20 °C) — sensor not stuck",
           column="temperature_c", min_value=0.5, max_value=20),
        _c("ExpectColumnQuantileValuesToBeBetween", "distribution", "Most hours are dry (median precip ≈ 0)",
           column="precipitation_mm", quantile_ranges={"quantiles": [0.5, 0.9], "value_ranges": [[0, 0.2], [0, 5]]}),
        _c("ExpectColumnMinToBeBetween", "freshness", "Newest hour at most 7 days old",
           severity="warning", column="age_days", max_value=7),
    ])


def _row_condition(column: str, value: str) -> dict:
    """Engine-agnostic GX Condition object (works on pandas and Spark, GX ≥ 1.9)."""
    from great_expectations.expectations.row_conditions import Column
    return {"row_condition": Column(column) == value}


def all_specs(engine: str = "pandas") -> dict[str, DatasetSpec]:
    """``engine`` is kept for API stability; suites are identical for pandas and Spark."""
    specs = [taxi_trips(), air_quality(), fx_rates(), gdp(), weather()]
    return {s.name: s for s in specs}
