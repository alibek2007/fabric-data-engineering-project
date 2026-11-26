"""Weather enrichment rules — a pandas mirror of fabric/notebooks/src/nb_13_silver_weather.py.

Keeping the rules identical means a row looks the same whether it came from the Fabric Gold
table (``source = fabric_gold``) or from the standalone Open-Meteo path (``source = open_meteo_api``).
"""
from __future__ import annotations

import numpy as np
import pandas as pd

NYC_TZ = "America/New_York"

# Open-Meteo variable → canonical column
RENAME = {
    "temperature_2m": "temperature_c",
    "apparent_temperature": "apparent_temperature_c",
    "relative_humidity_2m": "relative_humidity_pct",
    "dew_point_2m": "dew_point_c",
    "precipitation": "precipitation_mm",
    "rain": "rain_mm",
    "snowfall": "snowfall_cm",
    "cloud_cover": "cloud_cover_pct",
    "wind_speed_10m": "wind_speed_kmh",
    "wind_gusts_10m": "wind_gusts_kmh",
    "wind_direction_10m": "wind_direction_deg",
    "surface_pressure": "surface_pressure_hpa",
    "weather_code": "weather_code",
}

# Columns written to the time-series database (order = table order)
OUTPUT_COLUMNS = [
    "ts_utc", "location_name", "ts_local", "date_local", "hour_local",
    "temperature_c", "apparent_temperature_c", "relative_humidity_pct", "dew_point_c",
    "precipitation_mm", "rain_mm", "snowfall_cm", "cloud_cover_pct", "wind_speed_kmh",
    "wind_gusts_kmh", "wind_direction_deg", "surface_pressure_hpa", "weather_code",
    "weather_category", "temp_band", "precip_intensity", "is_precipitating", "precip_24h_mm",
    "temp_change_3h_c", "feels_like_delta_c", "is_severe",
    "pm25_ugm3", "no2_ugm3", "o3_ugm3",
    "taxi_trips", "taxi_revenue_usd", "avg_fare_usd", "avg_trip_minutes", "avg_speed_mph", "trips_vs_baseline",
    "source",
]


def weather_category(code: pd.Series) -> pd.Series:
    c = code.astype("float")
    conditions = [
        c == 0,
        c.isin([1, 2, 3]),
        c.isin([45, 48]),
        c.between(51, 57),
        c.between(61, 67) | c.between(80, 82),
        c.between(71, 77) | c.isin([85, 86]),
        c >= 95,
    ]
    choices = ["clear", "cloudy", "fog", "drizzle", "rain", "snow", "thunderstorm"]
    return pd.Series(np.select(conditions, choices, default="unknown"), index=code.index)


def temp_band(t: pd.Series) -> pd.Series:
    return pd.Series(np.select([t < 0, t < 10, t < 20, t < 27], ["freezing", "cold", "mild", "warm"], default="hot"),
                     index=t.index)


def precip_intensity(p: pd.Series) -> pd.Series:
    return pd.Series(np.select([p < 0.1, p < 2.5, p < 7.6], ["none", "light", "moderate"], default="heavy"),
                     index=p.index)


def enrich(df: pd.DataFrame) -> pd.DataFrame:
    """Add derived features to an hourly frame with canonical column names and a UTC ``ts_utc``.

    Rolling features are computed per location in time order (24 h / 3 h windows).
    """
    out = df.copy()
    out["ts_utc"] = pd.to_datetime(out["ts_utc"], utc=True)
    out = out.sort_values(["location_name", "ts_utc"]).reset_index(drop=True)
    local = out["ts_utc"].dt.tz_convert(NYC_TZ)
    out["ts_local"] = local.dt.tz_localize(None)
    out["date_local"] = local.dt.date
    out["hour_local"] = local.dt.hour

    t, p = out["temperature_c"], out["precipitation_mm"].fillna(0)
    out["weather_category"] = weather_category(out["weather_code"])
    out["temp_band"] = temp_band(t)
    out["precip_intensity"] = precip_intensity(p)
    out["is_precipitating"] = p >= 0.1
    grp = out.groupby("location_name", sort=False)
    out["precip_24h_mm"] = grp["precipitation_mm"].transform(lambda s: s.fillna(0).rolling(24, min_periods=1).sum()).round(2)
    out["temp_change_3h_c"] = (t - grp["temperature_c"].shift(3)).round(2)
    out["feels_like_delta_c"] = (out["apparent_temperature_c"] - t).round(2)
    out["is_severe"] = ((out["weather_code"] >= 95) | (out["wind_gusts_kmh"] >= 60)
                        | (p >= 7.6) | (out["snowfall_cm"].fillna(0) >= 2))
    for col in OUTPUT_COLUMNS:
        if col not in out.columns:
            out[col] = None
    return out[OUTPUT_COLUMNS]


def from_open_meteo(weather_jsons: dict | list[dict], location_name: str,
                    air_json: dict | None = None) -> pd.DataFrame:
    """Turn Open-Meteo archive/forecast responses (+ optional air quality) into an enriched frame.

    Several weather responses for the same location (e.g. archive + recent forecast) are
    concatenated *before* enrichment so rolling 24 h / 3 h features are continuous across them;
    on overlapping hours the first response wins.
    """
    if isinstance(weather_jsons, dict):
        weather_jsons = [weather_jsons]
    hourly = pd.concat([pd.DataFrame(w["hourly"]) for w in weather_jsons], ignore_index=True)
    hourly = hourly.rename(columns={"time": "ts_utc", **RENAME})
    hourly["ts_utc"] = pd.to_datetime(hourly["ts_utc"], utc=True)   # requested with timezone=GMT
    hourly = hourly.dropna(subset=["temperature_c"]).drop_duplicates("ts_utc", keep="first")
    hourly["location_name"] = location_name
    if air_json and "hourly" in air_json:
        air = pd.DataFrame(air_json["hourly"]).rename(columns={
            "time": "ts_utc", "pm2_5": "pm25_ugm3", "nitrogen_dioxide": "no2_ugm3", "ozone": "o3_ugm3"})
        air["ts_utc"] = pd.to_datetime(air["ts_utc"], utc=True)
        hourly = hourly.merge(air[["ts_utc", "pm25_ugm3", "no2_ugm3", "o3_ugm3"]], on="ts_utc", how="left")
    hourly = hourly.dropna(subset=["temperature_c"])
    hourly["source"] = "open_meteo_api"
    return enrich(hourly)


def from_fabric_gold(df: pd.DataFrame) -> pd.DataFrame:
    """Map lh_gold.gold_weather_enriched_hourly columns onto the time-series schema."""
    out = df.rename(columns={"pm25_daily_ugm3": "pm25_ugm3", "no2_daily_ugm3": "no2_ugm3"}).copy()
    out["ts_utc"] = pd.to_datetime(out["ts_utc"], utc=True)
    out["ts_local"] = pd.to_datetime(out["ts_local"])
    out["source"] = "fabric_gold"
    for col in OUTPUT_COLUMNS:
        if col not in out.columns:
            out[col] = None
    return out[OUTPUT_COLUMNS]
