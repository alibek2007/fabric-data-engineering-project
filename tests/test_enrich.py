"""Weather enrichment rules (must match fabric/notebooks/src/nb_13_silver_weather.py)."""
import pandas as pd
import pytest

from enrich import OUTPUT_COLUMNS, enrich, from_fabric_gold, from_open_meteo


def _hourly(n=30, **overrides):
    base = {
        "time": pd.date_range("2025-07-01", periods=n, freq="h").strftime("%Y-%m-%dT%H:%M").tolist(),
        "temperature_2m": [20.0 + i * 0.5 for i in range(n)],
        "apparent_temperature": [21.0 + i * 0.5 for i in range(n)],
        "relative_humidity_2m": [60.0] * n, "dew_point_2m": [12.0] * n,
        "precipitation": [1.0] * n, "rain": [1.0] * n, "snowfall": [0.0] * n,
        "weather_code": [61] * n, "cloud_cover": [80.0] * n, "wind_speed_10m": [10.0] * n,
        "wind_gusts_10m": [20.0] * n, "wind_direction_10m": [180.0] * n, "surface_pressure": [1010.0] * n,
    }
    base.update(overrides)
    return {"hourly": base}


@pytest.mark.parametrize("code,expected", [(0, "clear"), (2, "cloudy"), (45, "fog"), (53, "drizzle"),
                                           (63, "rain"), (81, "rain"), (73, "snow"), (86, "snow"),
                                           (95, "thunderstorm"), (999, "thunderstorm"), (30, "unknown")])
def test_weather_category(code, expected):
    df = from_open_meteo(_hourly(1, weather_code=[code]), "X")
    assert df["weather_category"].iloc[0] == expected


@pytest.mark.parametrize("temp,band", [(-1, "freezing"), (0, "cold"), (9.9, "cold"), (10, "mild"),
                                       (19.9, "mild"), (20, "warm"), (26.9, "warm"), (27, "hot")])
def test_temp_band_boundaries(temp, band):
    df = from_open_meteo(_hourly(1, temperature_2m=[temp], apparent_temperature=[temp]), "X")
    assert df["temp_band"].iloc[0] == band


def test_rolling_features_and_local_time():
    df = from_open_meteo(_hourly(30), "X")
    assert list(df.columns) == OUTPUT_COLUMNS
    assert df["precip_24h_mm"].iloc[0] == 1.0
    assert df["precip_24h_mm"].iloc[23] == 24.0
    assert df["precip_24h_mm"].iloc[29] == 24.0            # window capped at 24 h
    assert pd.isna(df["temp_change_3h_c"].iloc[2])
    assert df["temp_change_3h_c"].iloc[3] == 1.5
    # 2025-07-01 00:00 UTC is 20:00 EDT on June 30
    assert str(df["ts_local"].iloc[0]) == "2025-06-30 20:00:00"
    assert df["hour_local"].iloc[0] == 20
    assert df["precip_intensity"].iloc[0] == "light"
    assert not df["is_severe"].any()


def test_archive_and_forecast_are_enriched_continuously():
    first, second = _hourly(30), _hourly(30)
    second["hourly"]["time"] = pd.date_range("2025-07-02 06:00", periods=30, freq="h").strftime("%Y-%m-%dT%H:%M").tolist()
    df = from_open_meteo([first, second], "X")
    assert df["ts_utc"].is_unique
    seam = df[df["ts_utc"] == pd.Timestamp("2025-07-02 06:00", tz="UTC")]
    assert seam["precip_24h_mm"].iloc[0] == 24.0             # window spans both responses


def test_severe_flags():
    df = from_open_meteo(_hourly(3, weather_code=[95, 3, 3], wind_gusts_10m=[10, 70, 10],
                                 precipitation=[0, 0, 8.0]), "X")
    assert df["is_severe"].tolist() == [True, True, True]


def test_air_quality_merge():
    air = {"hourly": {"time": _hourly(2)["hourly"]["time"], "pm2_5": [5.0, 6.0],
                      "nitrogen_dioxide": [20.0, 21.0], "ozone": [40.0, 41.0]}}
    df = from_open_meteo(_hourly(2), "X", air)
    assert df["pm25_ugm3"].tolist() == [5.0, 6.0]
    assert (df["source"] == "open_meteo_api").all()


def test_from_fabric_gold_maps_columns():
    gold = enrich(pd.DataFrame({
        "ts_utc": pd.date_range("2025-01-01", periods=4, freq="h"), "location_name": "NYC Central Park",
        "temperature_c": 1.0, "apparent_temperature_c": -2.0, "precipitation_mm": 0.0, "snowfall_cm": 0.0,
        "weather_code": 3, "wind_gusts_kmh": 15.0}))
    gold = gold.drop(columns=["pm25_ugm3"]).assign(pm25_daily_ugm3=7.5, taxi_trips=1234)
    out = from_fabric_gold(gold)
    assert list(out.columns) == OUTPUT_COLUMNS
    assert (out["pm25_ugm3"] == 7.5).all() and (out["source"] == "fabric_gold").all()
