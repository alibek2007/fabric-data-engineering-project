"""Great Expectations suites: every check is valid GX, clean data passes, corrupted data fails."""
from datetime import date, timedelta

import numpy as np
import pandas as pd
import pytest

great_expectations = pytest.importorskip("great_expectations")
import great_expectations.expectations as gxe  # noqa: E402

from dq import report, runner  # noqa: E402
from dq.suites import all_specs  # noqa: E402


def test_all_expectation_classes_exist():
    for spec in all_specs().values():
        for check in spec.checks:
            getattr(gxe, check.expectation)(**check.kwargs)      # raises on bad class / kwargs


def _fx(days=400):
    d = pd.date_range(end=pd.Timestamp(date.today()), periods=days, freq="D")
    rate = 1.08 + 0.01 * np.sin(np.arange(days) / 30)
    return pd.DataFrame({"fx_date": d, "usd_per_eur": rate, "eur_per_usd": 1 / rate,
                         "is_published_rate": d.day_of_week < 5})


def _gdp():
    rows = []
    for iso in ["USA", "DEU", "GBR", "CHN"]:
        g = 1e12
        for y in range(2005, 2024):
            g *= 1.03
            rows.append({"country_iso3": iso, "country_name": iso, "year": y, "gdp_usd": g, "gdp_growth_pct": 3.0})
    return pd.DataFrame(rows)


def _taxi(n=20_000, seed=1):
    rng = np.random.default_rng(seed)
    pickup = pd.Timestamp("2025-06-01") + pd.to_timedelta(rng.integers(0, 30 * 24 * 3600, n), unit="s")
    minutes = rng.gamma(3, 5, n) + 2
    dist = rng.gamma(2, 1.5, n) + 0.1
    fare = 3 + dist * 3.5 + minutes * 0.5
    return pd.DataFrame({
        "pickup_ts": pickup, "dropoff_ts": pickup + pd.to_timedelta(minutes, unit="m"),
        "passenger_count": rng.integers(1, 5, n), "trip_distance": dist,
        "pu_location_id": rng.integers(1, 266, n), "do_location_id": rng.integers(1, 266, n),
        "payment_type": rng.choice([1, 2], n), "fare_amount": fare, "tip_amount": fare * 0.1,
        "total_amount": fare * 1.25 + 2.5, "trip_duration_min": minutes})


def test_clean_data_passes_and_skips_are_reported():
    frames = {"fx_rates": _fx(), "gdp": _gdp(), "taxi_trips": _taxi(),
              "air_quality": type("SkipDataset", (Exception,), {})("no key")}
    run = runner.run(frames, trigger="test", source="unit")
    by = {d.dataset: d for d in run.datasets}
    for name in ("fx_rates", "gdp", "taxi_trips"):
        failed = [(c.description, c.observed) for c in by[name].checks if not c.success]
        assert by[name].success, f"{name}: {failed}"
    assert by["air_quality"].skipped and by["air_quality"].success
    assert run.success


def test_corrupted_taxi_data_is_caught():
    df = _taxi()
    df.loc[:499, "fare_amount"] = -10                    # 2.5 % negative fares
    df.loc[500:999, "dropoff_ts"] = df.loc[500:999, "pickup_ts"] - pd.Timedelta(minutes=5)
    df.loc[1000:1099, "pu_location_id"] = None
    run = runner.run({"taxi_trips": df}, trigger="test", source="unit")
    failed = {c.description for c in run.datasets[0].failed_errors}
    assert "Fare between $0 and $500 (99.9 %)" in failed
    assert "Drop-off happens after pick-up (99.9 %)" in failed
    assert "`pu_location_id` is never null" in failed
    assert not run.success


def test_stale_fx_rates_fail_freshness():
    stale = _fx()
    stale["fx_date"] = stale["fx_date"] - timedelta(days=30)
    run = runner.run({"fx_rates": stale}, trigger="test", source="unit")
    assert any(c.category == "freshness" and not c.success for c in run.datasets[0].checks)


def test_reports_render():
    run = runner.run({"gdp": _gdp(), "fx_rates": RuntimeError("HTTP 503")}, trigger="test", source="unit")
    text = report.telegram_summary(run)
    assert len(text) < 4096 and "World Bank GDP" in text and "error" in text
    html = report.html_report(run)
    assert html.startswith("<!doctype html>") and 'id="gdp"' in html
