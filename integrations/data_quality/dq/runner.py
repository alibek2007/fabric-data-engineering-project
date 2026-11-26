"""Run the declarative suites with Great Expectations (GX Core 1.x) on pandas or Spark frames."""
from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from .suites import DatasetSpec, all_specs

log = logging.getLogger("dq.runner")


@dataclass
class CheckResult:
    expectation: str
    column: str | None
    description: str
    category: str
    severity: str
    success: bool
    observed: str
    details: str


@dataclass
class DatasetResult:
    dataset: str
    title: str
    rows_checked: int
    checks: list[CheckResult] = field(default_factory=list)
    error: str | None = None
    skipped: bool = False          # intentionally not checked (missing key / source)

    @property
    def evaluated(self) -> int:
        return len(self.checks)

    @property
    def successful(self) -> int:
        return sum(c.success for c in self.checks)

    @property
    def failed_errors(self) -> list[CheckResult]:
        return [c for c in self.checks if not c.success and c.severity == "error"]

    @property
    def failed_warnings(self) -> list[CheckResult]:
        return [c for c in self.checks if not c.success and c.severity == "warning"]

    @property
    def success(self) -> bool:
        return self.skipped or (self.error is None and not self.failed_errors)

    @property
    def success_pct(self) -> float:
        return round(100.0 * self.successful / self.evaluated, 2) if self.evaluated else 0.0


@dataclass
class RunResult:
    run_id: str
    run_at: datetime
    trigger: str
    source: str
    datasets: list[DatasetResult]

    @property
    def success(self) -> bool:
        return all(d.success for d in self.datasets)


# --------------------------------------------------------------------------- derived columns
def prepare(name: str, df):
    """Add helper columns some expectations rely on (age_days, pct_change_abs)."""
    if _is_spark(df):
        from pyspark.sql import Window, functions as F
        if name == "air_quality":
            df = df.withColumn("age_days", F.datediff(F.current_date(), F.col("measure_date")))
        elif name == "weather":
            df = df.withColumn("age_days", F.datediff(F.current_date(), F.to_date("ts_utc")))
        elif name == "fx_rates":
            published = df.filter(F.col("is_published_rate")) if "is_published_rate" in df.columns else df
            w = Window.orderBy("fx_date")
            moves = published.withColumn("pct_change_abs", F.abs(
                100 * (F.col("usd_per_eur") / F.lag("usd_per_eur").over(w) - 1))).select("fx_date", "pct_change_abs")
            age = published.agg(F.datediff(F.current_date(), F.max("fx_date")).alias("age_days"))
            df = df.join(moves, "fx_date", "left").crossJoin(age)
        return df

    import pandas as pd
    df = df.copy()
    today = pd.Timestamp.now(tz="UTC").tz_localize(None).normalize()
    if name == "air_quality":
        df["age_days"] = (today - pd.to_datetime(df["measure_date"])).dt.days
    elif name == "weather":
        ts = pd.to_datetime(df["ts_utc"], utc=True).dt.tz_localize(None)
        df["age_days"] = (today - ts.dt.normalize()).dt.days
    elif name == "fx_rates":
        df["fx_date"] = pd.to_datetime(df["fx_date"])
        df = df.sort_values("fx_date")
        pub = df[df["is_published_rate"]] if "is_published_rate" in df else df
        moves = (pub["usd_per_eur"].pct_change().abs() * 100).rename("pct_change_abs")
        df = df.join(moves)
        df["age_days"] = (today - pub["fx_date"].max()).days if len(pub) else None
    return df


def _is_spark(df) -> bool:
    return type(df).__module__.startswith("pyspark")


# ------------------------------------------------------------------------------- execution
def run(frames: dict[str, Any], trigger: str = "manual", source: str = "unknown",
        specs: dict[str, DatasetSpec] | None = None, result_format: str = "SUMMARY") -> RunResult:
    """Validate each dataframe against its suite. Missing/failed loads are reported, not raised."""
    import great_expectations as gx
    import great_expectations.expectations as gxe

    engine = "spark" if any(_is_spark(f) for f in frames.values() if f is not None) else "pandas"
    specs = specs or all_specs(engine)
    context = gx.get_context(mode="ephemeral")
    try:  # silence tqdm "Calculating Metrics" bars (they flood bot/container logs)
        from great_expectations.data_context.types.base import ProgressBarsConfig
        context.variables.progress_bars = ProgressBarsConfig(globally=False)
    except Exception:  # pragma: no cover - config location differs between GX releases
        pass
    datasource = context.data_sources.add_spark("spark") if engine == "spark" else context.data_sources.add_pandas("pandas")
    run_id = uuid.uuid4().hex[:12]
    results: list[DatasetResult] = []

    for name, frame in frames.items():
        spec = specs[name]
        if isinstance(frame, Exception) or frame is None:
            skipped = type(frame).__name__ == "SkipDataset"
            msg = str(frame) if skipped else (f"{type(frame).__name__}: {frame}" if frame is not None else "no data loaded")
            results.append(DatasetResult(name, spec.title, 0, error=msg, skipped=skipped))
            continue
        try:
            df = prepare(name, frame)
            rows = df.count() if engine == "spark" else len(df)
            asset = datasource.add_dataframe_asset(name=name)
            batch_def = asset.add_batch_definition_whole_dataframe(f"{name}_batch")
            suite = context.suites.add(gx.ExpectationSuite(name=f"{name}_suite"))
            for check in spec.checks:
                expectation_cls = getattr(gxe, check.expectation)
                suite.add_expectation(expectation_cls(**check.kwargs, meta={
                    "description": check.description, "category": check.category, "severity": check.severity}))
            vd = context.validation_definitions.add(gx.ValidationDefinition(name=f"{name}_vd", data=batch_def, suite=suite))
            res = vd.run(batch_parameters={"dataframe": df}, result_format=result_format)
            results.append(DatasetResult(name, spec.title, rows, [_to_check(r) for r in res.results]))
            log.info("%s: %s/%s expectations passed", name, results[-1].successful, results[-1].evaluated)
        except Exception as exc:  # one broken dataset must not hide the others
            log.exception("validation of %s failed", name)
            results.append(DatasetResult(name, spec.title, 0, error=f"{type(exc).__name__}: {exc}"))

    return RunResult(run_id, datetime.now(timezone.utc), trigger, source, results)


def _to_check(r) -> CheckResult:
    cfg = r.expectation_config
    meta = cfg.meta or {}
    kwargs = cfg.kwargs or {}
    res = r.result or {}
    column = kwargs.get("column") or ", ".join(kwargs.get("column_list", []) or
                                               [k for k in (kwargs.get("column_A"), kwargs.get("column_B")) if k]) or None
    if r.exception_info and r.exception_info.get("raised_exception"):
        observed, details = "error", str(r.exception_info.get("exception_message"))[:300]
    elif "observed_value" in res:
        observed, details = _fmt(res["observed_value"]), _expected(kwargs)
    else:
        pct = res.get("unexpected_percent")
        observed = f"{res.get('unexpected_count', 0):,} unexpected ({pct:.3f} %)" if pct is not None else "—"
        sample = res.get("partial_unexpected_list") or []
        examples = ", ".join(_short(x) for x in sample[:3])
        details = (_expected(kwargs) + (f"; e.g. {examples}" if sample else "")).strip("; ")
    return CheckResult(cfg.type, column, meta.get("description", cfg.type), meta.get("category", "other"),
                       meta.get("severity", "error"), bool(r.success), observed, details)


def _expected(kwargs: dict) -> str:
    parts = []
    if "min_value" in kwargs or "max_value" in kwargs:
        parts.append(f"expected [{_fmt(kwargs.get('min_value'))} … {_fmt(kwargs.get('max_value'))}]")
    if "value_set" in kwargs:
        parts.append(f"allowed {kwargs['value_set']}")
    if "quantile_ranges" in kwargs:
        q = kwargs["quantile_ranges"]
        parts.append("quantiles " + ", ".join(f"q{int(a * 100)}∈{b}" for a, b in zip(q["quantiles"], q["value_ranges"])))
    if kwargs.get("mostly") is not None:
        parts.append(f"mostly ≥ {kwargs['mostly']:.1%}")
    return "; ".join(parts)


def _fmt(v) -> str:
    if v is None:
        return "–"
    if isinstance(v, float):
        return f"{v:,.4g}"
    if isinstance(v, dict) and "quantiles" in v:
        return ", ".join(f"q{int(a * 100)}={b:.3g}" for a, b in zip(v["quantiles"], v["values"]))
    return str(v)[:200]


def _short(v) -> str:
    """Compact rendering of an unexpected value (numpy scalars, timestamps, pairs)."""
    import numpy as np
    if isinstance(v, (tuple, list)):
        return "(" + ", ".join(_short(x) for x in v) + ")"
    if isinstance(v, np.datetime64):
        return str(v.astype("datetime64[s]")).replace("T", " ")
    if isinstance(v, np.generic):
        v = v.item()
    if isinstance(v, float):
        return "NaN" if v != v else f"{v:g}"
    return str(v)[:40]
