"""One call that does a full data-quality run: load → validate → report → persist."""
from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from pathlib import Path

from . import loaders, report, runner, store

log = logging.getLogger("dq.service")
REPORT_DIR = Path(os.getenv("DQ_REPORT_DIR", Path(__file__).resolve().parents[1] / "reports"))


@dataclass
class Outcome:
    run: runner.RunResult
    summary: str           # Telegram-ready HTML text
    html: str              # full standalone report
    report_path: Path
    stored: bool


def run_checks(datasets: list[str] | None = None, trigger: str = "manual", source: str | None = None) -> Outcome:
    datasets = datasets or loaders.DATASETS
    unknown = set(datasets) - set(loaders.DATASETS)
    if unknown:
        raise ValueError(f"unknown dataset(s): {sorted(unknown)}; choose from {loaders.DATASETS}")
    source = source or os.getenv("DQ_SOURCE", "sample")
    frames = {name: loaders.load(name, source) for name in datasets}
    run = runner.run(frames, trigger=trigger, source=source)
    html = report.html_report(run)
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    path = REPORT_DIR / f"dq_report_{run.run_at:%Y%m%d_%H%M%S}_{run.run_id}.html"
    path.write_text(html, encoding="utf-8")
    stored = store.save(run)
    log.info("run %s finished: success=%s, report=%s, stored=%s", run.run_id, run.success, path.name, stored)
    return Outcome(run, report.telegram_summary(run), html, path, stored)
