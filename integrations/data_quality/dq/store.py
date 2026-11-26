"""Persist DQ runs into Postgres/TimescaleDB so Grafana can chart quality over time (optional)."""
from __future__ import annotations

import logging
import os

from .runner import RunResult

log = logging.getLogger("dq.store")

DDL = """
CREATE TABLE IF NOT EXISTS dq_runs (
    run_id        text        NOT NULL,
    dataset       text        NOT NULL,
    run_at        timestamptz NOT NULL,
    trigger       text,
    source        text,
    rows_checked  bigint,
    evaluated     integer,
    successful    integer,
    unsuccessful  integer,
    success_pct   double precision,
    success       boolean,
    skipped       boolean,
    error         text,
    PRIMARY KEY (run_id, dataset)
);
CREATE TABLE IF NOT EXISTS dq_expectation_results (
    run_id           text    NOT NULL,
    dataset          text    NOT NULL,
    expectation_type text    NOT NULL,
    column_name      text,
    category         text,
    severity         text,
    description      text,
    success          boolean NOT NULL,
    observed_value   text,
    details          text
);
CREATE INDEX IF NOT EXISTS ix_dq_exp_run ON dq_expectation_results (run_id, dataset);
"""


def save(run: RunResult, dsn: str | None = None) -> bool:
    dsn = dsn or os.getenv("DQ_RESULTS_DSN") or os.getenv("TSDB_DSN")
    if not dsn:
        return False
    import psycopg
    try:
        with psycopg.connect(dsn) as conn, conn.cursor() as cur:
            cur.execute(DDL)
            for d in run.datasets:
                cur.execute(
                    "INSERT INTO dq_runs VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                    (run.run_id, d.dataset, run.run_at, run.trigger, run.source, d.rows_checked, d.evaluated,
                     d.successful, d.evaluated - d.successful, d.success_pct, d.success, d.skipped, d.error))
                cur.executemany(
                    "INSERT INTO dq_expectation_results VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                    [(run.run_id, d.dataset, c.expectation, c.column, c.category, c.severity, c.description,
                      c.success, c.observed, c.details) for c in d.checks])
        return True
    except Exception as exc:  # reporting must not fail because the metrics DB is down
        log.warning("could not store DQ results: %s", exc)
        return False
