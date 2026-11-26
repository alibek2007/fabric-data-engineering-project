"""CLI for the data-quality run (cron, CI, the pipeline, or ad-hoc).

    python run_dq.py                                  # all datasets, DQ_SOURCE (default: sample)
    python run_dq.py taxi_trips fx_rates --source fabric
    python run_dq.py --notify                         # also push the report to TELEGRAM_CHAT_IDS
    python run_dq.py --fail-on-error                  # exit code 1 when an error-level check fails
"""
from __future__ import annotations

import argparse
import logging
import os
import sys

from dq import loaders, notify, service


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("datasets", nargs="*", metavar="DATASET",
                   help=f"any of {', '.join(loaders.DATASETS)} (default: all)")
    p.add_argument("--source", choices=["sample", "fabric"], default=None)
    p.add_argument("--notify", action="store_true", help="send summary + HTML report via Telegram")
    p.add_argument("--fail-on-error", action="store_true")
    args = p.parse_args()
    for stream in (sys.stdout, sys.stderr):      # Windows consoles default to cp1252
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    for noisy in ("great_expectations", "urllib3", "httpx"):
        logging.getLogger(noisy).setLevel(logging.WARNING)

    out = service.run_checks(args.datasets or None, trigger="cli", source=args.source)
    for d in out.run.datasets:
        status = "SKIP" if d.skipped else "ERROR" if d.error else "PASS" if d.success else "FAIL"
        print(f"{status:5} {d.dataset:12} {d.successful:>3}/{d.evaluated:<3} {d.success_pct:6.1f}%  {d.error or ''}")
        for c in d.failed_errors + d.failed_warnings:
            print(f"        {'✘' if c.severity == 'error' else '!'} {c.description} → {c.observed}")
    print(f"\nreport: {out.report_path}")

    if args.notify:
        token, chats = os.getenv("TELEGRAM_BOT_TOKEN"), os.getenv("TELEGRAM_CHAT_IDS", "")
        if not token or not chats:
            print("TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_IDS not set – skipping notification", file=sys.stderr)
        else:
            notify.send_report(token, [c.strip() for c in chats.split(",") if c.strip()],
                               out.summary, out.html, out.report_path.name)
    return 1 if (args.fail_on_error and not out.run.success) else 0


if __name__ == "__main__":
    sys.exit(main())
