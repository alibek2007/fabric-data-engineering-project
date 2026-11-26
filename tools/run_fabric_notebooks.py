"""Run Fabric notebooks remotely (Fabric Job Scheduler REST API) and wait for each to finish.

    python tools/run_fabric_notebooks.py --workspace <id> nb_01_bronze_ingest_taxi -p start_month=2025-06
    python tools/run_fabric_notebooks.py --workspace <id> nb_10_silver_taxi nb_12_silver_economy

Notebooks run sequentially in the given order; ``-p name=value`` parameters are passed to every
notebook in the call (they override the cell tagged ``parameters``). Stops at the first failure.
"""
from __future__ import annotations

import argparse
import sys
import time
from datetime import datetime

import requests

from deploy_fabric import API, get_token

TERMINAL = {"Completed", "Failed", "Cancelled", "Deduped"}


def parse_value(raw: str):
    if raw.lower() in ("true", "false"):
        return raw.lower() == "true", "bool"
    try:
        return int(raw), "int"
    except ValueError:
        return raw, "string"


def run(session: requests.Session, workspace: str, item_id: str, name: str, params: dict) -> str:
    body = {"executionData": {"parameters": {
        k: {"value": v, "type": t} for k, (v, t) in params.items()}}} if params else {}
    r = session.post(f"{API}/workspaces/{workspace}/items/{item_id}/jobs/instances?jobType=RunNotebook",
                     json=body, timeout=60)
    if r.status_code != 202:
        raise RuntimeError(f"start {name}: {r.status_code} {r.text[:400]}")
    location = r.headers["Location"]
    started = time.time()
    last = None
    while True:
        time.sleep(15)
        job = session.get(location, timeout=60).json()
        status = job.get("status")
        if status != last:
            print(f"  [{datetime.now():%H:%M:%S}] {name}: {status}", flush=True)
            last = status
        if status in TERMINAL:
            mins = (time.time() - started) / 60
            if status != "Completed":
                reason = job.get("failureReason") or {}
                print(f"  ✘ {name} {status} after {mins:.1f} min: {reason.get('errorCode')} — {reason.get('message')}")
            else:
                print(f"  ✔ {name} completed in {mins:.1f} min")
            return status


def latest_error_log(workspace: str, notebook: str, since: float) -> str | None:
    """Download the newest Files/_logs/<notebook>_*.txt written by nb_00_config's error hook."""
    api = requests.Session()
    api.headers["Authorization"] = f"Bearer {get_token()}"
    lakehouses = api.get(f"{API}/workspaces/{workspace}/lakehouses", timeout=60).json().get("value", [])
    lh_id = next((x["id"] for x in lakehouses if x["displayName"] == "lh_bronze"), None)
    if not lh_id:
        return None
    s = requests.Session()
    s.headers.update({"Authorization": f"Bearer {get_token('https://storage.azure.com/.default')}",
                      "x-ms-version": "2023-11-03"})
    base = f"https://onelake.dfs.fabric.microsoft.com/{workspace}"   # GUID workspace → GUID item path
    r = s.get(base, params={"resource": "filesystem", "recursive": "false",
                            "directory": f"{lh_id}/Files/_logs"}, timeout=60)
    if r.status_code != 200:
        return None
    paths = [p for p in r.json().get("paths", [])
             if p["name"].split("/")[-1].startswith(notebook + "_")]
    if not paths:
        return None
    newest = max(paths, key=lambda p: p["name"])
    return s.get(f"{base}/{newest['name']}", timeout=60).text


def main() -> int:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--workspace", required=True)
    p.add_argument("notebooks", nargs="+")
    p.add_argument("-p", "--param", action="append", default=[], help="name=value (repeatable)")
    args = p.parse_args()
    params = {k: parse_value(v) for k, v in (x.split("=", 1) for x in args.param)}

    s = requests.Session()
    s.headers["Authorization"] = f"Bearer {get_token()}"
    items = s.get(f"{API}/workspaces/{args.workspace}/items?type=Notebook", timeout=60).json()["value"]
    by_name = {i["displayName"]: i["id"] for i in items}
    for name in args.notebooks:
        if name not in by_name:
            print(f"notebook {name} not found in workspace")
            return 2
        s.headers["Authorization"] = f"Bearer {get_token()}"     # refresh for long chains
        started = time.time()
        if run(s, args.workspace, by_name[name], name, params) != "Completed":
            log = latest_error_log(args.workspace, name, started)
            print("\n----- error log -----\n" + (log or "(no log found in lh_bronze/Files/_logs)"))
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
