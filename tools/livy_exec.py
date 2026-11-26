"""Debug helper: run PySpark code in a Fabric Spark session via the Livy API and print the output.

    python tools/livy_exec.py --workspace <id> --file snippet.py          # new session
    python tools/livy_exec.py --workspace <id> --session <sid> --code "spark.range(3).show()"
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

import requests

from deploy_fabric import API, get_token

LIVY = "livyapi/versions/2023-12-01"


def main() -> int:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    p = argparse.ArgumentParser()
    p.add_argument("--workspace", required=True)
    p.add_argument("--lakehouse", default="lh_silver")
    p.add_argument("--session")
    p.add_argument("--code")
    p.add_argument("--file")
    p.add_argument("--close", action="store_true")
    args = p.parse_args()

    s = requests.Session()
    s.headers.update({"Authorization": f"Bearer {get_token()}", "Content-Type": "application/json"})
    lhs = s.get(f"{API}/workspaces/{args.workspace}/lakehouses", timeout=60).json()["value"]
    lh = next(x for x in lhs if x["displayName"] == args.lakehouse)["id"]
    base = f"{API}/workspaces/{args.workspace}/lakehouses/{lh}/{LIVY}/sessions"

    sid = args.session
    if not sid:
        r = s.post(base, data=json.dumps({"name": "debug"}), timeout=60)
        if r.status_code >= 300:
            print("create session:", r.status_code, r.text[:800])
            return 1
        sid = r.json()["id"]
        print("session", sid, flush=True)
    for _ in range(120):
        st = s.get(f"{base}/{sid}", timeout=60).json()
        state = st.get("state")
        if state == "idle":
            break
        if state in ("dead", "error", "killed"):
            print("session state", state, json.dumps(st)[:1500])
            return 1
        time.sleep(5)
    print("session ready:", sid, flush=True)

    code = args.code or (Path(args.file).read_text(encoding="utf-8") if args.file else None)
    if code:
        r = s.post(f"{base}/{sid}/statements", data=json.dumps({"code": code, "kind": "pyspark"}), timeout=60)
        if r.status_code >= 300:
            print("statement:", r.status_code, r.text[:800])
            return 1
        stid = r.json()["id"]
        while True:
            st = s.get(f"{base}/{sid}/statements/{stid}", timeout=60).json()
            if st.get("state") in ("available", "error", "cancelled"):
                out = st.get("output") or {}
                if out.get("status") == "ok":
                    print(out.get("data", {}).get("text/plain", ""))
                else:
                    print("ERROR:", out.get("ename"), out.get("evalue"))
                    print("".join(out.get("traceback") or []))
                break
            time.sleep(3)
    if args.close:
        s.delete(f"{base}/{sid}", timeout=60)
        print("session closed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
