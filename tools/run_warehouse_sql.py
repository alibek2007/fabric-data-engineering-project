"""Execute T-SQL script files against a Fabric Warehouse (batches split on GO, like SSMS).

    pip install mssql-python azure-identity requests
    python tools/run_warehouse_sql.py --workspace <id> fabric/warehouse/01_create_star_schema.sql …
    python tools/run_warehouse_sql.py --workspace <id> --query "EXEC dbo.usp_load_star_schema"

Authenticates with the same browser sign-in as deploy_fabric.py (Entra ID access token).
"""
from __future__ import annotations

import argparse
import re
import struct
import sys
from pathlib import Path

import requests

from deploy_fabric import API, get_token

SQL_COPT_SS_ACCESS_TOKEN = 1256


def connect(workspace: str, warehouse: str):
    import mssql_python
    s = requests.Session()
    s.headers["Authorization"] = f"Bearer {get_token()}"
    whs = s.get(f"{API}/workspaces/{workspace}/warehouses", timeout=60).json()["value"]
    wh = next(w for w in whs if w["displayName"] == warehouse)
    server = wh["properties"]["connectionString"]
    token = get_token("https://database.windows.net/.default").encode("utf-16-le")
    conn = mssql_python.connect(
        f"Server={server},1433;Database={warehouse};Encrypt=yes;TrustServerCertificate=no;",
        attrs_before={SQL_COPT_SS_ACCESS_TOKEN: struct.pack(f"<I{len(token)}s", len(token), token)},
        autocommit=True)
    return conn


def batches(sql: str) -> list[str]:
    return [b.strip() for b in re.split(r"^\s*GO\s*;?\s*$", sql, flags=re.MULTILINE | re.IGNORECASE) if b.strip()]


def execute(conn, sql: str, label: str) -> None:
    cur = conn.cursor()
    for i, batch in enumerate(batches(sql), 1):
        first = next((ln.strip() for ln in batch.splitlines() if ln.strip() and not ln.strip().startswith(("--", "/*", "*"))), "")
        try:
            cur.execute(batch)
        except Exception as exc:
            print(f"  ✘ {label} batch {i} ({first[:70]}): {exc}")
            raise
        print(f"  ✔ {label} batch {i}: {first[:80]}")
        while True:                                     # print any result sets
            if cur.description:
                cols = [c[0] for c in cur.description]
                rows = cur.fetchall()
                print("     " + " | ".join(cols))
                for row in rows[:40]:
                    print("     " + " | ".join("" if v is None else str(v) for v in row))
                if len(rows) > 40:
                    print(f"     … {len(rows) - 40} more rows")
            if not cur.nextset():
                break


def main() -> int:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--workspace", required=True)
    p.add_argument("--warehouse", default="wh_analytics")
    p.add_argument("--query", action="append", default=[])
    p.add_argument("files", nargs="*")
    args = p.parse_args()
    conn = connect(args.workspace, args.warehouse)
    for f in args.files:
        execute(conn, Path(f).read_text(encoding="utf-8"), Path(f).name)
    for q in args.query:
        execute(conn, q, "query")
    return 0


if __name__ == "__main__":
    sys.exit(main())
