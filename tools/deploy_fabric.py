"""Deploy the project's Fabric items into a workspace through the Fabric REST API.

Creates (idempotently — existing items with the same name are kept):
  * lakehouses  lh_bronze, lh_silver, lh_gold
  * warehouse   wh_analytics
  * notebooks   fabric/notebooks/*.ipynb (default lakehouse = lh_silver), or updates their content

    pip install azure-identity requests
    python tools/deploy_fabric.py --workspace <workspace-id>            # opens a browser to sign in
    python tools/deploy_fabric.py --workspace <id> --update-notebooks   # push edited notebooks again

Sign-in uses your own Entra ID account (interactive browser, the Azure CLI public client),
so you need Contributor (or higher) on the workspace. Nothing is stored except the MSAL token
cache in your user profile.
"""
from __future__ import annotations

import argparse
import base64
import json
import sys
import time
from pathlib import Path

import requests

API = "https://api.fabric.microsoft.com/v1"
ROOT = Path(__file__).resolve().parents[1]
NOTEBOOK_DIR = ROOT / "fabric" / "notebooks"
LAKEHOUSES = ["lh_bronze", "lh_silver", "lh_gold"]
WAREHOUSE = "wh_analytics"
DEFAULT_LAKEHOUSE = "lh_silver"


AUTH_RECORD = Path.home() / ".fabric_deploy_auth.json"   # account id only, no secrets
FABRIC_SCOPE = "https://api.fabric.microsoft.com/.default"


def credential():
    """Browser sign-in once; later runs reuse the cached refresh token silently."""
    from azure.identity import (AuthenticationRecord, InteractiveBrowserCredential,
                                TokenCachePersistenceOptions)
    cache = TokenCachePersistenceOptions(name="fabric_deploy")
    if AUTH_RECORD.exists():
        record = AuthenticationRecord.deserialize(AUTH_RECORD.read_text(encoding="utf-8"))
        return InteractiveBrowserCredential(cache_persistence_options=cache, authentication_record=record)
    cred = InteractiveBrowserCredential(cache_persistence_options=cache)
    AUTH_RECORD.write_text(cred.authenticate(scopes=[FABRIC_SCOPE]).serialize(), encoding="utf-8")
    return cred


def get_token(scope: str = FABRIC_SCOPE) -> str:
    return credential().get_token(scope).token


class Fabric:
    def __init__(self, token: str, workspace: str):
        self.s = requests.Session()
        self.s.headers.update({"Authorization": f"Bearer {token}", "Content-Type": "application/json"})
        self.ws = workspace

    def call(self, method: str, path: str, body: dict | None = None) -> dict | None:
        url = path if path.startswith("http") else f"{API}{path}"
        for attempt in range(6):
            r = self.s.request(method, url, data=json.dumps(body) if body is not None else None, timeout=120)
            if r.status_code == 429:
                time.sleep(int(r.headers.get("Retry-After", 2 ** attempt)))
                continue
            if r.status_code == 202:                       # long-running operation
                return self._wait(r)
            if r.status_code >= 400:
                raise RuntimeError(f"{method} {url} -> {r.status_code}: {r.text[:600]}")
            return r.json() if r.content else None
        raise RuntimeError(f"{method} {url} kept returning 429")

    def _wait(self, r: requests.Response) -> dict | None:
        location = r.headers.get("Location")
        delay = int(r.headers.get("Retry-After", 3))
        for _ in range(100):
            time.sleep(delay)
            op = self.s.get(location, timeout=60)
            state = op.json() if op.content else {}
            status = state.get("status")
            if status == "Succeeded":
                result = self.s.get(location.rstrip("/") + "/result", timeout=60)
                return result.json() if result.status_code == 200 and result.content else state
            if status in ("Failed", "Undefined"):
                raise RuntimeError(f"operation failed: {json.dumps(state)[:600]}")
        raise TimeoutError(location)

    def items(self) -> list[dict]:
        out, url = [], f"/workspaces/{self.ws}/items"
        while url:
            page = self.call("GET", url)
            out += page.get("value", [])
            url = page.get("continuationUri")
        return out


def notebook_definition(path: Path, lakehouse_id: str | None, workspace: str) -> dict:
    nb = json.loads(path.read_text(encoding="utf-8"))
    if lakehouse_id:
        nb.setdefault("metadata", {})["dependencies"] = {"lakehouse": {
            "default_lakehouse": lakehouse_id, "default_lakehouse_name": DEFAULT_LAKEHOUSE,
            "default_lakehouse_workspace_id": workspace,
            "known_lakehouses": [{"id": lakehouse_id}]}}
    payload = base64.b64encode(json.dumps(nb, ensure_ascii=False).encode("utf-8")).decode()
    return {"format": "ipynb", "parts": [
        {"path": "notebook-content.ipynb", "payload": payload, "payloadType": "InlineBase64"}]}


def main() -> int:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--workspace", required=True, help="workspace id (the GUID after /groups/ in the URL)")
    p.add_argument("--update-notebooks", action="store_true", help="overwrite content of existing notebooks")
    args = p.parse_args()

    print("Opening the browser for sign-in …", flush=True)
    fx = Fabric(get_token(), args.workspace)
    ws = fx.call("GET", f"/workspaces/{args.workspace}")
    print(f"workspace: {ws['displayName']} (capacity: {ws.get('capacityId') or 'NONE – assign a trial/capacity!'})")

    existing = {(i["type"], i["displayName"]): i for i in fx.items()}

    for name in LAKEHOUSES:
        if ("Lakehouse", name) in existing:
            print(f"  = Lakehouse {name} exists")
            continue
        item = fx.call("POST", f"/workspaces/{args.workspace}/lakehouses",
                       {"displayName": name, "description": f"{name.split('_')[1].title()} layer (medallion)"})
        existing[("Lakehouse", name)] = item
        print(f"  + Lakehouse {name}")

    if ("Warehouse", WAREHOUSE) in existing:
        print(f"  = Warehouse {WAREHOUSE} exists")
    else:
        item = fx.call("POST", f"/workspaces/{args.workspace}/warehouses",
                       {"displayName": WAREHOUSE, "description": "Star schema for reporting"})
        existing[("Warehouse", WAREHOUSE)] = item
        print(f"  + Warehouse {WAREHOUSE}")

    if not any(t == "Lakehouse" and n == DEFAULT_LAKEHOUSE and i and i.get("id") for (t, n), i in existing.items()):
        existing = {(i["type"], i["displayName"]): i for i in fx.items()}
    lakehouse_id = (existing.get(("Lakehouse", DEFAULT_LAKEHOUSE)) or {}).get("id")

    for path in sorted(NOTEBOOK_DIR.glob("nb_*.ipynb")):
        name = path.stem
        definition = notebook_definition(path, lakehouse_id, args.workspace)
        current = existing.get(("Notebook", name))
        if current and not args.update_notebooks:
            print(f"  = Notebook {name} exists (use --update-notebooks to overwrite)")
            continue
        if current:
            fx.call("POST", f"/workspaces/{args.workspace}/notebooks/{current['id']}/updateDefinition",
                    {"definition": definition})
            print(f"  ~ Notebook {name} updated")
        else:
            fx.call("POST", f"/workspaces/{args.workspace}/notebooks",
                    {"displayName": name, "definition": definition})
            print(f"  + Notebook {name}")

    print("\nItems now in the workspace:")
    for i in sorted(fx.items(), key=lambda i: (i["type"], i["displayName"])):
        print(f"  {i['type']:<20} {i['displayName']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
