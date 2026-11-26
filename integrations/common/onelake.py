"""Read Delta tables from Microsoft Fabric OneLake outside of Fabric.

OneLake speaks the ADLS Gen2 protocol, so the `deltalake` (delta-rs) reader works with
``use_fabric_endpoint``. Authentication, in order of preference:

1. Service principal — AZURE_TENANT_ID / AZURE_CLIENT_ID / AZURE_CLIENT_SECRET
   (the app must be a Member/Contributor of the workspace and the tenant setting
   "Service principals can use Fabric APIs" must be enabled);
2. anything ``azure.identity.DefaultAzureCredential`` finds (``az login``, managed identity …).
"""
from __future__ import annotations

import os
from typing import Iterable

import pandas as pd

ONELAKE_HOST = "onelake.dfs.fabric.microsoft.com"


def table_uri(workspace: str, lakehouse: str, table: str) -> str:
    """OneLake rejects mixed addressing: use names for BOTH workspace and lakehouse
    (e.g. fabric-mobility-aq / lh_gold) or GUIDs for BOTH."""
    if _is_guid(workspace) != _is_guid(lakehouse.removesuffix(".Lakehouse")):
        raise ValueError("FABRIC_WORKSPACE and the lakehouse must both be names or both be GUIDs "
                         f"(got workspace={workspace!r}, lakehouse={lakehouse!r})")
    item = lakehouse if lakehouse.endswith(".Lakehouse") or _is_guid(lakehouse) else f"{lakehouse}.Lakehouse"
    return f"abfss://{workspace}@{ONELAKE_HOST}/{item}/Tables/{table}"


def _is_guid(value: str) -> bool:
    return len(value) == 36 and value.count("-") == 4


def storage_options() -> dict:
    opts = {"use_fabric_endpoint": "true"}
    tenant, client, secret = (os.getenv(k) for k in ("AZURE_TENANT_ID", "AZURE_CLIENT_ID", "AZURE_CLIENT_SECRET"))
    if tenant and client and secret:
        opts.update(azure_tenant_id=tenant, azure_client_id=client, azure_client_secret=secret)
        return opts
    from azure.identity import DefaultAzureCredential  # lazy: only needed without a service principal
    token = DefaultAzureCredential().get_token("https://storage.azure.com/.default").token
    opts["bearer_token"] = token
    return opts


def read_table(workspace: str, lakehouse: str, table: str, columns: Iterable[str] | None = None,
               filters: list | None = None, limit: int | None = None) -> pd.DataFrame:
    """Load a OneLake Delta table (optionally projected / filtered) into pandas."""
    from deltalake import DeltaTable

    dt = DeltaTable(table_uri(workspace, lakehouse, table), storage_options=storage_options())
    dataset = dt.to_pyarrow_dataset()
    expr = None
    if filters:
        import pyarrow.compute as pc
        for col, op, value in filters:
            field = pc.field(col)
            clause = {">": field > value, ">=": field >= value, "<": field < value,
                      "<=": field <= value, "==": field == value}[op]
            expr = clause if expr is None else expr & clause
    scanner = dataset.scanner(columns=list(columns) if columns else None, filter=expr)
    tbl = scanner.head(limit) if limit else scanner.to_table()
    return tbl.to_pandas()
