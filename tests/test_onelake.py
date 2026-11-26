"""OneLake reader: URI building and filtered Delta scans (exercised on a local Delta table)."""
import pandas as pd
import pytest

deltalake = pytest.importorskip("deltalake")

from common import onelake  # noqa: E402


def test_table_uri_names_and_guids():
    assert onelake.table_uri("ws", "lh_gold", "t") == \
        "abfss://ws@onelake.dfs.fabric.microsoft.com/lh_gold.Lakehouse/Tables/t"
    guid = "0d1c2b3a-1111-2222-3333-444455556666"
    assert onelake.table_uri(guid, guid, "t").endswith(f"/{guid}/Tables/t")
    with pytest.raises(ValueError):                 # OneLake answers 400 to mixed GUID + name paths
        onelake.table_uri(guid, "lh_gold", "t")


def test_read_table_with_filters(tmp_path, monkeypatch):
    df = pd.DataFrame({"ts_utc": pd.date_range("2025-01-01", periods=10, freq="h"), "v": range(10)})
    deltalake.write_deltalake(str(tmp_path / "t"), df)
    monkeypatch.setattr(onelake, "table_uri", lambda w, l, t: str(tmp_path / t))
    monkeypatch.setattr(onelake, "storage_options", lambda: {})
    out = onelake.read_table("ws", "lh", "t", columns=["v"], filters=[("ts_utc", ">", pd.Timestamp("2025-01-01 06:00"))])
    assert out["v"].tolist() == [7, 8, 9]
    assert len(onelake.read_table("ws", "lh", "t", limit=3)) == 3


def test_service_principal_options(monkeypatch):
    for k, v in {"AZURE_TENANT_ID": "t", "AZURE_CLIENT_ID": "c", "AZURE_CLIENT_SECRET": "s"}.items():
        monkeypatch.setenv(k, v)
    opts = onelake.storage_options()
    assert opts["use_fabric_endpoint"] == "true" and opts["azure_client_id"] == "c"
