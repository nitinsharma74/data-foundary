import sys
from unittest.mock import MagicMock, patch

import pytest

# Stub pyspark only while importing, so the tests need no Spark.
with patch.dict(sys.modules, {"pyspark": MagicMock(), "pyspark.sql": MagicMock()}):
    import load_incidents as loader

TABLE = "workspace.dev.incidents"
PRINCIPAL = "12345678-1234-1234-1234-123456789abc"


def test_fixture_reads_cleanly():
    df = loader._read_fixture(loader._fixture_path())
    assert list(df.columns) == list(loader.COLUMNS)
    assert len(df) > 0
    assert set(df["status"]) <= {"open", "acknowledged", "resolved"}
    assert set(df["severity"]) <= {"SEV1", "SEV2", "SEV3", "SEV4"}
    assert "NA" in set(df["region"])


def test_duplicate_ids_are_rejected(tmp_path):
    header, row = loader._fixture_path().read_text().splitlines()[:2]
    path = tmp_path / "incidents.csv"
    path.write_text("\n".join([header, row, row]))
    with pytest.raises(ValueError, match="duplicate"):
        loader._read_fixture(path)


def test_load_only_inserts_and_grants(monkeypatch):
    session = MagicMock()
    monkeypatch.setattr(loader, "SparkSession", session)
    spark = session.builder.getOrCreate.return_value

    loader.load_incidents(TABLE, PRINCIPAL)

    statements = [c.args[0] for c in spark.sql.call_args_list]
    merge = next(s for s in statements if "MERGE" in s)
    assert "WHEN NOT MATCHED THEN INSERT *" in merge
    assert "UPDATE" not in merge
    assert f"GRANT SELECT, MODIFY ON TABLE {TABLE} TO `{PRINCIPAL}`" in statements
    assert f"GRANT USE SCHEMA ON SCHEMA workspace.dev TO `{PRINCIPAL}`" in statements
    assert f"GRANT USE CATALOG ON CATALOG workspace TO `{PRINCIPAL}`" in statements


@pytest.mark.parametrize(
    "table, principal",
    [("t; DROP TABLE x", None), (f"{TABLE}\n", None), (TABLE, "x` ; --"), ("incidents", PRINCIPAL)],
)
def test_unsafe_arguments_are_rejected(table, principal):
    with pytest.raises(ValueError):
        loader.load_incidents(table, principal)
