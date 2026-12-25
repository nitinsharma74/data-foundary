import sys
from unittest.mock import MagicMock, patch

import pandas  # noqa: F401 -- load before patch.dict, which unloads new modules on exit
import pytest

# Stub pyspark only while importing, so the tests need no Spark.
with patch.dict(sys.modules, {"pyspark": MagicMock(), "pyspark.sql": MagicMock()}):
    import load_incidents as loader

TABLE = "workspace.dev.incidents"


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


def test_load_only_inserts(monkeypatch):
    session = MagicMock()
    monkeypatch.setattr(loader, "SparkSession", session)
    spark = session.builder.getOrCreate.return_value

    loader.load_incidents(TABLE)

    merge = next(c.args[0] for c in spark.sql.call_args_list if "MERGE" in c.args[0])
    assert "WHEN NOT MATCHED THEN INSERT *" in merge
    assert "UPDATE" not in merge


@pytest.mark.parametrize("table", ["t; DROP TABLE x", f"{TABLE}\n"])
def test_unsafe_table_name_is_rejected(table):
    with pytest.raises(ValueError):
        loader.load_incidents(table)
