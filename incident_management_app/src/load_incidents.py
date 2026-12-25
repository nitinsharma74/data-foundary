from __future__ import annotations

import argparse
import logging
import re
from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)

TABLE_NAME_PATTERN = re.compile(r"[a-zA-Z_][a-zA-Z0-9_.]*")
COLUMNS = {
    "incident_id": "STRING",
    "title": "STRING",
    "description": "STRING",
    "service": "STRING",
    "platform": "STRING",
    "region": "STRING",
    "issue_type": "STRING",
    "severity": "STRING",
    "detected_at": "TIMESTAMP",
    "affected_users": "BIGINT",
    "status": "STRING",
}


def _fixture_path() -> Path:
    """Find fixtures/incidents.csv above the script or the cwd."""
    roots = []
    try:
        roots.append(Path(__file__).resolve())
    except NameError:
        pass
    roots.append(Path.cwd())
    for root in roots:
        for parent in [root, *root.parents]:
            path = parent / "fixtures" / "incidents.csv"
            if path.is_file():
                return path
    raise FileNotFoundError(f"fixtures/incidents.csv not found above {roots}")


def _read_fixture(path: Path) -> pd.DataFrame:
    # keep_default_na=False: the region "NA" (North America) is not a missing value.
    df = pd.read_csv(path, keep_default_na=False)
    df["detected_at"] = pd.to_datetime(df["detected_at"], utc=True).dt.tz_convert(None)
    if (df["incident_id"] == "").any() or df["incident_id"].duplicated().any():
        raise ValueError(f"Blank or duplicate incident_id in {path}")
    return df[list(COLUMNS)]


def load_incidents(table_name: str) -> int:
    """Insert fixture incidents that are not in the table yet and return how many."""
    # Interpolated into SQL.
    if not TABLE_NAME_PATTERN.fullmatch(table_name):
        raise ValueError(f"Invalid table name '{table_name}'")

    spark = SparkSession.builder.getOrCreate()
    schema = ", ".join(f"{name} {kind}" for name, kind in COLUMNS.items())
    spark.createDataFrame(_read_fixture(_fixture_path()), schema=schema).createOrReplaceTempView(
        "_incidents_source"
    )
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table_name} ({schema}) USING DELTA")
    inserted = spark.sql(
        f"""
        MERGE INTO {table_name} AS target
        USING _incidents_source AS source
        ON target.incident_id = source.incident_id
        WHEN NOT MATCHED THEN INSERT *
        """
    ).first()["num_inserted_rows"]
    return inserted


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Load incidents into a Delta table.")
    parser.add_argument("--table-name", required=True)
    args = parser.parse_args()
    count = load_incidents(args.table_name)
    logger.info(f"Inserted {count} new incidents into {args.table_name}")
