from __future__ import annotations

import argparse
import logging
import re
from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)

TABLE_NAME_PATTERN = re.compile(r"[a-zA-Z_][a-zA-Z0-9_.]*")
# Service principal client IDs are UUIDs.
PRINCIPAL_PATTERN = re.compile(r"[0-9a-fA-F-]{36}")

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


def load_incidents(table_name: str, grant_to: str | None = None) -> int:
    """Insert fixture incidents that are not in the table yet and return how many.

    Existing rows are never updated, so status changes made in the app survive reruns.
    """
    # Both values are interpolated into SQL.
    if not TABLE_NAME_PATTERN.fullmatch(table_name):
        raise ValueError(f"Invalid table name '{table_name}'")
    if grant_to is not None:
        if not PRINCIPAL_PATTERN.fullmatch(grant_to):
            raise ValueError(f"Invalid service principal id '{grant_to}'")
        if table_name.count(".") != 2:
            raise ValueError("Granting needs a catalog.schema.table name")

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

    if grant_to:
        catalog, schema_name, _ = table_name.split(".")
        spark.sql(f"GRANT USE CATALOG ON CATALOG {catalog} TO `{grant_to}`")
        spark.sql(f"GRANT USE SCHEMA ON SCHEMA {catalog}.{schema_name} TO `{grant_to}`")
        spark.sql(f"GRANT SELECT, MODIFY ON TABLE {table_name} TO `{grant_to}`")
    return inserted


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Load incidents into a Delta table.")
    parser.add_argument("--table-name", required=True)
    parser.add_argument("--grant-to", help="Service principal that gets read/write on the table")
    args = parser.parse_args()
    count = load_incidents(args.table_name, args.grant_to)
    logger.info(f"Inserted {count} new incidents into {args.table_name}")
