from datetime import datetime, timezone
import argparse
import logging
import re

import pandas as pd
import requests
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

try:
    from src.constants.weather_constants import (
        HOURLY_WEATHER_URL,
        WEATHER_STATION_IDS,
        WEATHER_TABLE_NAME,
        REQUEST_TIMEOUT_SECONDS,
    )
except ModuleNotFoundError:
    from constants.weather_constants import (
        HOURLY_WEATHER_URL,
        WEATHER_STATION_IDS,
        WEATHER_TABLE_NAME,
        REQUEST_TIMEOUT_SECONDS,
    )

logger = logging.getLogger(__name__)

# One to three dot-separated identifiers: table, schema.table or catalog.schema.table.
TABLE_NAME_PATTERN = re.compile(r"[A-Za-z_]\w*(\.[A-Za-z_]\w*){0,2}", re.ASCII)
MERGE_KEYS = ["station_id", "observation_timestamp"]


class WeatherHourlyIngestor:
    METRIC_FIELDS = {
        "temperature": "temperature",
        "windSpeed": "wind_speed",
        "windDirection": "wind_direction",
        "visibility": "visibility",
        "maxTemperatureLast24Hours": "max_temperature_last_24_hours",
        "minTemperatureLast24Hours": "min_temperature_last_24_hours",
    }

    def __init__(
        self,
        station_ids: list[str] = WEATHER_STATION_IDS,
        table_name: str = WEATHER_TABLE_NAME,
    ) -> None:
        # The name is interpolated into SQL. fullmatch rejects a trailing newline.
        if not TABLE_NAME_PATTERN.fullmatch(table_name):
            raise ValueError(f"Invalid table name {table_name!r}")
        self.station_ids = station_ids
        self.table_name = table_name
        self.spark = SparkSession.builder.getOrCreate()
        self.schema = StructType(
            [
                StructField("station_id", StringType(), True),
                StructField("station_name", StringType(), True),
                StructField("observation_timestamp", TimestampType(), True),
                StructField("observation_date", StringType(), True),
                StructField("observation_time", StringType(), True),
                StructField("text_description", StringType(), True),
                StructField("temperature_value", DoubleType(), True),
                StructField("temperature_unit", StringType(), True),
                StructField("wind_speed_value", DoubleType(), True),
                StructField("wind_speed_unit", StringType(), True),
                StructField("wind_direction_value", DoubleType(), True),
                StructField("wind_direction_unit", StringType(), True),
                StructField("visibility_value", DoubleType(), True),
                StructField("visibility_unit", StringType(), True),
                StructField("max_temperature_last_24_hours_value", DoubleType(), True),
                StructField("max_temperature_last_24_hours_unit", StringType(), True),
                StructField("min_temperature_last_24_hours_value", DoubleType(), True),
                StructField("min_temperature_last_24_hours_unit", StringType(), True),
                StructField("ingested_at", TimestampType(), True),
            ]
        )

    @staticmethod
    def _parse_timestamp(value: str | None) -> datetime | None:
        if not value:
            return None
        return datetime.fromisoformat(value)

    @staticmethod
    def _extract_value(metric: dict | None) -> tuple[float | None, str | None]:
        if not metric:
            return None, None
        return metric.get("value"), metric.get("unitCode")

    def _parse_observation(self, station_id: str, properties: dict) -> dict:
        timestamp = self._parse_timestamp(properties.get("timestamp"))
        metrics = {}
        for source_key, prefix in self.METRIC_FIELDS.items():
            value, unit = self._extract_value(properties.get(source_key))
            metrics[f"{prefix}_value"] = value
            metrics[f"{prefix}_unit"] = unit
        return {
            "station_id": properties.get("stationId") or station_id,
            "station_name": properties.get("stationName"),
            "observation_timestamp": timestamp,
            "observation_date": timestamp.date().isoformat() if timestamp else None,
            "observation_time": timestamp.time().strftime("%H:%M:%S") if timestamp else None,
            "text_description": properties.get("textDescription"),
            "ingested_at": datetime.now(timezone.utc),
            **metrics,
        }

    def fetch_hourly_weather(self) -> pd.DataFrame:
        rows = []
        self.failed_station_ids = []
        for station_id in self.station_ids:
            url = HOURLY_WEATHER_URL.format(station_id=station_id)
            logger.info("Fetching weather for station_id=%s url=%s", station_id, url)
            try:
                resp = requests.get(url, timeout=REQUEST_TIMEOUT_SECONDS)
                resp.raise_for_status()
                features = resp.json().get("features") or []
            except (requests.RequestException, ValueError):
                logger.exception("Fetch failed for station_id=%s", station_id)
                self.failed_station_ids.append(station_id)
                continue
            station_rows = []
            malformed = False
            for feature in features:
                try:
                    row = self._parse_observation(station_id, feature.get("properties") or {})
                except (TypeError, ValueError):
                    logger.exception("Skipping malformed observation for station_id=%s", station_id)
                    malformed = True
                    continue
                # The timestamp is a merge key, so a made-up one adds a new row on every run.
                if row["observation_timestamp"]:
                    station_rows.append(row)
            if not station_rows:
                logger.warning("No usable observations for station_id=%s", station_id)
                if malformed:
                    self.failed_station_ids.append(station_id)
            rows.extend(station_rows)

        return pd.DataFrame(rows)

    def write_table(self, df: pd.DataFrame) -> None:
        # MERGE fails if several source rows match one target row.
        df = df.drop_duplicates(subset=MERGE_KEYS, keep="last")
        logger.info("Writing %d rows to table=%s", len(df.index), self.table_name)
        ordered_df = df[self.schema.fieldNames()]
        spark_df = self.spark.createDataFrame(ordered_df, schema=self.schema)

        if not self.spark.catalog.tableExists(self.table_name):
            logger.info("Table missing, creating new table")
            spark_df.write.format("delta").mode("overwrite").saveAsTable(self.table_name)
            return

        logger.info("Table exists, merging on %s", ", ".join(MERGE_KEYS))
        source_view = f"_source_{self.table_name.replace('.', '_')}"
        spark_df.createOrReplaceTempView(source_view)
        condition = " AND ".join(f"target.{key} = source.{key}" for key in MERGE_KEYS)
        try:
            self.spark.sql(
                f"MERGE WITH SCHEMA EVOLUTION INTO {self.table_name} AS target "
                f"USING {source_view} AS source "
                f"ON {condition} "
                "WHEN MATCHED THEN UPDATE SET * "
                "WHEN NOT MATCHED THEN INSERT *"
            )
        finally:
            self.spark.catalog.dropTempView(source_view)

    def run(self) -> None:
        logger.info(
            "Starting ingestion for stations=%s table=%s",
            ",".join(self.station_ids),
            self.table_name,
        )
        df = self.fetch_hourly_weather()
        # An empty frame has no columns, so write_table cannot take it.
        if not df.empty:
            self.write_table(df)
        # Raised after the write so the good rows are kept and the job still fails.
        if self.failed_station_ids:
            raise RuntimeError(f"Failed to fetch stations: {', '.join(self.failed_station_ids)}")

def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest hourly weather observations.")
    parser.add_argument("--table-name", default=WEATHER_TABLE_NAME)
    return parser.parse_args()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = _parse_args()
    WeatherHourlyIngestor(table_name=args.table_name).run()
