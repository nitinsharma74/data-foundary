import json
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest
import requests

_spark_session = MagicMock()
_spark_session.builder = MagicMock()
sys.modules.setdefault("pyspark", MagicMock())
sys.modules.setdefault("pyspark.sql", MagicMock(SparkSession=_spark_session))
sys.modules.setdefault(
    "pyspark.sql.types",
    MagicMock(
        DoubleType=MagicMock(),
        StringType=MagicMock(),
        StructField=MagicMock(),
        StructType=MagicMock(),
        TimestampType=MagicMock(),
    ),
)

from src import weather_hourly_ingestor


def _patch_spark(monkeypatch, spark):
    # Patch the module-level name, not an attribute of the shared MagicMock.
    # pytest>=9.2 undoes setattr on a mock child via delattr, which permanently
    # removes it from the mock and breaks every later test.
    fake_session = MagicMock()
    fake_session.builder.getOrCreate.return_value = spark
    monkeypatch.setattr(weather_hourly_ingestor, "SparkSession", fake_session)


def _observations(*rows):
    return pd.DataFrame(rows, columns=["station_id", "observation_timestamp", "temperature_value"])


def _existing_table_app(monkeypatch):
    spark = MagicMock()
    spark.catalog.tableExists.return_value = True
    _patch_spark(monkeypatch, spark)
    app = weather_hourly_ingestor.WeatherHourlyIngestor(table_name="workspace.dev.weather")
    app.schema = MagicMock()
    app.schema.fieldNames.return_value = ["station_id", "observation_timestamp", "temperature_value"]
    return app, spark


def _payload(*observations):
    return {"features": [{"properties": properties} for properties in observations]}


def test_fetch_hourly_weather_parses_rows(monkeypatch):
    response = MagicMock()
    response.json.return_value = _payload(
        {
            "stationId": "KJFK",
            "stationName": "New York, Kennedy International Airport",
            "timestamp": "2026-01-01T00:30:00+00:00",
            "textDescription": "Partly Cloudy",
            "temperature": {"unitCode": "wmoUnit:degC", "value": -1},
            "windSpeed": {"unitCode": "wmoUnit:km_h-1", "value": 25.92},
            "windDirection": {"unitCode": "wmoUnit:degree_(angle)", "value": 230},
            "visibility": {"unitCode": "wmoUnit:m", "value": 16093.44},
            "maxTemperatureLast24Hours": {"unitCode": "wmoUnit:degC", "value": 3},
            "minTemperatureLast24Hours": {"unitCode": "wmoUnit:degC", "value": -9},
        },
        {"timestamp": "2025-12-31T23:30:00+00:00", "temperature": {"value": None}},
    )
    response.raise_for_status.return_value = None
    monkeypatch.setattr(
        weather_hourly_ingestor.requests, "get", lambda *args, **kwargs: response
    )
    _patch_spark(monkeypatch, MagicMock())

    app = weather_hourly_ingestor.WeatherHourlyIngestor(
        station_ids=["KJFK", "KSFO"]
    )
    df = app.fetch_hourly_weather()

    assert isinstance(df, pd.DataFrame)
    assert df["station_id"].tolist() == ["KJFK", "KJFK", "KJFK", "KSFO"]
    assert df.loc[0, "temperature_value"] == -1


def test_schema_matches_fetched_columns(monkeypatch):
    monkeypatch.setattr(weather_hourly_ingestor, "StructField", lambda name, *args: name)
    monkeypatch.setattr(weather_hourly_ingestor, "StructType", list)
    app = _app_with_responses(monkeypatch, {"KJFK": _GOOD})

    assert set(app.schema) == set(app.fetch_hourly_weather().columns)


def _app_with_responses(monkeypatch, responses):
    """App whose fetch of station N gets responses[N]: an exception or a properties value."""

    def fake_get(url, **kwargs):
        station_id = url.split("/")[-2]
        outcome = responses[station_id]
        if isinstance(outcome, Exception):
            raise outcome
        response = MagicMock()
        response.json.return_value = _payload(outcome)
        return response

    monkeypatch.setattr(weather_hourly_ingestor.requests, "get", fake_get)
    _patch_spark(monkeypatch, MagicMock())
    app = weather_hourly_ingestor.WeatherHourlyIngestor(station_ids=list(responses))
    app.write_table = MagicMock()
    return app


_GOOD = {"timestamp": "2026-01-01T00:30:00+00:00"}


@pytest.mark.parametrize("failure", [requests.ConnectionError("down"), {"timestamp": "bad"}])
def test_run_writes_good_rows_then_raises_for_failed_station(monkeypatch, failure):
    app = _app_with_responses(monkeypatch, {"KJFK": _GOOD, "KSFO": failure, "KDFW": _GOOD})

    with pytest.raises(RuntimeError, match="KSFO"):
        app.run()

    written = app.write_table.call_args.args[0]
    assert written["station_id"].tolist() == ["KJFK", "KDFW"]


@pytest.mark.parametrize("properties", [None, {}, {"timestamp": None}])
def test_run_skips_station_without_timestamp(monkeypatch, properties):
    app = _app_with_responses(monkeypatch, {"KJFK": _GOOD, "KSFO": properties})

    app.run()

    written = app.write_table.call_args.args[0]
    assert written["station_id"].tolist() == ["KJFK"]


@pytest.mark.parametrize("bad", [{}, {"timestamp": "bad"}, {"timestamp": 5}])
def test_run_skips_only_the_bad_observation(monkeypatch, bad):
    response = MagicMock()
    response.json.return_value = _payload(_GOOD, bad, {"timestamp": "2026-01-01T01:30:00+00:00"})
    app = _app_with_responses(monkeypatch, {"KJFK": _GOOD})
    monkeypatch.setattr(weather_hourly_ingestor.requests, "get", lambda *args, **kwargs: response)

    app.run()

    assert len(app.write_table.call_args.args[0]) == 2


def test_run_without_rows_does_not_write(monkeypatch):
    app = _app_with_responses(monkeypatch, {"KJFK": {}})

    app.run()

    app.write_table.assert_not_called()


def test_run_raises_when_every_station_fails(monkeypatch):
    app = _app_with_responses(monkeypatch, {"KJFK": requests.Timeout("slow")})

    with pytest.raises(RuntimeError, match="KJFK"):
        app.run()

    app.write_table.assert_not_called()


def test_write_table_inserts_when_missing(monkeypatch):
    spark = MagicMock()
    spark.catalog.tableExists.return_value = False
    spark_df = MagicMock()
    spark.createDataFrame.return_value = spark_df
    _patch_spark(monkeypatch, spark)

    app = weather_hourly_ingestor.WeatherHourlyIngestor()
    app.write_table(_observations(("KJFK", "2026-01-01T00:00:00+00:00", 1.0)))

    spark_df.write.format.assert_called_with("delta")
    spark_df.write.format.return_value.mode.assert_called_with("overwrite")


def test_write_table_runs_a_single_merge_when_table_exists(monkeypatch):
    app, spark = _existing_table_app(monkeypatch)
    spark_df = spark.createDataFrame.return_value

    app.write_table(
        _observations(
            ("KJFK", "2026-01-01T00:00:00+00:00", 1.0),
            ("KSFO", "2026-01-01T00:00:00+00:00", 2.0),
        )
    )

    spark.sql.assert_called_once()
    sql = spark.sql.call_args.args[0]
    assert sql.startswith("MERGE WITH SCHEMA EVOLUTION INTO workspace.dev.weather AS target")
    assert "target.station_id = source.station_id" in sql
    assert "target.observation_timestamp = source.observation_timestamp" in sql
    assert "DELETE" not in sql
    spark_df.write.format.assert_not_called()
    view = spark_df.createOrReplaceTempView.call_args.args[0]
    spark.catalog.dropTempView.assert_called_once_with(view)


def test_write_table_keeps_last_duplicate_source_row(monkeypatch):
    app, spark = _existing_table_app(monkeypatch)

    app.write_table(
        _observations(
            ("KJFK", "2026-01-01T00:00:00+00:00", 1.0),
            ("KJFK", "2026-01-01T00:00:00+00:00", 2.0),
            ("KJFK", "2026-01-01T01:00:00+00:00", 3.0),
        )
    )

    written = spark.createDataFrame.call_args.args[0]
    assert written["temperature_value"].tolist() == [2.0, 3.0]


def test_write_table_drops_temp_view_when_merge_fails(monkeypatch):
    app, spark = _existing_table_app(monkeypatch)
    spark.sql.side_effect = RuntimeError("merge failed")

    with pytest.raises(RuntimeError, match="merge failed"):
        app.write_table(_observations(("KJFK", "2026-01-01T00:00:00+00:00", 1.0)))

    spark.catalog.dropTempView.assert_called_once()


@pytest.mark.parametrize(
    "name",
    ["", "1table", "a..b", "a.b.c.d", "t; DROP TABLE x", "t`", "t\n"],
)
def test_rejects_unsafe_table_names(monkeypatch, name):
    _patch_spark(monkeypatch, MagicMock())

    with pytest.raises(ValueError, match="Invalid table name"):
        weather_hourly_ingestor.WeatherHourlyIngestor(table_name=name)


def test_bundle_config_follows_the_target_schema():
    resources = Path(__file__).resolve().parents[1] / "resources"
    dashboard = json.loads((resources / "weather_dashboard.lvdash.json").read_text())
    query = "".join(line for d in dashboard["datasets"] for line in d["queryLines"])
    assert "from hourly_weather_report " in query
    assert "workspace." not in query
    dashboard_yml = (resources / "weather_dashboard.yml").read_text()
    assert "dataset_catalog: ${var.catalog}" in dashboard_yml
    assert "dataset_schema: ${var.schema}" in dashboard_yml
    assert '"${var.catalog}.${var.schema}.hourly_weather_report"' in (resources / "weather_job.yml").read_text()
