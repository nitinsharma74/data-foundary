# Hourly Weather ETL Project

An end-to-end data engineering project that ingests hourly NOAA weather observations, stores them in Delta Lake on Databricks, and refreshes a dashboard on a schedule. The pipeline is designed to be small, readable, and easy to extend with new weather stations.

## Highlights

- Multi-station ingestion (KJFK, KSFO, KDFW) with a simple list-based config
- Delta Lake writes with idempotent updates per station/timestamp
- Automated Databricks job + dashboard refresh
- Unit tests for core ingestion logic

## Architecture

1. Fetch the last 50 observations (about 10-12 hours of readings) from NOAA for each configured station, one request per station, so a later run backfills any that were missed.
2. Normalize the response into one row per observation. A malformed observation or one without a timestamp is skipped on its own. A station fails on a request or JSON error, or if it has malformed observations and no usable ones; it is logged without stopping the others.
3. Write into a Delta table in Databricks, then fail the run if any station failed.
4. Refresh the dashboard after each run, even a failed one.

```mermaid
flowchart LR
    stations["weather_constants.py<br/>WEATHER_STATION_IDS<br/>KJFK, KSFO, KDFW"] --> ingest
    api["api.weather.gov<br/>/stations/{station_id}/observations?limit=50"] -->|"one GET per station"| ingest
    ingest["task run_hourly_weather<br/>src/weather_hourly_ingestor.py"] --> exists{"table exists?"}
    exists -->|"no"| create["create table<br/>(overwrite)"]
    exists -->|"yes"| upsert["MERGE on<br/>(station_id, observation_timestamp)"]
    create --> table[("workspace.{target}.<br/>hourly_weather_report")]
    upsert --> table
    table --> refresh["task refresh_weather_dashboard<br/>Hourly Weather Report dashboard"]
```

The job (`hourly-weather-report`, defined in `resources/weather_job.yml`) runs every hour on the hour (`0 0 * * * ?`, America/Mexico_City). Its first task is a serverless `spark_python_task` that calls `src/weather_hourly_ingestor.py` with `--table-name ${var.catalog}.${var.schema}.hourly_weather_report`. The ETL task is retried up to 2 times, 60 seconds apart. The dashboard refresh task runs after it even if it failed (`run_if: ALL_DONE`). Failure emails go to the deploying user.

### Writes

- The table is created on the first run. After that, each run is a single `MERGE WITH SCHEMA EVOLUTION` on `station_id` and `observation_timestamp`: matching rows are updated (including `ingested_at`, refreshed each time runs overlap), new rows are inserted, and new columns are added to the table.
- Source rows are deduplicated on those two keys first (the last one wins), because `MERGE` fails if several source rows match one target row.
- The table name is interpolated into SQL, so the ingestor rejects anything other than one to three dot-separated identifiers (`table`, `schema.table` or `catalog.schema.table`).

## Tech stack

- Python + pandas
- Databricks + Delta Lake
- Databricks Asset Bundles
- pytest

## Project layout

- `src/weather_hourly_ingestor.py` ETL logic
- `src/constants/weather_constants.py` configuration
- `resources/weather_job.yml` job scheduling
- `resources/weather_dashboard.yml` dashboard resource
- `resources/weather_dashboard.lvdash.json` dashboard definition
- `tests/test_weather_hourly_ingestor.py` tests
- `pytest.ini` sets `pythonpath = .`, so the tests import `from src import weather_hourly_ingestor`
- `requirements.txt` the dependencies CI installs (`pandas`, `requests`, `pytest>=9.2,<10`)

## Run locally

```bash
uv sync --dev
uv run pytest
```

CI installs `requirements.txt` with pip instead of using uv:

```bash
python -m pip install -r requirements.txt
python -m pytest
```

The tests do not need Spark. They register `MagicMock` stubs for `pyspark` in `sys.modules` (with `setdefault`, so the stubs apply whenever `pyspark` has not already been imported), and a `_patch_spark` helper patches the module-level `SparkSession` name. Patch that name rather than attributes of the shared mock: pytest 9.2+ undoes `monkeypatch.setattr` on a mock child with `delattr`, which removes the attribute permanently and breaks later tests.

## Deploy to Databricks

The workspace host is deliberately not set in `databricks.yml` because this repository is public. It comes from the `DATABRICKS_HOST` environment variable (a repository secret in CI) or from your CLI profile.

The `workspace.dev` and `workspace.prod` schemas must exist before you deploy or run the job; the bundle does not create them. If you have data in the old `workspace.default` tables, see [Migrating from `workspace.default`](../README.md#migrating-from-workspacedefault) before deploying.

```bash
databricks configure
databricks bundle validate
databricks bundle deploy --target dev
databricks bundle deploy --target prod
```

Deploy `prod` from one account only: another account gets its own copy of the job.

### Targets

| | `dev` (default) | `prod` |
|---|---|---|
| Mode | `development` | `production` |
| Table | `workspace.dev.hourly_weather_report` | `workspace.prod.hourly_weather_report` |
| Job schedule | Paused | Unpaused (`pause_status: UNPAUSED` override) |
| Resource names | Prefixed with `[dev <your user name>]` | Not prefixed |
| Permissions | Bundle defaults | `users` group gets `CAN_VIEW` |

Both targets deploy to `/Workspace/Users/<current user>/GitHub Repository Bundles/hourly_weather_report/<target>`.

The dashboard query names the table without a catalog or schema. `resources/weather_dashboard.yml` sets `dataset_catalog` and `dataset_schema` from the bundle variables, so each target's dashboard reads its own table.

## Configuration

- Add stations in `src/constants/weather_constants.py` via `WEATHER_STATION_IDS`.
- On Databricks, the table name comes from the `--table-name` parameter in `resources/weather_job.yml`. `WEATHER_TABLE_NAME` in `weather_constants.py` (`workspace.dev.hourly_weather_report`) is only the default used when `--table-name` is not passed.
- Adjust schedule in `resources/weather_job.yml`. If you rename the table, also update the query in `resources/weather_dashboard.lvdash.json`. Keep the query free of a catalog or schema, or the dashboard stops following the target.

## Results

The pipeline produces a Delta table with station metadata, observation timestamps, and weather metrics, which powers the dashboard for quick hourly insights. The temperature chart shows the hourly average.

## Next ideas

- Add more stations or regions
- Backfill observations older than the last 50 per station
- Add data quality checks
