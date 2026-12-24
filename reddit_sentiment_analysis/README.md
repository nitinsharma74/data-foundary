# Reddit Sentiment Analysis

A Databricks ETL project that loads Reddit post data (and nested comments) from a fixture CSV, cleans and normalizes the records with Spark, and writes the results to Delta tables for analytics and dashboard reporting.

## What this project does

- Loads Reddit post data from a local fixture file in `fixtures/`
- Cleans and normalizes post fields (types, booleans, timestamps, HTML entities, nulls)
- Parses and flattens nested comments into a separate comments table
- Upserts both posts and comments into Delta tables in Databricks
- Refreshes a Databricks dashboard after the ETL task completes (via job workflow)

## Data outputs

The pipeline writes two Delta tables using the base table name you pass:

- `<table_name>`: cleaned Reddit post records
- `<table_name>_comments`: flattened comment records with `post_id` and `parent_id`

The ETL uses merge/upsert behavior so reruns update existing rows and insert new rows. Rows that are no longer in the source are kept.

```mermaid
erDiagram
    reddit_data ||--o{ reddit_data_comments : "id = post_id"
    reddit_data_comments |o--o{ reddit_data_comments : "comment_id = parent_id"
    reddit_data {
        string id PK "MERGE key"
        string title
        string author
        timestamp created_utc
        string link_flair_text
        double sentiment_score_transformer
        string sentiment_bucket_transformer
        string device
        string issue_type
        string post_summary
        string comments "raw JSON"
    }
    reddit_data_comments {
        string comment_id PK "MERGE key"
        string post_id FK
        string parent_id FK "null for top-level"
        string author
        string body
        long score
        timestamp created_utc
    }
```

The posts table has more columns than shown here; `SCHEMA` in `src/get_reddit_data.py` lists them all. The keys are logical only: Delta enforces no constraints.

## How the pipeline works

1. Find the fixture file in `fixtures/` matching `reddit_crunchyroll_<days>days.csv` (more than one match is an error)
2. Load the file with pandas and convert it to Spark
3. Clean and normalize post fields
4. Parse and flatten JSON comments into rows
5. Write/merge posts and comments into Delta tables

```mermaid
flowchart TD
    find["_fixture_path()<br/>fixtures/reddit_crunchyroll_Ndays.csv"] --> pandas["pandas.read_csv<br/>then spark.createDataFrame"]
    pandas --> clean["_clean_reddit_dataframe"]
    clean --> posts["create or MERGE INTO table_name<br/>ON id"]
    clean --> flatten["_extract_comments_dataframe<br/>(mapInPandas)"]
    flatten --> comments["create or MERGE INTO table_name_comments<br/>ON comment_id"]
    posts --> refresh["task refresh_reddit_dashboard"]
    comments --> refresh
```

- Both table names are checked by `_validate_table_name` before Spark starts, because they are interpolated into SQL.
- The CSV is always read with pandas, because Spark can't read workspace files directly (on Databricks the bundle deploys the fixture under `/Workspace/`).
- Comments arrive as a JSON string column of nested `replies`. They are flattened with `mapInPandas` for Databricks Serverless compatibility. Top-level comments get a null `parent_id`; replies point at their parent's `comment_id`.
- Each table is created on the first run and merged into afterwards. Posts are written before comments are extracted. Malformed comments JSON fails the run, and so does a merge whose column names differ from the existing table's.

The job (`reddit-sentiment-analysis-daily`, defined in `resources/reddit_job.yml`) has no schedule, because its input only changes with a deploy: CI runs it after each deploy. Failure emails go to the deploying user. Its first task is a serverless `spark_python_task` that calls `src/get_reddit_data.py` with `--table-name ${var.catalog}.${var.schema}.reddit_data`. The dashboard refresh task runs after it.

## Where the fixture comes from

The fixture CSV is built offline by the scripts in [`../scripts/`](../scripts/). They are not deployed.

```mermaid
flowchart LR
    reddit["reddit.com/r/crunchyroll<br/>posts + comment threads"] --> fetch["scripts/fetch_reddit_data.py"]
    fetch --> summary["Ollama llama3.2:1b<br/>post_summary"]
    summary --> sentiment["HuggingFace<br/>spacesedan/reddit-sentiment-analysis-longformer<br/>sentiment_score_transformer"]
    sentiment --> classify["Ollama deepseek-r1:8b<br/>device, issue_type"]
    classify --> csv["reddit_crunchyroll_DAYS_BACKdays.csv"]
    csv --> fix["scripts/fix_csv.py --fix<br/>corrects issue_type, device<br/>from link_flair_text"]
    fix --> fixtures["fixtures/reddit_crunchyroll_Ndays.csv"]
```

- `fetch_reddit_data.py` writes `reddit_crunchyroll_<DAYS_BACK>days.csv`. `DAYS_BACK` is a constant in the script.
- Its dependencies are declared in a PEP 723 header, so run it with `cd scripts && uv run fetch_reddit_data.py`. Ollama must be running with both models.
- The sentiment score weights the title and body at 70% and the comments at 30%. A post is skipped if any of its comment requests fails.
- `fix_csv.py` takes the CSV path as an argument (`fix_csv.py FILE.csv`). Without flags it only reports problems. `--fix` writes the corrections and `--stats` prints flair statistics.
- Copy the result into `fixtures/`, replacing the old file: only one matching file is allowed. Its columns are matched to `SCHEMA` in `src/get_reddit_data.py` by name: order doesn't matter, extra columns are ignored, and a missing one is an error.

## Project structure

- `src/get_reddit_data.py` - main ETL script (CLI entrypoint for Databricks job)
- `fixtures/` - source CSV fixture(s) used by the ETL
- `resources/reddit_job.yml` - Databricks job definition (ETL + dashboard refresh)
- `resources/reddit_dashboard.yml` - dashboard resource config
- `resources/reddit_analysis.lvdash.json` - dashboard definition
- `tests/conftest.py` - session-scoped local Spark fixture (with Delta when `delta-spark` is installed)
- `tests/test_get_reddit_data.py` - tests for fixture loading, cleaning, comment flattening, table name validation and Delta create/merge
- `tests/test_bundle_config.py` - checks that the job and dashboard follow the target schema
- `databricks.yml` - Databricks Asset Bundle configuration

## Running locally (development)

This project is primarily designed to run on Databricks. The unit tests can be run locally, and the full ETL can be run locally only if your environment supports Spark + Delta.

`pyproject.toml` defines two dependency groups that cannot be installed together (`[tool.uv] conflicts`):

| Group | Contents | Used for |
|---|---|---|
| `dev` (uv default) | `pytest`, `databricks-connect>=15.4,<15.5` | Working against a Databricks workspace |
| `test` | `pyspark==3.5.*`, `delta-spark==3.3.*`, `pandas`, `pyarrow`, `pytest`, `setuptools` | Running the tests on local Spark |

### Install dev dependencies

```bash
cd reddit_sentiment_analysis
uv sync --dev
```

### Run tests

The tests need Java (CI uses Java 17). Run them from the `test` group in a separate virtualenv:

```bash
cd reddit_sentiment_analysis
UV_PROJECT_ENVIRONMENT=.venv-test uv run --no-default-groups --group test pytest
```

- Use a separate virtualenv (`.venv-test/`, gitignored). `databricks-connect` and OSS `pyspark` both install into `pyspark/`, so switching groups inside the same `.venv` corrupts it.
- `[tool.pytest.ini_options]` sets `pythonpath = ["src"]` and `testpaths = ["tests"]`, so no `PYTHONPATH` is needed.
- The first run downloads the Delta jars from Maven. The full suite takes a few minutes.
- `conftest.py` starts a `local[1]` session in UTC with a temporary warehouse, and enables Delta when `delta-spark` is installed. The Delta create/merge tests are skipped without it. The fixture also ships `src/get_reddit_data.py` to the Python workers with `addPyFile`, because `mapInPandas` workers don't inherit pytest's `pythonpath`.
- The tests read the real CSV in `fixtures/`.
- `test_validate_table_name_rejects_trailing_newline` guards against names with a trailing newline (`_validate_table_name` uses `fullmatch`).

CI runs the same suite with `uv run --locked --no-default-groups --group test pytest` (job `reddit-pytest` in `.github/workflows/tests.yml`).

### Run the ETL script manually (Spark/Delta environment required)

```bash
cd reddit_sentiment_analysis
uv run python src/get_reddit_data.py --table-name workspace.dev.reddit_data
```

`--table-name` is required; the script raises an error without it.

## Deploy to Databricks (Asset Bundle)

The workspace host is deliberately not set in `databricks.yml` because this repository is public. It comes from the `DATABRICKS_HOST` environment variable (a repository secret in CI) or from your CLI profile.

The `workspace.dev` and `workspace.prod` schemas must exist before you deploy or run the job; the bundle does not create them. If you have data in the old `workspace.default` tables, see [Migrating from `workspace.default`](../README.md#migrating-from-workspacedefault) before deploying.

```bash
cd reddit_sentiment_analysis
databricks bundle validate
databricks bundle deploy --target dev
databricks bundle deploy --target prod
databricks bundle run reddit_sentiment_analysis_daily --target <target>  # after a manual deploy
```

Deploy `prod` from one account only: another account gets its own copy of the job.

The job definition in `resources/reddit_job.yml` runs the ETL task and then refreshes the dashboard.

### Targets

| | `dev` (default) | `prod` |
|---|---|---|
| Mode | `development` | `production` |
| Tables | `workspace.dev.reddit_data`, `workspace.dev.reddit_data_comments` | `workspace.prod.reddit_data`, `workspace.prod.reddit_data_comments` |
| Job schedule | None | None |
| Resource names | Prefixed with `[dev <your user name>]` | Not prefixed |
| Permissions | Bundle defaults | `users` group gets `CAN_VIEW` |

Both targets deploy to `/Workspace/Users/<current user>/GitHub Repository Bundles/reddit_sentiment_analysis/<target>`.

The dashboard queries name `reddit_data` and `reddit_data_comments` without a catalog or schema. `resources/reddit_dashboard.yml` sets `dataset_catalog` and `dataset_schema` from the bundle variables, so each target's dashboard reads its own tables. If you rename a table, update the dashboard queries too.

## Notes

- The input fixture currently represents Reddit data for the Crunchyroll subreddit (based on the fixture filename pattern).
- Helper scripts for collecting and cleaning Reddit CSV data live in the repo root under `../scripts/`.
