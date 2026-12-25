# Data Foundary

A collection of small, end-to-end data projects built on **Databricks**. The ETL projects pull data from a public source, clean it, store it in **Delta Lake** tables, and refresh a **Lakeview dashboard**; the incident management app serves synthetic incidents from a Delta table. Every project is packaged as its own [Databricks Asset Bundle](https://docs.databricks.com/dev-tools/bundles/index.html). The two ETL bundles are deployed through GitHub Actions; the app is deployed by hand.

## Projects

| Project | Source | Schedule | Output |
|---|---|---|---|
| [`hourly_weather_report`](hourly_weather_report/README.md) | NOAA API (`api.weather.gov`): recent observations for KJFK, KSFO and KDFW | Hourly, on the hour (America/Mexico_City) | `workspace.<target>.hourly_weather_report` Delta table and the *Hourly Weather Report* dashboard |
| [`reddit_sentiment_analysis`](reddit_sentiment_analysis/README.md) | r/Crunchyroll posts and comments, already scored for sentiment and classified, from a fixture CSV | No schedule: runs after each CI deploy, or by hand | `workspace.<target>.reddit_data` and `workspace.<target>.reddit_data_comments` Delta tables and the *Reddit Sentiment Analysis* dashboard |
| [`incident_management_app`](incident_management_app/README.md) | Synthetic incidents from a fixture CSV | No schedule: deployed and run by hand | `workspace.<target>.incidents` Delta table and a Streamlit Databricks App |

### hourly_weather_report
Fetches the last 50 NOAA observations (about 10-12 hours of readings) for each configured station, flattens them into one row per observation, and writes them to Delta, so a later run backfills any that an earlier run missed. Reruns are idempotent: a single `MERGE` on station and observation timestamp updates matching rows (including `ingested_at`) and inserts new ones, so no duplicates build up. A malformed observation or one without a timestamp is skipped on its own. A station fails on a request or JSON error, or if it has malformed observations and no usable ones: it is logged, the other rows are written, and then the run fails. To add a station, add it to `WEATHER_STATION_IDS` in `src/constants/weather_constants.py`.

### reddit_sentiment_analysis
Loads Reddit post data with Spark and normalizes it: types, booleans, timestamps, HTML entities and nulls. Each post carries its comments as nested JSON, and the pipeline flattens these into a separate table that keeps the parent/child links. Both tables are upserted with `MERGE INTO`, so reruns update existing rows and add new ones.

The input CSV is produced offline by the helper scripts in [`scripts/`](scripts/):
- `fetch_reddit_data.py` scrapes the subreddit and scores sentiment with a HuggingFace transformer (`spacesedan/reddit-sentiment-analysis-longformer`). It also uses local Ollama models to summarize each post (`llama3.2:1b`) and to classify its `device` and `issue_type` (`deepseek-r1:8b`). The sentiment score weights the title and body at 70% and the comments at 30%, and a post is skipped if any of its comment requests fails. The output is `reddit_crunchyroll_<DAYS_BACK>days.csv`. The script declares its dependencies in a PEP 723 header, so run it with `cd scripts && uv run fetch_reddit_data.py`, with Ollama running and both models available.
- `fix_csv.py FILE.csv` checks those classifications against each post's Reddit flair and corrects them (`--fix`, `--stats`). Its `FLAIR_TO_ISSUE_TYPE` is the single flair mapping; the scraper imports it.

Copy the finished CSV into `reddit_sentiment_analysis/fixtures/`, which must hold exactly one file matching `reddit_crunchyroll_<N>days.csv` (replace the old file rather than adding a second). Its columns are matched to `SCHEMA` in `src/get_reddit_data.py` by name: order doesn't matter, extra columns are ignored, and a missing one is an error.

The scripts have an offline test, run by hand (not in CI):

```bash
cd scripts && uv run --no-project --with requests --with pytest pytest test_scripts.py
```

### incident_management_app
A Streamlit Databricks App to view incidents and change their status, reading and writing the Delta table through a SQL warehouse. The `load_incidents` job creates the table, inserts incidents that are not there yet (it never updates existing rows, so status changes survive reruns) and grants the app's service principal access. Anyone who can open the app can change any status; see the [project README](incident_management_app/README.md) for access, deploy and run steps.

The fixture `incident_management_app/fixtures/incidents.csv` is made-up data with a fixed seed. Regenerate it from the repository root (standard library only):

```bash
python3 scripts/generate_incidents.py
```

A regenerated row whose `incident_id` is already in the table is not reloaded.

## Repository overview

```mermaid
flowchart LR
    subgraph scripts["scripts/ (offline, not deployed)"]
        fetch["fetch_reddit_data.py"] --> fix["fix_csv.py"]
    end
    fix -->|"copy CSV"| fixtures["reddit_sentiment_analysis/fixtures/<br/>reddit_crunchyroll_Ndays.csv"]
    gen["scripts/generate_incidents.py"] --> ifix["incident_management_app/fixtures/<br/>incidents.csv"]

    subgraph weather["hourly_weather_report bundle"]
        noaa["api.weather.gov"] --> wjob["weather_hourly_ingestor.py"] --> wtable[("hourly_weather_report")] --> wdash["Hourly Weather Report dashboard"]
    end

    subgraph reddit["reddit_sentiment_analysis bundle"]
        fixtures --> rjob["get_reddit_data.py"] --> rtables[("reddit_data<br/>reddit_data_comments")] --> rdash["Reddit Sentiment Analysis dashboard"]
    end

    subgraph incidents["incident_management_app bundle"]
        ifix --> ijob["load_incidents.py"] --> itable[("incidents")] <--> app["Streamlit app"]
    end
```

Every table lives in `workspace.<target>`, where `<target>` is the bundle target (`dev` or `prod`).

## How each ETL pipeline runs

```
 source data ──► Spark Python task (serverless) ──► Delta table(s) ──► dashboard refresh task
```

Each ETL bundle's `resources/` folder defines:
- a two-task job: the ETL script, then a refresh of the dashboard (the weather job refreshes it even after a failed ETL task, which is retried twice); failures are emailed to the deploying user,
- the dashboard resource and its `.lvdash.json` definition.

Each target has its own schema (`workspace.dev` or `workspace.prod`), which keeps dev and prod data separate. The job builds its table name from the `catalog` and `schema` bundle variables, and the dashboard resource passes the same variables as `dataset_catalog` and `dataset_schema`, so each dashboard reads the tables of its own target. Both schemas must exist before you deploy or run a job; the bundles do not create them. The `dev` target is the default: it deploys in development mode, which prefixes resource names and keeps the weather schedule paused. The `prod` target unpauses the weather schedule and gives the `users` group `CAN_VIEW`. Deploy `prod` from one account only: another account gets its own copy of the jobs.

The Reddit job has no schedule. CI runs it after each deploy; after a manual deploy, run `databricks bundle run reddit_sentiment_analysis_daily --target <target>` from `reddit_sentiment_analysis/`.

## Migrating from `workspace.default`

Tables used to be named `workspace.default.<target>_<name>`. [`scripts/migrate_to_target_schemas.sql`](scripts/migrate_to_target_schemas.sql) is a one-time migration that you run by hand in the Databricks SQL editor, one step at a time (not "Run all"). Step 1 creates the schemas and copies the existing tables, and must run before the first deploy. Step 2 runs after the prod deploy and copies weather rows written in between. The old tables are not dropped. See the comments in the script, including the note about table grants.

## Tech stack

Python · pandas · PySpark · Delta Lake · Databricks Asset Bundles · Lakeview dashboards · Databricks Apps · Streamlit · pytest · uv · GitHub Actions

## Getting started

Prerequisites: Python 3.10–3.12 (3.11 or 3.12 for the incident app), [uv](https://docs.astral.sh/uv/), and the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/index.html) configured with `databricks configure`.

The workspace host is deliberately left out of `databricks.yml` because this repository is public. The CLI takes it from the `DATABRICKS_HOST` environment variable (a repository secret in CI) or from your CLI profile.

Every project is self-contained, so run all commands from inside its folder:

```bash
# Weather
cd hourly_weather_report
uv sync --dev
uv run pytest

# Reddit (the tests start a local Spark + Delta session and need Java)
cd reddit_sentiment_analysis
UV_PROJECT_ENVIRONMENT=.venv-test uv run --no-default-groups --group test pytest

# Incident app (no Spark or workspace needed)
cd incident_management_app
uv run pytest
```

The Reddit tests use the `test` dependency group (OSS `pyspark` 3.5 and `delta-spark` 3.3). That group conflicts with the `dev` group (`databricks-connect`), because both install into the same `pyspark/` package directory. Keep the test group in its own virtualenv (`.venv-test/`, which is gitignored) so it does not break `.venv`. See [`reddit_sentiment_analysis/README.md`](reddit_sentiment_analysis/README.md#run-tests) for details.

Deploy a bundle (the `workspace.dev` and `workspace.prod` schemas must already exist):

```bash
databricks bundle validate
databricks bundle deploy --target dev    # default: resource names prefixed, weather schedule paused
databricks bundle deploy --target prod   # weather schedule unpaused; one account only
```

The incident app needs further `bundle run` steps after a deploy; see [its README](incident_management_app/README.md#deploy-and-run).

## CI/CD

```mermaid
flowchart LR
    push["push (branches other than main)"] --> tests
    pr["pull request"] --> tests
    subgraph tests["tests.yml"]
        wt["pytest job<br/>hourly_weather_report"]
        rt["reddit-pytest job<br/>reddit_sentiment_analysis"]
        it["incident-app-pytest job<br/>incident_management_app"]
    end

    prmain["pull request to main"] --> validate
    pushmain["push to main"] --> test
    subgraph deployyml["deploy.yml"]
        validate["validate job<br/>bundle validate, both ETL bundles"]
        test["test job<br/>calls tests.yml"] -->|"needs"| deploy["deploy job<br/>validate + deploy both ETL bundles<br/>to secrets.BUNDLE_TARGET,<br/>then run the Reddit job"]
    end
```

- **Tests** (`.github/workflows/tests.yml`) run on every pull request and on pushes to branches other than `main` (pushes to `main` run them through `deploy.yml`, using `workflow_call`). There are three jobs:
  - `pytest`: `hourly_weather_report` on Python 3.11, installing `requirements.txt` with pip.
  - `reddit-pytest`: `reddit_sentiment_analysis` with Java 17 (Temurin), uv and Python 3.11, running `uv run --locked --no-default-groups --group test pytest`.
  - `incident-app-pytest`: `incident_management_app` with uv and Python 3.11, running `uv run --locked pytest`.
- **Deploy** (`.github/workflows/deploy.yml`): pull requests to `main` validate both ETL bundles. A push to `main` runs all three test jobs and, only if they pass, validates and deploys both ETL bundles, then runs the Reddit job. Deploys are queued, not cancelled. Validation and deployment use the same `--target`, set by the `BUNDLE_TARGET` secret. The workflow needs the `DATABRICKS_HOST`, `DATABRICKS_TOKEN` and `BUNDLE_TARGET` secrets. `incident_management_app` is intentionally not in `deploy.yml`.

## Repository structure

```
data-foundary/
├── hourly_weather_report/      # NOAA weather ETL bundle
├── reddit_sentiment_analysis/  # Reddit sentiment ETL bundle (input CSV in fixtures/)
├── incident_management_app/    # Incident Databricks App and loader job bundle
├── scripts/                    # Offline tools: fixture CSV builders/generator and a one-time table migration SQL
├── .github/workflows/          # Test and deploy pipelines
├── .claude/agents/             # Claude Code subagents (reviewers, test writer, scaffolder, docs)
└── CLAUDE.md                   # Guidance for Claude Code
```
