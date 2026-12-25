# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Repository layout

A monorepo of independent Databricks projects, each its own **Databricks Asset Bundle** with its own `databricks.yml`, `pyproject.toml`, `src/`, `tests/`, and `resources/`. Always `cd` into a project directory before running uv, pytest, or databricks commands; there is no root-level Python project.

- `hourly_weather_report/`: pulls recent NOAA observations (api.weather.gov, last 50 per station) for the stations in `src/constants/weather_constants.py` and writes them to a Delta table.
- `reddit_sentiment_analysis/`: loads a pre-built Reddit CSV from `fixtures/`, cleans it with Spark, and upserts posts plus flattened comments into two Delta tables.
- `incident_management_app/`: Streamlit Databricks App (`app/`) to view incidents and change status, plus a `load_incidents` job (`src/`) that fills `<catalog>.<schema>.incidents` from `fixtures/incidents.csv`.
- `scripts/`: offline helpers, not deployed. They produce the Reddit and incident fixture CSVs (see below).

## Commands

```bash
# hourly_weather_report (pytest.ini sets pythonpath=.; tests import `from src import ...`)
cd hourly_weather_report
uv sync --dev                     # or: pip install -r requirements.txt (what CI uses)
uv run pytest
uv run pytest tests/test_weather_hourly_ingestor.py::test_fetch_hourly_weather_parses_rows

# reddit_sentiment_analysis (pyproject sets pytest pythonpath=["src"]; tests import `get_reddit_data` directly)
cd reddit_sentiment_analysis
uv sync --dev                     # dev group = databricks-connect; the tests need the test group instead
UV_PROJECT_ENVIRONMENT=.venv-test uv run --no-default-groups --group test pytest   # needs Java; ~2.5 min
UV_PROJECT_ENVIRONMENT=.venv-test uv run --no-default-groups --group test pytest tests/test_get_reddit_data.py::test_flatten_comments_handles_deep_nesting
uv run python src/get_reddit_data.py --table-name workspace.dev.reddit_data  # needs Spark+Delta

# incident_management_app (tests need no Spark or workspace)
cd incident_management_app
uv run pytest
python3 ../scripts/generate_incidents.py   # regenerate fixtures/incidents.csv (fixed seed)

# Deploy (any project)
# Host is not in databricks.yml: set DATABRICKS_HOST or use a CLI profile
databricks bundle validate
databricks bundle deploy --target dev    # dev is default: resources prefixed, weather schedule paused
databricks bundle deploy --target prod   # un-pauses the weather schedule; one account only (others get duplicate jobs)
databricks bundle run reddit_sentiment_analysis_daily --target <target>  # Reddit has no schedule
# incident app, after deploy, in this order (not in deploy.yml):
databricks bundle run load_incidents --target <target>
databricks bundle run incident_app --target <target>   # rerun after changing app/
```

## Architecture notes

- **Job shape is the same in both ETL bundles.** `resources/*_job.yml` defines a serverless `spark_python_task` (environment_version 3) that runs the `src/*.py` script with `--table-name ${var.catalog}.${var.schema}.<name>`, then a `dashboard_task` that refreshes the Lakeview dashboard defined in `resources/*.lvdash.json` (dashboard YAML pins a SQL `warehouse_id`). `schema` is `dev` or `prod` per target (no table prefixes). Dashboard YAML sets `dataset_catalog`/`dataset_schema` from the same variables, so keep the JSON queries free of catalog and schema. Renaming a table means updating the dashboard JSON too. Both jobs email the deploying user on failure. Weather retries its ETL task twice and refreshes the dashboard even after a failure; the Reddit job has no schedule.
- **Incident app**: the job only inserts new `incident_id`s (`MERGE ... WHEN NOT MATCHED`), so status changes made in the app survive reruns; it also grants the app's service principal access, so run it before using the app. Neither target shares the app with other users (anyone who can open it can change any status); don't add target-level permissions, which would grant `CAN_USE` on the app. Keep `app/requirements.txt` and the dev group pins in `pyproject.toml` in step. The region `NA` must not be read as missing (`keep_default_na=False`).
- **Workspace host is left out of `databricks.yml` on purpose** (public repo). It comes from the `DATABRICKS_HOST` env var/secret or the CLI profile; don't add it.
- **Schemas `workspace.dev` and `workspace.prod` must exist** before a deploy or run; the bundles don't create them. `scripts/migrate_to_target_schemas.sql` is a one-time, hand-run (step by step) move from the old `workspace.default.<target>_*` tables.
- **Prod permissions**: the `users` group has `CAN_VIEW` (incident app: on the load job only).
- **Scripts run as plain files on Databricks, not as installed packages.** That is why `weather_hourly_ingestor.py` tries `from src.constants...` first and falls back to `from constants...`. Keep both import paths working.
- **Write semantics differ between projects.**
  - Weather: a single `MERGE WITH SCHEMA EVOLUTION` on `(station_id, observation_timestamp)`, creating the table on first run. Source rows are deduplicated on those keys first, and the constructor validates the table name with `TABLE_NAME_PATTERN.fullmatch`. Each run fetches the last 50 observations per station, so it backfills missed ones and refreshes overlapping rows (including `ingested_at`). Malformed or timestamp-less observations are skipped individually. A station fails on a request/JSON error, or with malformed observations and no usable ones; it is logged, the other rows are written, then the run raises.
  - Reddit: `MERGE INTO` on `id` (posts) and `comment_id` (`<table>_comments`). `_validate_table_name` guards the table name because it is interpolated into SQL. A column-name mismatch with the existing table raises, as does malformed comments JSON.
- **Reddit fixture discovery**: `_fixture_path()` walks up from the script file and the cwd looking for `fixtures/reddit_crunchyroll_<N>days.csv`. Exactly one matching file is allowed (replace the old one, don't add a second). The file is deployed with the bundle and always read with pandas, then converted to Spark, because Spark can't read workspace files directly. Comments are a JSON string column of nested `replies`, flattened via `mapInPandas` for Serverless compatibility.
- **Fixture data pipeline (offline)**: `scripts/fetch_reddit_data.py` scrapes r/crunchyroll, scores sentiment with a HuggingFace transformer (`spacesedan/reddit-sentiment-analysis-longformer`), and uses local Ollama models (`llama3.2:1b` for summaries, `deepseek-r1:8b` for device/issue_type classification) to write `reddit_crunchyroll_<DAYS_BACK>days.csv`. Run it with `cd scripts && uv run fetch_reddit_data.py` (PEP 723 header; Ollama must be running). Sentiment is 70% title/body, 30% comments; a post is skipped if any comment request fails. `scripts/fix_csv.py FILE.csv [--fix|--stats]` corrects `issue_type`/`device` against `link_flair_text`; its `FLAIR_TO_ISSUE_TYPE` is the single mapping, imported by the scraper. Copy the result into `reddit_sentiment_analysis/fixtures/`. CSV columns are matched to `SCHEMA` in `get_reddit_data.py` by name (extra ignored, missing raises).

## Testing notes

- `scripts/test_scripts.py` is run by hand, not in CI: `cd scripts && uv run --no-project --with requests --with pytest pytest test_scripts.py`.
- Weather tests stub `pyspark` through `sys.modules` mocks, so they run without Spark.
- Weather tests patch the module-level `SparkSession` through `_patch_spark`. Don't `monkeypatch.setattr` on children of the shared pyspark MagicMock: pytest 9.2+ (pinned in requirements.txt) undoes that with `delattr`, which breaks later tests.
- Reddit tests use the `test` dependency group (OSS `pyspark==3.5.*`, `delta-spark==3.3.*`), which `[tool.uv] conflicts` with `dev` (databricks-connect). Always run them in a separate venv (`UV_PROJECT_ENVIRONMENT=.venv-test`, gitignored): databricks-connect and pyspark both install into `pyspark/`, so switching groups in one `.venv` corrupts it.
- `tests/conftest.py` provides a session-scoped `spark_session` (`local[1]`, UTC, Arrow enabled as on Serverless, temp warehouse) with Delta enabled only if `delta-spark` is importable (Delta tests `skipif` otherwise). Delta jars download from Maven on first run. It `addPyFile`s `src/get_reddit_data.py` because `mapInPandas` workers don't see pytest's pythonpath.
- Reddit tests read the real fixture CSV. `_validate_table_name` uses `TABLE_NAME_PATTERN.fullmatch`; don't switch back to `match` with `$`, which accepts a trailing newline (covered by `test_validate_table_name_rejects_trailing_newline`).

## Subagents (.claude/agents)

- `bundle-reviewer` (read-only): checks bundle config contracts after changes to `databricks.yml` or `resources/`.
- `spark-delta-reviewer` (read-only): reviews `src/` code for Serverless/Delta correctness.
- `test-writer`: adds and runs tests in each project's test style.
- `bundle-scaffolder`: creates a new bundle project and wires it into CI.
- `docs-maintainer`: keeps the READMEs and this file in sync with the code.

None of these agents deploys or commits.

### When to start them (no need to ask)

Start these agents on your own whenever the trigger applies; the user does not need to name them. Treat this section as standing permission to delegate.

| Trigger | Agent(s) |
|---|---|
| Edited `databricks.yml` or anything in `resources/` | `bundle-reviewer` |
| Edited any `*/src/**/*.py` | `spark-delta-reviewer` |
| New or changed `src/` logic without a covering test, or a bug fix | `test-writer` |
| Asked to add a new pipeline, job, or project folder | `bundle-scaffolder` |
| A finished change touched `src/`, `resources/`, `databricks.yml`, `pyproject.toml`, `scripts/`, or `.github/workflows/` | `docs-maintainer` |
| Asked to "review" or "audit" a bundle | `bundle-reviewer` + `spark-delta-reviewer` |

How to run them:
- **Run read-only reviewers in parallel.** When both `bundle-reviewer` and `spark-delta-reviewer` apply, start them in the same message.
- **Run file-editing agents one at a time.** `test-writer`, `docs-maintainer`, and `bundle-scaffolder` edit files, so don't run two of them on the same project at once. If they must run concurrently, use `isolation: "worktree"`.
- **Order after an edit:** reviewers (parallel) → fix confirmed findings → `test-writer` → `docs-maintainer`.
- **Don't start agents for trivial changes:** typo fixes, comment-only edits, or pure questions/explanations.
- **Check findings before acting on them.** Relay agent findings to the user and verify them before fixing; agent output is not user approval.

## CI/CD (.github/workflows)

- `tests.yml` (every PR, pushes to branches other than `main`, and `workflow_call`): job `pytest` runs `hourly_weather_report` tests (Python 3.11, pip + requirements.txt). Job `reddit-pytest` runs `reddit_sentiment_analysis` tests with Java 17 + setup-uv (Python 3.11): `uv run --locked --no-default-groups --group test pytest`. `--locked` means `uv.lock` must be up to date with pyproject.toml. Job `incident-app-pytest` runs `incident_management_app` tests with setup-uv (Python 3.11): `uv run --locked pytest`.
- `deploy.yml`: on PRs to main, `databricks bundle validate --target` for both ETL bundles (`incident_management_app` is intentionally not in `deploy.yml`). On push to main, the `deploy` job `needs` a `test` job that calls `tests.yml`, then validates and deploys both ETL bundles to `secrets.BUNDLE_TARGET` and runs the Reddit job. A merge to main deploys. Deploys are queued (`concurrency`, no cancel) and `databricks/setup-cli` is pinned to a commit SHA.
