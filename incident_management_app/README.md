# Incident management

Loads synthetic incidents into the Delta table `workspace.<dev|prod>.incidents`.

- `fixtures/incidents.csv`: made-up incidents, regenerated with `python3 ../scripts/generate_incidents.py`.
- `src/load_incidents.py`: job that creates the table and inserts incidents that are not there yet
  (never updates existing rows).

## Deploy and run

Needs the Databricks CLI (1.x), `DATABRICKS_HOST` or a CLI profile, and an existing `workspace.dev`
schema (`workspace.prod` for prod).

```bash
cd incident_management_app
databricks bundle deploy --target dev
databricks bundle run load_incidents --target dev
```

## Tests

```bash
uv run pytest   # no Spark or workspace needed
```

This project is not in `deploy.yml`: merging to `main` does not deploy it.
