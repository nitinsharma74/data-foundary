# Incident management app

A Streamlit Databricks App to view incidents and change their status. Data lives in the Delta table
`workspace.<dev|prod>.incidents`; the app reads and writes it through a SQL warehouse.

- `fixtures/incidents.csv`: synthetic incidents.
- `src/load_incidents.py`: job that creates the table, inserts incidents that are not there yet
  (never updates, so status changes survive reruns) and grants the app's service principal access.
- `app/`: the app. `resources/`: the job and the app.

## Deploy and run

Needs the Databricks CLI (1.x), `DATABRICKS_HOST` or a CLI profile, and an existing `workspace.dev`
schema (`workspace.prod` for prod). The deploying user must be able to grant `USE CATALOG`,
`USE SCHEMA`, `SELECT` and `MODIFY`. Run in this order:

```bash
cd incident_management_app
databricks bundle validate --target dev
databricks bundle deploy --target dev              # creates the app and the job
databricks bundle run load_incidents --target dev  # creates and fills the table, grants access
databricks bundle run incident_app --target dev    # starts the app and deploys its code
```

`databricks bundle summary --target dev` prints the app URL. A running app is billed; stop it with
`databricks apps stop <app-name>`. Rerun the last command after changing anything in `app/`.

Override the warehouse with `--var warehouse_id=<id>`. The dev app is named
`inc-<your user name>` and must be 30 characters or fewer; override with `--var app_name=<name>`.

## Access

Anyone who can open the app can change any incident's status, because the app writes as its own
service principal. Changes are not attributed to a user or logged. So neither target shares the app
with other users (workspace admins still have access); in prod, `users` only get `CAN_VIEW` on the
load job. To share it, add `permissions` with `level: CAN_USE` to the app in
`resources/incident_app.yml`.

## Tests

```bash
uv run pytest   # no Spark or workspace needed
```

This project is not in `deploy.yml`: merging to `main` does not deploy it.
