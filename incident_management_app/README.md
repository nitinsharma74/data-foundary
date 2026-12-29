# Incident management

This folder has two things:

1. **Loader job**: puts fake incidents into a table, `workspace.<dev|prod>.incidents`.
2. **Incidents app**: a web page that shows that table. Read-only for now.

## How the app works

- It is a small Python web server (FastAPI) in `app/`.
- It reads the table through a SQL warehouse.
- The table name comes from the bundle, so dev shows dev data and prod shows prod data.
- Results are kept for 45 seconds, so repeated page loads don't hit the warehouse each time.
- Databricks runs it for you. No servers to manage.
- It runs as a service account, not as you. **Anyone who can open the app sees every incident.**

Files:

| File | What it does |
|---|---|
| `app/app.py` | The code. `/` shows a table of the 200 newest incidents. |
| `app/app.yaml` | How to start it, and which warehouse and table to use. |
| `app/requirements.txt` | Python packages, pinned to tested versions. |
| `resources/incidents_app.yml` | Tells the bundle to create the app and gives it access to the warehouse and table. |
| `databricks.yml` | Variables: `app_name`, `warehouse_id`, `catalog`, `schema`. |

## Deploy to dev

Run these from `incident_management_app/`:

1. Deploy the bundle (creates the job and the app):
   `databricks bundle deploy --target dev --profile DEFAULT`
2. Fill the table with incidents:
   `databricks bundle run load_incidents --target dev --profile DEFAULT`
3. Start the app:
   `databricks bundle run incidents_view --target dev --profile DEFAULT`

The app URL is printed in step 3. You can also get it with `databricks apps get incidents-<your-name> --profile DEFAULT`.

### One-time permission for the app

The bundle gives the app `SELECT` on the table. It does not give the app access to the catalog or schema. Do this once, after the first deploy.

1. Get the app's service account ID:
   `databricks apps get incidents-<your-name> --profile DEFAULT -o json`
   Copy the `service_principal_client_id` value.
2. Run these two statements in the SQL editor (or with `databricks experimental aitools tools query`). Replace `<SP_ID>`:
   ```sql
   GRANT USE CATALOG ON CATALOG workspace TO `<SP_ID>`;
   GRANT USE SCHEMA ON SCHEMA workspace.dev TO `<SP_ID>`;
   ```

For prod, use `workspace.prod` in the second statement and `--target prod` in the commands.

If the page is blank or errors, check the logs:
`databricks apps logs incidents-<your-name> --profile DEFAULT`

## Tests

```bash
uv run pytest
```

These cover the loader and the page's HTML escaping. No Spark or workspace needed.

## Security notes

- The app takes no user input. The table name comes from the bundle, so nothing user-supplied reaches SQL.
- Incident text is HTML-escaped before it is shown. A test checks this.
- No secrets are stored in this repo. The warehouse ID is in `databricks.yml`, the same as the other bundles.
- The app's service account reads all rows. Any viewer sees all rows. Fine for test data. For real data, switch the app to on-behalf-of-user auth first.
- Packages are pinned in `app/requirements.txt`. Update them only by re-locking with `uv lock` and retesting.

## Known limits

- The app is read-only. Editing, status tracking and comments need a Lakebase (Postgres) database. Not built yet.
- Prod shows `workspace.prod.incidents`. That table only has rows after you run the loader with `--target prod`.

## Next step

Open the app URL from step 3 and check that the table shows rows. If it's blank, run the two `GRANT` statements above.
