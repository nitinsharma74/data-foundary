import html
import os
import time
from functools import lru_cache

from databricks import sql
from databricks.sdk.core import Config
from fastapi import FastAPI
from fastapi.responses import HTMLResponse

app = FastAPI(title="Incidents")
COLUMNS = ["incident_id", "title", "service", "region", "severity", "status", "detected_at", "affected_users"]
CACHE_SECONDS = 45


def _query_incidents() -> list[dict]:
    # INCIDENTS_TABLE is set per target in resources/incidents_app.yml, never from user input.
    query = f"SELECT {', '.join(COLUMNS)} FROM {os.environ['INCIDENTS_TABLE']} ORDER BY detected_at DESC LIMIT 200"
    # Built here, not at import, so importing the app needs no credentials (CI has none).
    cfg = Config()  # service principal credentials injected by Databricks Apps
    with sql.connect(
        server_hostname=cfg.host,
        http_path=f"/sql/1.0/warehouses/{os.environ['DATABRICKS_WAREHOUSE_ID']}",
        credentials_provider=lambda: cfg.authenticate,
    ) as conn, conn.cursor() as cur:
        cur.execute(query)
        return [dict(zip(COLUMNS, row)) for row in cur.fetchall()]


@lru_cache(maxsize=1)
def _cached_incidents(time_bucket: int) -> list[dict]:
    return _query_incidents()


def fetch_incidents() -> list[dict]:
    # shortcut: 45-second cache per process, upgrade to a shared cache if viewers need fresher data
    return _cached_incidents(int(time.time() // CACHE_SECONDS))


@app.get("/", response_class=HTMLResponse)
def index() -> str:
    rows = "".join(
        "<tr>" + "".join(f"<td>{html.escape(str(r[c]))}</td>" for c in COLUMNS) + "</tr>"
        for r in fetch_incidents()
    )
    head = "".join(f"<th>{c}</th>" for c in COLUMNS)
    return f"<h1>Incidents</h1><table border=1 cellpadding=4><tr>{head}</tr>{rows}</table>"
