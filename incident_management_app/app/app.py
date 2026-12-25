import logging
import os

import streamlit as st
from databricks import sql
from databricks.sdk.core import Config

from store import STATUSES, list_incidents, set_status

TABLE_NAME = os.environ["TABLE_NAME"]


def run(operation, *args):
    """Run a store function on a fresh connection, authenticated as the app's service principal."""
    cfg = Config()
    with sql.connect(
        server_hostname=cfg.host.removeprefix("https://"),
        http_path=f"/sql/1.0/warehouses/{os.environ['DATABRICKS_WAREHOUSE_ID']}",
        credentials_provider=lambda: cfg.authenticate,
    ) as connection, connection.cursor() as cursor:
        return operation(cursor, TABLE_NAME, *args)


@st.cache_data(ttl=30, show_spinner="Loading incidents...")
def load():
    return run(list_incidents)


st.set_page_config(page_title="Incident management", layout="wide")
st.title("Incident management")

try:
    incidents = load()
except Exception:
    logging.exception("Loading incidents failed")
    st.error("Could not load incidents. Check that the load job has run, then see the app logs.")
    st.stop()

if message := st.session_state.pop("message", None):
    st.success(message)

shown = incidents
for column in ("status", "severity", "platform"):
    options = list(STATUSES) if column == "status" else sorted(incidents[column].dropna().unique())
    if selected := st.sidebar.multiselect(column.title(), options):
        shown = shown[shown[column].isin(selected)]
if st.sidebar.button("Refresh"):
    load.clear()
    st.rerun()

active = shown[shown["status"] != "resolved"]
for box, label, value in zip(
    st.columns(4),
    ("Incidents", "Open", "Unresolved SEV1", "Users affected (unresolved)"),
    (
        len(shown),
        (shown["status"] == "open").sum(),
        (active["severity"] == "SEV1").sum(),
        active["affected_users"].sum(),
    ),
):
    box.metric(label, f"{value:,}")

st.dataframe(shown, hide_index=True)

st.subheader("Change status")
if shown.empty:
    st.info("No incidents match the filters.")
    st.stop()

titles = dict(zip(shown["incident_id"], shown["title"]))
current = dict(zip(shown["incident_id"], shown["status"]))
incident_id = st.selectbox("Incident", list(titles), format_func=lambda i: f"{i}: {titles[i]}")
status = st.selectbox(
    "New status",
    STATUSES,
    index=STATUSES.index(current[incident_id]) if current[incident_id] in STATUSES else 0,
    key=f"status-{incident_id}-{current[incident_id]}",
)
if st.button("Update status", disabled=status == current[incident_id]):
    try:
        run(set_status, incident_id, status)
    except Exception:
        logging.exception("Updating %s failed", incident_id)
        st.error("Update failed. See the app logs.")
    else:
        load.clear()
        st.session_state["message"] = f"{incident_id} is now {status}."
        st.rerun()
