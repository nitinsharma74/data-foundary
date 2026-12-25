"""SQL for the incidents table. Takes an open cursor so it can be tested without a warehouse."""
import re

import pandas as pd

TABLE_NAME_PATTERN = re.compile(r"[a-zA-Z_][a-zA-Z0-9_.]*")
STATUSES = ("open", "acknowledged", "resolved")


def _check_table_name(table_name: str) -> None:
    if not TABLE_NAME_PATTERN.fullmatch(table_name):
        raise ValueError(f"Invalid table name '{table_name}'")


def list_incidents(cursor, table_name: str) -> pd.DataFrame:
    _check_table_name(table_name)
    # shortcut: loads the whole table and filters in the app; push filters into SQL past ~50k rows.
    cursor.execute(
        "SELECT incident_id, detected_at, severity, status, platform, region, service, "
        f"issue_type, affected_users, title, description FROM {table_name} "
        "ORDER BY detected_at DESC"
    )
    columns = [column[0] for column in cursor.description]
    return pd.DataFrame([list(row) for row in cursor.fetchall()], columns=columns)


def set_status(cursor, table_name: str, incident_id: str, status: str) -> None:
    _check_table_name(table_name)
    if status not in STATUSES:
        raise ValueError(f"Invalid status '{status}'")
    cursor.execute(
        f"UPDATE {table_name} SET status = :status WHERE incident_id = :incident_id",
        {"status": status, "incident_id": incident_id},
    )
