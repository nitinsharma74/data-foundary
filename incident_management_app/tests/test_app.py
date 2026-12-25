from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from streamlit.testing.v1 import AppTest

import store

APP = str(Path(__file__).parents[1] / "app" / "app.py")
COLUMNS = (
    "incident_id detected_at severity status platform region service "
    "issue_type affected_users title description"
).split()
ROWS = [
    ("INC-1", datetime(2026, 9, 24), "SEV1", "open", "Web", "NA", "cdn", "buffering", 10, "A", "a"),
    ("INC-2", datetime(2026, 9, 23), "SEV3", "resolved", "iOS", "EU", "auth", "login_failure", 5, "B", "b"),
]


@pytest.mark.parametrize("table, status", [("t", "closed"), ("t; DROP TABLE x", "open")])
def test_set_status_rejects_bad_input(table, status):
    cursor = MagicMock()
    with pytest.raises(ValueError):
        store.set_status(cursor, table, "INC-1", status)
    cursor.execute.assert_not_called()


def test_app_filters_and_updates_status(monkeypatch):
    monkeypatch.setenv("TABLE_NAME", "workspace.dev.incidents")
    monkeypatch.setenv("DATABRICKS_WAREHOUSE_ID", "abc")
    with patch("databricks.sql.connect") as connect, patch("databricks.sdk.core.Config"):
        connection = connect.return_value.__enter__.return_value
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.description = [(name,) for name in COLUMNS]
        cursor.fetchall.return_value = ROWS

        app = AppTest.from_file(APP, default_timeout=30).run()
        assert not app.exception and not app.error
        assert [m.value for m in app.metric] == ["2", "1", "1", "10"]

        app.sidebar.multiselect[1].select("SEV1").run()
        assert [m.value for m in app.metric][0] == "1"

        app.selectbox[1].select("acknowledged").run()
        next(b for b in app.button if b.label == "Update status").click().run()

        assert not app.exception and not app.error
        cursor.execute.assert_any_call(
            "UPDATE workspace.dev.incidents SET status = :status WHERE incident_id = :incident_id",
            {"status": "acknowledged", "incident_id": "INC-1"},
        )
        assert app.success[0].value == "INC-1 is now acknowledged."
