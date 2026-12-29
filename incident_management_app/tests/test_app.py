import app as incidents_app


def test_index_escapes_incident_text(monkeypatch):
    # Incident text comes from data, so a title like <script> must show as text, not run.
    row = {column: "" for column in incidents_app.COLUMNS}
    row["title"] = "<script>alert(1)</script>"
    monkeypatch.setattr(incidents_app, "fetch_incidents", lambda: [row])

    page = incidents_app.index()

    assert "<script>" not in page
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in page
