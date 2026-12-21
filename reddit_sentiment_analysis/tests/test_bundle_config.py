import json
import re
from pathlib import Path

RESOURCES = Path(__file__).resolve().parents[1] / "resources"


def test_dashboard_queries_use_unqualified_table_names():
    dashboard = json.loads((RESOURCES / "reddit_analysis.lvdash.json").read_text())
    query = "".join(line for d in dashboard["datasets"] for line in d["queryLines"])

    tables = set(re.findall(r"(?:FROM|JOIN)\s+([\w.]*reddit_data\w*)", query))

    assert tables == {"reddit_data", "reddit_data_comments", "enriched_reddit_data"}


def test_dashboard_and_job_follow_the_target_schema():
    dashboard_yml = (RESOURCES / "reddit_dashboard.yml").read_text()

    assert "dataset_catalog: ${var.catalog}" in dashboard_yml
    assert "dataset_schema: ${var.schema}" in dashboard_yml
    assert '"${var.catalog}.${var.schema}.reddit_data"' in (RESOURCES / "reddit_job.yml").read_text()
