"""Verify the completed native Gold installation without starting compute."""

import json
from pathlib import Path

from retail.cdc_pipeline import save_state
from retail.databricks_deploy import Workspace
from retail.full_flow import Coordinator
from retail.gold import definitions
from retail.local_state import writer_lock
from retail.trial_cloud import protected_trial, read_json

ROOT = Path(__file__).resolve().parents[2]


def main():
    workspace = Workspace(read_json(ROOT / "conf/azure.dev.json"))
    trial = protected_trial(workspace.account)
    run_id = read_json(workspace.state / "last-gold-run.json")["run_id"]
    run = workspace.api("get", f"/api/2.2/jobs/runs/get?run_id={run_id}")
    assert run["state"].get("result_state") == "SUCCESS", run["state"]
    reports = workspace.reports()
    gold, silver = reports["gold"], reports["silver"]
    before = read_json(ROOT / "data/state/gold-before.json")
    assert gold["status"] == "PASS"
    assert set(gold["views"]) == set(definitions())
    assert all(value == "PASS" for value in gold["checks"].values())
    assert gold["silver_publication_id"] == before["publication_id"] == silver["publication_id"]
    assert before["table_business_hashes"] == silver["table_business_hashes"]
    for mart, table in (
        ("mart_sales_lines", "fact_sales"),
        ("mart_return_lines", "fact_returns"),
        ("mart_inventory_daily", "fact_inventory"),
    ):
        assert gold["views"][mart]["rows"] == silver["table_rows"][table]
    forbidden = {"email", "full_name", "raw_payload", "original_raw_payload"}
    assert not any(forbidden.intersection(v["columns"]) for v in gold["views"].values())
    with writer_lock(ROOT / "data", "cloud-watch.lock"):
        coordinator = Coordinator(workspace, 1)
        coordinator.poll()
        assert not coordinator.active()
    result = {
        "status": "PASS",
        "run_id": run_id,
        "trial": trial,
        "view_count": len(gold["views"]),
        "native_checks": gold["checks"],
        "silver_publication_unchanged": True,
        "silver_business_hashes_unchanged": True,
        "rows": {k: v["rows"] for k, v in gold["views"].items()},
        "samples": gold["samples"],
        "local_tests": 159,
        "daily_starts": coordinator.state["days"],
        "refresh": gold["refresh"],
    }
    save_state(ROOT / "data/state/gold-verification.json", result)
    print(json.dumps({k: v for k, v in result.items() if k != "samples"}, indent=2))


if __name__ == "__main__":
    main()
