"""Bounded release acceptance for the manually approved local deployment job."""

import argparse
import json
import time
from pathlib import Path

from retail.cdc_pipeline import save_state
from retail.cloud_test import verify_test
from retail.databricks_deploy import Workspace
from retail.environments import PROJECT, load_account, remaining
from retail.full_flow import india_day, run
from retail.release import verify
from retail.trial_cloud import protected_trial, read_json
from retail.validation import ContractError


def wait_success(workspace, run_id, timeout=2100):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = workspace.api("get", f"/api/2.2/jobs/runs/get?run_id={run_id}")
        state = result.get("state", {})
        if state.get("result_state"):
            if state["result_state"] != "SUCCESS":
                raise ContractError("Acceptance run failed: " + json.dumps(state))
            return result
        if state.get("life_cycle_state") in {"INTERNAL_ERROR", "SKIPPED", "TERMINATED"}:
            raise ContractError("Acceptance run ended without SUCCESS: " + json.dumps(state))
        time.sleep(15)
    raise ContractError("Acceptance timed out. Inspect the existing run before submitting another.")


def accept_qa(release):
    manifest, _ = verify(release)
    workspace = Workspace(load_account("qa"))
    dev = Workspace(load_account("dev"))
    prior = read_json(dev.state / "release.json", {})
    if prior.get("sha256") != manifest["sha256"]:
        raise ContractError("Deploy this exact release to DEV before promoting to QA")
    protected_trial(workspace.account)
    if remaining(PROJECT, india_day()) < 6:
        raise ContractError(
            "QA acceptance requires six remaining shared trial starts before generation"
        )
    workspace.deploy(release)
    flow = run(workspace, duration=30, max_starts=5, drain_seconds=3600, test_sources=True)
    if flow.get("status") != "COMPLETE":
        raise ContractError("QA four-source flow did not complete: " + str(flow.get("status")))
    checks = verify_test(workspace)
    gold = workspace.run_gold()
    wait_success(workspace, gold["run_id"])
    report = workspace.reports()["gold"]
    if (
        report.get("status") != "PASS"
        or report.get("silver_publication_id") != checks["publication_id"]
    ):
        raise ContractError("Gold validation did not pass against the accepted Silver publication")
    result = {
        "status": "PASS",
        "environment": "qa",
        "release": manifest,
        "four_sources": checks,
        "gold_run_id": gold["run_id"],
        "gold_checks": report["checks"],
    }
    save_state(workspace.state / "release-validation.json", result)
    # This remains local; no persistent paid Actions artifact storage is needed.
    save_state(Path(release) / "qa-validation.json", result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release", required=True)
    args = parser.parse_args()
    print(json.dumps(accept_qa(args.release), indent=2))


if __name__ == "__main__":
    main()
