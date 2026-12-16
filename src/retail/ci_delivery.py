"""Bounded release acceptance for the manually approved local deployment job."""

import argparse
import json
import time
from pathlib import Path

from retail.cdc_pipeline import save_state
from retail.cloud_test import verify_test
from retail.databricks_deploy import Workspace
from retail.environments import PROJECT, data_root, load_account, remaining
from retail.full_flow import Coordinator, india_day, run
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


def resume_test(workspace, flow, timeout=2400):
    """Finish the same sealed cohort after a local interruption; never regenerate."""
    coordinator = Coordinator(workspace, 1)
    cohort = coordinator.state.get("cohort") or coordinator.state.get("last_completed_cohort")
    if not cohort or flow.get("transport_pending") != {"events": 0, "files": 0}:
        raise ContractError("Only a sealed, fully uploaded test can be resumed")
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        coordinator.tick(cohort["required"], cohort["reference"], time.time(), allow_bronze=False)
        if coordinator.state["silver"].get("committed_fingerprint") == cohort["token"]:
            if flow.get("error"):
                flow["recovery"] = {
                    "previous_error": flow.pop("error"),
                    "reused_test_id": flow["test_id"],
                }
            flow.update(
                status="COMPLETE",
                jobs=coordinator.records(),
                generation_running=False,
                finished_at=time.time(),
            )
            save_state(data_root(PROJECT, workspace.account) / "state/full-flow.json", flow)
            return flow
        if not coordinator.active():
            raise ContractError("Existing acceptance failed; inspect its runs before a new test")
        time.sleep(15)
    raise ContractError("Resume timed out; existing cloud run was not resubmitted")


def accept_environment(release, environment="qa"):
    if environment not in {"qa", "prod"}:
        raise ContractError("Release acceptance supports QA or PROD only")
    manifest, _ = verify(release)
    workspace = Workspace(load_account(environment))
    dev = Workspace(load_account("dev" if environment == "qa" else "qa"))
    prior = read_json(dev.state / "release.json", {})
    if prior.get("sha256") != manifest["sha256"]:
        raise ContractError(
            "Deploy this exact release to the preceding environment before promotion"
        )
    protected_trial(workspace.account)
    current = read_json(workspace.state / "release.json", {})
    previous_flow = read_json(data_root(PROJECT, workspace.account) / "state/full-flow.json", {})
    resumable = (
        current.get("sha256") == manifest["sha256"]
        and previous_flow.get("test_id")
        and previous_flow.get("generation", {}).get("result", {}).get("status") == "COMPLETE"
        and previous_flow.get("transport_pending") == {"events": 0, "files": 0}
    )
    if remaining(PROJECT, india_day()) < (1 if resumable else 6):
        raise ContractError(
            f"{environment.upper()} acceptance requires six remaining shared trial starts before generation"
        )
    if resumable:
        flow = resume_test(workspace, previous_flow)
    else:
        workspace.deploy(release)
        flow = run(workspace, duration=30, max_starts=5, drain_seconds=3600, test_sources=True)
    if flow.get("status") != "COMPLETE":
        raise ContractError(
            environment.upper() + " four-source flow did not complete: " + str(flow.get("status"))
        )
    checks = verify_test(workspace)
    gold = read_json(workspace.state / "last-gold-run.json", {})
    prior_gold = workspace.reports().get("gold", {})
    if prior_gold.get("silver_publication_id") != checks["publication_id"]:
        if gold.get("publication_id") != checks["publication_id"]:
            gold = workspace.run_gold()
            gold["publication_id"] = checks["publication_id"]
            save_state(workspace.state / "last-gold-run.json", gold)
        wait_success(workspace, gold["run_id"])
    Coordinator(workspace, 1).poll(retry_submissions=False)
    report = workspace.reports()["gold"]
    if (
        report.get("status") != "PASS"
        or report.get("silver_publication_id") != checks["publication_id"]
    ):
        raise ContractError("Gold validation did not pass against the accepted Silver publication")
    result = {
        "status": "PASS",
        "environment": environment,
        "release": manifest,
        "four_sources": checks,
        "gold_run_id": gold["run_id"],
        "gold_checks": report["checks"],
    }
    save_state(workspace.state / "release-validation.json", result)
    # This remains local; no persistent paid Actions artifact storage is needed.
    save_state(Path(release) / f"{environment}-validation.json", result)
    return result


def accept_qa(release):
    return accept_environment(release, "qa")


def accept_prod(release, reason):
    """Promote only a QA-accepted wheel, then use six bounded starts at most."""
    import subprocess

    from retail.environment_setup import configure_cloud, prepare
    from retail.environments import source_path
    from retail.production import approve, qa_acceptance
    from retail.sources import connect_source, load_source_config

    account = load_account("prod")
    protected_trial(account)
    qa_acceptance(release)
    if remaining(PROJECT, india_day()) < 6:
        raise ContractError("PROD acceptance requires six remaining shared trial starts")
    with connect_source(load_source_config(source_path(PROJECT, load_account("dev")))) as source:
        services = source._rows(
            "SELECT status_desc FROM sys.dm_server_services WHERE servicename LIKE 'SQL Server Agent%'"
        )
        if not services or services[0]["status_desc"] != "Running":
            raise ContractError("Start local SQLSERVERAGENT before PROD setup/acceptance")
    approve(release, reason)
    subprocess.run(
        [
            "powershell",
            "-NoProfile",
            "-File",
            str(PROJECT / "source_sql/apply.ps1"),
            "-Database",
            "RetailPS07Prod",
            "-EnableCdc",
            "-ApprovedProdRelease",
            str(Path(release).resolve()),
        ],
        cwd=PROJECT,
        check=True,
    )
    prepare("prod")
    configure_cloud("prod")
    result = accept_environment(release, "prod")
    save_state(data_root(PROJECT, account) / "state/prod-rollout.json", result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release", required=True)
    args = parser.parse_args()
    print(json.dumps(accept_qa(args.release), indent=2))


if __name__ == "__main__":
    main()
