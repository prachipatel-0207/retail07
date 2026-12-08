"""One bounded local automation: sources -> Azure transport -> Bronze -> Silver."""

import argparse
import hashlib
import json
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone

from retail.cdc_pipeline import recover_retention_gap, save_state
from retail.databricks_deploy import Workspace
from retail.environments import cloud_root, data_root, load_account, source_path, workflow
from retail.environments import name as environment_name
from retail.local_runtime import Runtime
from retail.local_state import writer_lock
from retail.local_workflow import dataset_scope
from retail.source_scheduler import CADENCE_SECONDS, DAILY_START_LIMIT, InputMonitor, due
from retail.sources import connect_source, load_source_config
from retail.trial_cloud import ROOT, protected_trial, read_json, upload_plan
from retail.trial_cloud import main as cloud_action
from retail.validation import ContractError


def india_day():
    return datetime.now(timezone(timedelta(hours=5, minutes=30))).date().isoformat()


def input_token(records, reference):
    from retail.silver import digest

    return digest(
        {
            "sources": {
                s: records.get(s, {}).get("committed_fingerprint") for s in CADENCE_SECONDS
            },
            "reference": reference,
        }
    )


class Transport:
    def __init__(self, source, should_stop=None, account=None):
        self.source = source
        self.account = account
        self.data = data_root(ROOT, account)
        self.cloud = cloud_root(ROOT, account)
        self.should_stop = should_stop
        self.next_upload = self.next_publish = 0
        self.uploads = self.published = 0

    def pending(self):
        ledger = read_json(self.cloud / "state/uploads.json", {})
        files = sum(
            f"{s}/{hashlib.sha256((p / 'manifest.json').read_bytes()).hexdigest()}" not in ledger
            for s, p in upload_plan(self.data)
        )
        with connect_source(self.source) as sql:
            events = sql._rows(
                "SELECT COUNT(*) n FROM dbo.event_outbox WHERE published_at IS NULL"
            )[0]["n"]
        return {"files": files, "events": events}

    def step(self, now, force=False):
        if force or now >= self.next_upload:
            result = cloud_action(
                ["sync", "--limit", "8", "--environment", environment_name(self.account)],
                stop_requested=self.should_stop,
            )
            self.uploads += len(result["deliveries"])
            self.next_upload = time.time() + (1 if len(result["deliveries"]) == 8 else 30)
        if force or now >= self.next_publish:
            if self.pending()["events"]:
                result = cloud_action(
                    ["publish", "--limit", "100", "--environment", environment_name(self.account)],
                    stop_requested=self.should_stop,
                )
                self.published += result["events_acknowledged_and_marked"]
            self.next_publish = time.time() + 5
        return self.pending()


class Coordinator:
    """Durable job submissions, common budget and a coalesced Silver barrier."""

    def __init__(self, workspace, max_starts):
        self.workspace, self.maximum, self.starts = workspace, max_starts, 0
        self.path = workspace.state / "source-scheduler.json"
        self.state = read_json(
            self.path,
            {"source_epoch": workspace.account["source_epoch"], "sources": {}, "days": {}},
        )
        if self.state["source_epoch"] != workspace.account["source_epoch"]:
            raise ContractError("Coordinator state belongs to another dataset")
        for source in CADENCE_SECONDS:
            self.state["sources"].setdefault(source, {})
        self.state.setdefault("silver", {})
        # A new session has a new session budget; tick recomputes any current block.
        self.state.pop("blocked_reason", None)
        self.job_ids = {
            s: str(
                read_json(workspace.state / "bundle.json")["resources"]["jobs"]["bronze_" + s]["id"]
            )
            for s in CADENCE_SECONDS
        }
        for source, record in self.state["sources"].items():
            if (
                record.get("committed_fingerprint")
                and record.get("committed_job_id") != self.job_ids[source]
            ):
                record["untrusted_previous_fingerprint"] = record.pop("committed_fingerprint")
        self.save()

    def save(self):
        save_state(self.path, self.state)

    def remaining(self):
        if self.workspace.account.get("environment"):
            from retail.environments import remaining

            daily = remaining(ROOT, india_day(), DAILY_START_LIMIT)
        else:
            daily = DAILY_START_LIMIT - self.state["days"].get(india_day(), 0)
        return min(self.maximum - self.starts, daily)

    def records(self):
        return {**self.state["sources"], "silver": self.state["silver"]}

    def active(self):
        return any(r.get("run_id") or r.get("submission_token") for r in self.records().values())

    def _post(self, source, record):
        if source == "silver":
            return self.workspace.run_silver(
                record.get("operation", "build"), idempotency_token=record["submission_token"]
            )
        return self.workspace.run_source(source, idempotency_token=record["submission_token"])

    def submit(self, source, fingerprint, now, operation="build"):
        if self.remaining() <= 0:
            return False
        summary = read_json(self.workspace.state / "bundle.json")
        key = "silver_ingestion" if source == "silver" else "bronze_" + source
        job_id = summary["resources"]["jobs"][key]["id"]
        if self.workspace.api(
            "get", f"/api/2.2/jobs/runs/list?job_id={job_id}&active_only=true&limit=1"
        ).get("runs"):
            return False
        record = self.records()[source]
        record.update(
            submitted_job_id=str(job_id),
            operation=operation,
            submission_token=uuid.uuid4().hex,
            submitted_fingerprint=fingerprint,
            last_started=now,
        )
        if self.workspace.account.get("environment"):
            from retail.environments import reserve

            self.state["days"][india_day()] = reserve(
                ROOT, india_day(), self.workspace.account["environment"]
            )
        else:
            self.state["days"][india_day()] = self.state["days"].get(india_day(), 0) + 1
        self.starts += 1
        self.save()  # Reserve before POST; retry uses the same idempotency token.
        record["run_id"] = self._post(source, record)["run_id"]
        self.save()
        print(
            json.dumps(
                {"submitted": source, "run_id": record["run_id"], "session_starts": self.starts}
            ),
            flush=True,
        )
        return True

    def poll(self, retry_submissions=True):
        for source, record in self.records().items():
            if record.get("submission_token") and not record.get("run_id") and retry_submissions:
                record["run_id"] = self._post(source, record)["run_id"]
                self.save()
            if not record.get("run_id"):
                continue
            result = self.workspace.api("get", f"/api/2.2/jobs/runs/get?run_id={record['run_id']}")
            expected_job = record.get("submitted_job_id")
            if (
                result.get("job_id") is not None
                and expected_job
                and str(result["job_id"]) != expected_job
            ):
                raise ContractError("Run ID belongs to the wrong job; refusing acknowledgement")
            status = result.get("state", {})
            if not status.get("result_state"):
                continue
            record["last_run_id"] = record.pop("run_id")
            record["last_result"] = status["result_state"]
            if status["result_state"] == "SUCCESS":
                record["committed_fingerprint"] = record["submitted_fingerprint"]
                record["committed_job_id"] = record.get("submitted_job_id")
            record.pop("submission_token", None)
            self.save()
            print(json.dumps({"finished": source, "state": status["result_state"]}), flush=True)

    def tick(self, fingerprints, reference, now, allow_bronze=True, allow_silver=True):
        self.poll()
        sources, silver = self.state["sources"], self.state["silver"]
        cohort = self.state.get("cohort")
        if not cohort:
            if not allow_bronze:
                return
            required = {s: fp for s, fp in fingerprints.items() if fp}
            changed = any(
                sources[s].get("committed_fingerprint") != fp for s, fp in required.items()
            )
            token = input_token(
                {s: {"committed_fingerprint": required.get(s)} for s in CADENCE_SECONDS}, reference
            )
            if not required or (not changed and silver.get("committed_fingerprint") == token):
                return
            needed = (
                sum(sources[s].get("committed_fingerprint") != fp for s, fp in required.items()) + 1
            )
            if self.remaining() < needed:
                self.state["blocked_reason"] = f"BUDGET_REQUIRES_{needed}_STARTS"
                self.save()
                return
            cohort = {
                "id": uuid.uuid4().hex,
                "required": required,
                "reference": reference,
                "token": token,
                "started_at": now,
            }
            self.state["cohort"] = cohort
            self.state.pop("blocked_reason", None)
            self.save()
        if silver.get("run_id") or silver.get("submission_token"):
            return
        if silver.get("committed_fingerprint") == cohort["token"]:
            self.state["last_completed_cohort"] = cohort
            self.state.pop("cohort")
            self.state.pop("blocked_reason", None)
            self.save()
            return
        missing = {
            s: fp
            for s, fp in cohort["required"].items()
            if sources[s].get("committed_fingerprint") != fp
            or sources[s].get("committed_job_id") != self.job_ids[s]
        }
        if missing:
            if allow_bronze:
                for source, fp in missing.items():
                    record = sources[source]
                    if record.get("run_id") or record.get("submission_token"):
                        continue  # Already-reserved runs need no additional budget.
                    if self.remaining() <= 1:
                        self.state["blocked_reason"] = "BUDGET_REQUIRES_BRONZE_AND_SILVER"
                        self.save()
                        break
                    if not record.get("submission_token") and due(source, fp, record, now):
                        self.submit(source, fp, now)
            return  # A failed, unsubmitted or unfinished required source ALWAYS blocks Silver.
        if allow_silver and now - silver.get("last_started", 0) >= 300:
            self.submit("silver", cohort["token"], now)

    def backlog(self, fingerprints):
        return [
            s
            for s, fp in fingerprints.items()
            if fp and fp != self.state["sources"][s].get("committed_fingerprint")
        ]


def budget_blocked(coordinator):
    return coordinator.state.get("blocked_reason", "").startswith("BUDGET_")


def preflight(workspace):
    guard = protected_trial(workspace.account)
    if any(
        not read_json(p).get("rollout_complete") for p in workspace.state.glob("columns-v*.json")
    ):
        raise ContractError(
            "Bronze column migration/validation is in progress; no generation started"
        )
    if workspace.account.get("environment") == "prod" and not workspace.account.get(
        "_prod_approved"
    ):
        raise ContractError("PROD execution requires explicit approved promotion")
    source = load_source_config(source_path(ROOT, workspace.account))
    if source["source_epoch"] != workspace.account["source_epoch"]:
        raise ContractError("Source and cloud epochs differ")
    dataset_scope(data_root(ROOT, workspace.account), source)
    summary = read_json(workspace.state / "bundle.json")
    required = {"bronze_" + s for s in CADENCE_SECONDS} | {"silver_ingestion"}
    if not required <= set(summary["resources"]["jobs"]):
        raise ContractError("Deploy the four source jobs and Silver before full automation")
    return source, guard


def run(workspace, duration=3600, max_starts=8, drain_seconds=3600, test_sources=False):
    if not 10 <= duration <= 7200 or not 5 <= max_starts <= 12 or not 300 <= drain_seconds <= 7200:
        raise ContractError(
            "Use generation 10-7200 seconds, 5-12 starts, and drain 300-7200 seconds"
        )
    source, guard = preflight(workspace)  # Before any generation or source mutation.
    root = data_root(ROOT, workspace.account)
    status_path, stop_path = root / "state/full-flow.json", root / "state/full-flow.stop"
    with writer_lock(root, "cloud-watch.lock"):
        coordinator = Coordinator(workspace, max_starts)
        if coordinator.remaining() < 5:
            raise ContractError(
                "Daily start budget cannot cover four sources and Silver; no data generated"
            )
        save_state(
            status_path,
            {
                "status": "PREPARING",
                "source_epoch": source["source_epoch"],
                "started_at": time.time(),
                "trial": guard,
            },
        )
        with writer_lock(root):
            with connect_source(source) as sql:
                services = sql._rows(
                    "SELECT status_desc FROM sys.dm_server_services WHERE servicename LIKE 'SQL Server Agent%'"
                )
                if not services or services[0]["status_desc"] != "Running":
                    raise ContractError(
                        "Local SQL Server Agent is stopped. Start SQLSERVERAGENT from an Administrator PowerShell before generation; no cloud jobs were submitted."
                    )
                recovery = recover_retention_gap(sql, source, root)
        settings = read_json(ROOT / "conf/scheduler.local.json")
        runtime = Runtime(root, source, workflow(ROOT, workspace.account), settings)
        cancelled_event = threading.Event()
        monitor = InputMonitor(workspace.account)
        bridge = Transport(
            source,
            should_stop=lambda: stop_path.exists() or cancelled_event.is_set(),
            account=workspace.account,
        )
        stop_path.unlink(missing_ok=True)
        generated = {}
        test_id = uuid.uuid4().hex if test_sources else None
        if test_sources:
            save_state(root / "state/all-sources-test-before.json", workspace.reports())

        def generate():
            try:
                generated["result"] = (
                    runtime.test_sources(test_id) if test_sources else runtime.run(duration)
                )
            except Exception as error:
                generated["error"] = str(error)

        thread = threading.Thread(target=generate, name="retail-source-runner")
        thread.start()
        started = time.time()
        deadline = started + duration + drain_seconds
        next_guard, failures, cancelled = started + 60, 0, False
        status = {
            "status": "RUNNING",
            "started_at": started,
            "source_epoch": source["source_epoch"],
            "trial": guard,
            "cdc_recovery": recovery,
            "test_id": test_id,
        }
        last_error = None
        try:
            while time.time() < deadline:
                now = time.time()
                if stop_path.exists():
                    cancelled = True
                    cancelled_event.set()
                    runtime.stop_event.set()
                if coordinator.remaining() <= 1 or budget_blocked(coordinator):
                    runtime.stop_event.set()
                try:
                    if now >= next_guard:
                        protected_trial(workspace.account)
                        next_guard = now + 60
                    coordinator.poll(retry_submissions=not cancelled)
                    if generated.get("error"):
                        raise ContractError("Generator failed: " + generated["error"])
                    if not cancelled:
                        pending = bridge.step(now)
                    else:
                        pending = bridge.pending()
                    fingerprints = {s: monitor.fingerprint(s) for s in CADENCE_SECONDS}
                    reference = monitor.fingerprint("reference")
                    generator_done = not thread.is_alive()
                    transport_done = generator_done and not any(pending.values())
                    # Short acceptance sessions seal their inputs before starting
                    # cloud jobs. Longer sessions start ingesting after warm-up.
                    ready = (
                        transport_done if test_sources or duration <= 60 else now - started >= 60
                    )
                    if not cancelled:
                        coordinator.tick(
                            fingerprints,
                            reference,
                            now,
                            allow_bronze=ready and not cancelled,
                            allow_silver=not cancelled,
                        )
                    backlog = coordinator.backlog(fingerprints)
                    silver_done = coordinator.state["silver"].get(
                        "committed_fingerprint"
                    ) == input_token(coordinator.state["sources"], reference)
                    phase = (
                        "SILVER_RUNNING"
                        if coordinator.state["silver"].get("run_id")
                        else "BRONZE_RUNNING"
                        if any(r.get("run_id") for r in coordinator.state["sources"].values())
                        else "UPLOADING"
                        if any(pending.values())
                        else "GENERATING"
                        if not generator_done
                        else "WAITING_FOR_CADENCE"
                    )
                    status.update(
                        phase=phase,
                        heartbeat=now,
                        generation_running=not generator_done,
                        transport_pending=pending,
                        bronze_pending=backlog,
                        cloud_starts=coordinator.starts,
                        remaining_starts=coordinator.remaining(),
                        jobs=coordinator.records(),
                        uploaded_deliveries=bridge.uploads,
                        published_events=bridge.published,
                        generation=generated,
                    )
                    save_state(status_path, status)
                    failures = 0
                    if generator_done and (cancelled or not coordinator.active()):
                        if cancelled:
                            status["status"] = "STOPPED"
                            break
                        if transport_done and not backlog and silver_done:
                            status["status"] = "COMPLETE"
                            break
                        if (
                            budget_blocked(coordinator)
                            or coordinator.remaining() <= 0
                            or (coordinator.remaining() == 1 and backlog and silver_done)
                        ):
                            status["status"] = "BUDGET_PAUSED_WITH_BACKLOG"
                            break
                except KeyboardInterrupt:
                    cancelled = True
                    cancelled_event.set()
                    runtime.stop_event.set()
                except Exception as error:
                    failures += 1
                    last_error = str(error)
                    print(json.dumps({"retry": failures, "error": last_error}), flush=True)
                    if generated.get("error") or failures >= 3:
                        raise
                time.sleep(5)
            else:
                status["status"] = "DRAIN_TIMEOUT_WITH_BACKLOG"
        except KeyboardInterrupt:
            cancelled_event.set()
            status.update(status="STOPPED", stop_reason="KeyboardInterrupt")
        except Exception as error:
            status.update(status="FAILED", error=str(error))
            raise
        finally:
            runtime.stop_event.set()
            try:
                thread.join(timeout=120)
            except KeyboardInterrupt:
                cancelled_event.set()
                status.update(status="STOPPED", stop_reason="KeyboardInterrupt during drain")
            monitor.close()
            status.update(
                jobs=coordinator.records(),
                cloud_starts=coordinator.starts,
                finished_at=time.time(),
                generation=generated,
                inflight={
                    s: r.get("run_id") for s, r in coordinator.records().items() if r.get("run_id")
                },
            )
            status["generation_running"] = thread.is_alive()
            if status["status"] == "RUNNING":
                status["status"] = "STOPPED" if cancelled else "DRAIN_TIMEOUT_WITH_BACKLOG"
            save_state(status_path, status)
        return status


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action", choices=["start", "test", "verify", "status", "stop"], default="status", nargs="?"
    )
    parser.add_argument("--duration", type=int, default=3600)
    parser.add_argument("--max-starts", type=int, default=8)
    parser.add_argument("--drain-seconds", type=int, default=3600)
    parser.add_argument("--environment", choices=["dev", "qa", "prod"], default=environment_name())
    args = parser.parse_args(argv)
    account = load_account(args.environment, ROOT)
    selected_data = data_root(ROOT, account)
    if args.action == "status":
        result = read_json(selected_data / "state/full-flow.json", {"status": "NOT_STARTED"})
    elif args.action == "verify":
        from retail.cloud_test import verify_test

        result = verify_test(Workspace(account))
    elif args.action == "stop":
        save_state(selected_data / "state/full-flow.stop", {"requested": time.time()})
        save_state(selected_data / "state/runtime/stop", {"requested": time.time()})
        result = {
            "stop_requested": True,
            "note": "Stops generation and new submissions; finite cloud runs may finish.",
        }
    else:
        try:
            result = run(
                Workspace(account),
                30 if args.action == "test" else args.duration,
                args.max_starts,
                args.drain_seconds,
                test_sources=args.action == "test",
            )
        except Exception as error:
            status_path = selected_data / "state/full-flow.json"
            state = read_json(status_path, {})
            state.update(status="FAILED", error=str(error), finished_at=time.time())
            save_state(status_path, state)
            raise
    print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    main()
