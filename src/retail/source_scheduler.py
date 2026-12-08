"""Bounded local coordinator for independently paced Bronze jobs; no idle Spark runs."""

import json
import time
from datetime import datetime, timedelta, timezone

from retail.cdc_pipeline import save_state
from retail.environments import data_root, prefix
from retail.local_state import writer_lock
from retail.silver import digest
from retail.trial_cloud import ROOT, protected_trial, read_json, transport
from retail.validation import ContractError

CADENCE_SECONDS = {"api": 300, "batch": 60, "cdc": 300, "stream": 60}
DAILY_START_LIMIT = 12


def due(source, fingerprint, record, now):
    return bool(
        fingerprint
        and not record.get("run_id")
        and fingerprint != record.get("committed_fingerprint")
        and now - record.get("last_started", 0) >= CADENCE_SECONDS[source]
    )


class InputMonitor:
    def __init__(self, account):
        from azure.eventhub import EventHubConsumerClient
        from azure.identity import AzureCliCredential
        from azure.storage.filedatalake import DataLakeServiceClient

        self.account = account
        self.credential = AzureCliCredential()
        self.storage = DataLakeServiceClient(
            f"https://{account['storage_account']}.dfs.core.windows.net", self.credential
        )
        self.events = EventHubConsumerClient(
            fully_qualified_namespace=account["eventhub_namespace"] + ".servicebus.windows.net",
            eventhub_name=account["eventhub_name"],
            consumer_group=account["consumer_group"],
            credential=self.credential,
            transport_type=transport(),
            retry_total=1,
        )

    def fingerprint(self, source):
        if source == "stream":
            partitions = [
                self.events.get_partition_properties(p) for p in self.events.get_partition_ids()
            ]
            if all(p["is_empty"] for p in partitions):
                return None
            return digest(sorted((p["id"], p["last_enqueued_sequence_number"]) for p in partitions))
        fs = self.storage.get_file_system_client("landing")
        from azure.core.exceptions import ResourceNotFoundError

        try:
            paths = sorted(
                p.name
                for p in fs.get_paths(path=f"{prefix(self.account)}/{source}/ready", recursive=True)
                if not p.is_directory and p.name.endswith("/manifest.json")
            )
        except ResourceNotFoundError as error:
            if error.error_code != "PathNotFound":
                raise
            return None  # A new environment has no ready directory until its first upload.
        return digest(paths) if paths else None

    def close(self):
        self.events.close()
        self.storage.close()
        self.credential.close()


def watch(workspace, duration=3600, max_starts=4):
    if not 10 <= duration <= 7200 or not 1 <= max_starts <= 12:
        raise ContractError("Use a 10-7200 second session and at most 12 starts")
    protected_trial(workspace.account)
    path = workspace.state / "source-scheduler.json"
    state = read_json(
        path, {"source_epoch": workspace.account["source_epoch"], "sources": {}, "days": {}}
    )
    if state["source_epoch"] != workspace.account["source_epoch"]:
        raise ContractError("Scheduler state belongs to another dataset")
    monitor = InputMonitor(workspace.account)
    started, deadline = 0, time.monotonic() + duration
    try:
        with writer_lock(data_root(ROOT, workspace.account), "cloud-watch.lock"):
            while time.monotonic() < deadline:
                now = time.time()
                day = datetime.now(timezone(timedelta(hours=5, minutes=30))).date().isoformat()
                for source in CADENCE_SECONDS:
                    record = state["sources"].setdefault(source, {})
                    if record.get("run_id"):
                        result = workspace.api(
                            "get", f"/api/2.2/jobs/runs/get?run_id={record['run_id']}"
                        )
                        status = result.get("state", {})
                        if status.get("result_state"):
                            if status["result_state"] == "SUCCESS":
                                record["committed_fingerprint"] = record["submitted_fingerprint"]
                            record["last_result"] = status["result_state"]
                            record.pop("run_id")
                            save_state(path, state)
                    if workspace.account.get("environment"):
                        from retail.environments import remaining

                        used = DAILY_START_LIMIT - remaining(ROOT, day)
                    else:
                        used = state["days"].get(day, 0)
                    if started >= max_starts or used >= DAILY_START_LIMIT:
                        continue
                    fingerprint = monitor.fingerprint(source)
                    if due(source, fingerprint, record, now):
                        summary = read_json(workspace.state / "bundle.json")
                        job_id = summary["resources"]["jobs"]["bronze_" + source]["id"]
                        if workspace.api(
                            "get",
                            f"/api/2.2/jobs/runs/list?job_id={job_id}&active_only=true&limit=1",
                        ).get("runs"):
                            continue
                        # Reserve before submission. An interruption never releases an
                        # automatic-start budget slot and cannot cause runaway retries.
                        state["days"][day] = state["days"].get(day, 0) + 1
                        started += 1
                        record["last_started"] = now
                        save_state(path, state)
                        if workspace.account.get("environment"):
                            import uuid

                            from retail.environments import reserve

                            state["days"][day] = reserve(
                                ROOT, day, workspace.account["environment"]
                            )
                            record["submission_token"] = uuid.uuid4().hex
                            save_state(path, state)
                            result = workspace.run_source(
                                source, idempotency_token=record["submission_token"]
                            )
                            record.pop("submission_token", None)
                        else:
                            result = workspace.run_source(source)  # Legacy test doubles.
                        record.update(run_id=result["run_id"], submitted_fingerprint=fingerprint)
                        save_state(path, state)
                        print(
                            json.dumps(
                                {
                                    "started": source,
                                    "run_id": result["run_id"],
                                    "session_starts": started,
                                }
                            ),
                            flush=True,
                        )
                if (
                    started >= max_starts or state["days"].get(day, 0) >= DAILY_START_LIMIT
                ) and not any(r.get("run_id") for r in state["sources"].values()):
                    break
                time.sleep(min(15, max(0, deadline - time.monotonic())))
    except KeyboardInterrupt:
        pass
    finally:
        monitor.close()
    return {
        "session_starts": started,
        "sources": state["sources"],
        "note": "Coordinator stopped; submitted finite jobs may still be finishing.",
    }
