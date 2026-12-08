"""Deploy/run the existing Azure workspace without changing subscription billing."""

import argparse
import hashlib
import json
import os
import shutil
import subprocess

from retail.cdc_pipeline import save_state
from retail.environments import data_root, load_account, prefix
from retail.environments import name as environment_name
from retail.trial_cloud import ROOT, protected_trial, read_json
from retail.validation import ContractError


class Workspace:
    def __init__(self, account):
        self.account = account
        self.data = data_root(ROOT, account)
        self.target = environment_name(account)
        self.state = self.data / "state/databricks"
        self.state.mkdir(parents=True, exist_ok=True)
        self.env = dict(os.environ)
        self.env.update(
            DATABRICKS_HOST=account["databricks_workspace_host"],
            DATABRICKS_AUTH_TYPE="azure-cli",
            DATABRICKS_AZURE_RESOURCE_ID=(
                f"/subscriptions/{account['subscription_id']}/resourceGroups/"
                f"{account['resource_group']}/providers/Microsoft.Databricks/workspaces/"
                f"{account['databricks_workspace_name']}"
            ),
        )
        self.env["PATH"] = str(ROOT / ".venv/Scripts") + os.pathsep + self.env["PATH"]
        self.env["BUNDLE_VAR_silver_settings"] = json.dumps(
            read_json(ROOT / "conf/silver.local.json")
        )
        self.executable = shutil.which("databricks", path=self.env["PATH"])
        if not self.executable:
            raise ContractError("Databricks CLI is not installed")

    def cli(self, *arguments, json_output=True):
        command = [self.executable, *arguments]
        if json_output:
            command += ["--output", "json"]
        import time

        readonly = arguments[:2] == ("api", "get")
        for attempt in range(6):
            result = subprocess.run(
                command, cwd=ROOT, env=self.env, capture_output=True, text=True, timeout=600
            )
            if not result.returncode:
                break
            transient = any(
                token in result.stderr.lower()
                for token in (
                    "no such host",
                    "dial tcp",
                    "connection reset",
                    "i/o timeout",
                    "temporary failure",
                )
            )
            if not readonly or not transient or attempt == 5:
                raise ContractError(result.stderr[-6000:] + "\n" + result.stdout[:1000])
            time.sleep(min(60, 5 * 2**attempt))
        if not json_output:
            return result.stdout[-3000:]
        return json.loads(result.stdout) if result.stdout.strip() else {}

    def api(self, method, path, body=None):
        arguments = ["api", method, path]
        if body is not None:
            encoded = json.dumps(body, sort_keys=True).encode()
            file = self.state / ("request-" + hashlib.sha256(encoded).hexdigest()[:16] + ".json")
            file.write_bytes(encoded)
            arguments += ["--json", "@" + str(file)]
        return self.cli(*arguments)

    def configure(self):
        if self.target == "prod" and not self.account.get("_prod_approved"):
            raise ContractError(
                "PROD provisioning requires an approved QA release and explicit production approval"
            )
        account = self.account
        existing = self.api("get", "/api/2.1/unity-catalog/external-locations")
        locations = {x["name"]: x for x in existing.get("external_locations", [])}
        for container in ("landing", "lakehouse", "checkpoints"):
            name = f"retail_{container}_{self.target}"
            url = f"abfss://{container}@{account['storage_account']}.dfs.core.windows.net/{prefix(account)}"
            if name in locations:
                if locations[name]["url"].rstrip("/") != url:
                    raise ContractError("Existing project location points to another path")
                continue
            self.api(
                "post",
                "/api/2.1/unity-catalog/external-locations",
                {
                    "name": name,
                    "url": url,
                    "credential_name": account["databricks_access_connector"],
                    "comment": "PS07 dev; protected Azure trial; no billing changes",
                },
            )
        catalogs = self.api("get", "/api/2.1/unity-catalog/catalogs").get("catalogs", [])
        if account["catalog"] not in {x["name"] for x in catalogs}:
            self.api(
                "post",
                "/api/2.1/unity-catalog/catalogs",
                {
                    "name": account["catalog"],
                    "storage_root": f"abfss://lakehouse@{account['storage_account']}.dfs.core.windows.net/{prefix(account)}",
                    "comment": "PS07 dev lakehouse on existing protected trial credits",
                },
            )
        schemas = self.api(
            "get", "/api/2.1/unity-catalog/schemas?catalog_name=" + account["catalog"]
        )
        if "bronze" not in {x["name"] for x in schemas.get("schemas", [])}:
            self.api(
                "post",
                "/api/2.1/unity-catalog/schemas",
                {
                    "name": "bronze",
                    "catalog_name": account["catalog"],
                },
            )
        credentials = self.api("get", "/api/2.1/unity-catalog/credentials").get("credentials", [])
        if account["databricks_service_credential"] not in {x["name"] for x in credentials}:
            connector = (
                f"/subscriptions/{account['subscription_id']}/resourceGroups/{account['resource_group']}"
                f"/providers/Microsoft.Databricks/accessConnectors/{account['databricks_access_connector']}"
            )
            self.api(
                "post",
                "/api/2.1/unity-catalog/credentials",
                {
                    "name": account["databricks_service_credential"],
                    "purpose": "SERVICE",
                    "azure_managed_identity": {"access_connector_id": connector},
                    "comment": "Managed identity; Event Hubs receiver only; no connection strings",
                },
            )
        return {
            "catalog": account["catalog"],
            "schema": "bronze",
            "storage_connections": "configured",
        }

    def variables(self):
        a = self.account
        values = {
            "landing_root": a["landing_root"],
            "reference_root": a["reference_root"],
            "checkpoint_root": a["checkpoint_root"],
            "kafka_bootstrap": a["eventhub_namespace"] + ".servicebus.windows.net:9093",
            "service_credential": a["databricks_service_credential"],
            "catalog": a["catalog"],
            "source_epoch": a["source_epoch"],
            "kafka_topic": a["eventhub_name"],
        }
        return ",".join(k + "=" + v for k, v in values.items())

    def deploy(self, release=None):
        if self.target == "prod" and not self.account.get("_prod_approved"):
            raise ContractError("PROD deployment requires explicit approved production promotion")
        from retail.environments import home
        from retail.local_state import writer_lock

        with writer_lock(home(ROOT), "deployment.lock"):
            return self._deploy(release)

    def _deploy(self, release=None):
        if self.target == "prod" and not self.account.get("_prod_approved"):
            raise ContractError(
                "PROD deployment requires an approved QA release and explicit production approval"
            )
        from retail.release import verify

        release = release or os.environ.get("RETAIL_RELEASE_DIR")
        if not release:
            raise ContractError("Build a release first and provide --release PATH")
        manifest, _ = verify(release)
        self.env["RETAIL_RELEASE_DIR"] = str(__import__("pathlib").Path(release).resolve())
        variables = self.variables()
        self.cli("bundle", "validate", "-t", self.target, "--var", variables)
        output = self.cli(
            "bundle",
            "deploy",
            "-t",
            self.target,
            "--var",
            variables,
            "--auto-approve",
            "--fail-on-active-runs",
            json_output=False,
        )
        summary = self.cli("bundle", "summary", "-t", self.target, "--var", variables)
        save_state(self.state / "bundle.json", summary)
        save_state(self.state / "release.json", manifest)
        job = summary["resources"]["jobs"]["bronze_api"]
        return {
            "deployed": True,
            "job_id": job["id"],
            "url": job["url"],
            "jobs": {
                key: {"id": value["id"], "url": value["url"]}
                for key, value in summary["resources"]["jobs"].items()
            },
            "message": output,
        }

    def journal_submission(self, source, result, idempotency_token):
        from datetime import datetime, timezone

        row = {
            "source": source,
            "run_id": result["run_id"],
            "origin": "automation" if idempotency_token else "direct_command",
            "submitted_at": datetime.now(timezone.utc).isoformat(),
        }
        with (self.state / "submissions.jsonl").open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(row) + "\n")

    def migrate_columns(self):
        """One existing-job maintenance start, with the Silver slot reserved."""
        import uuid
        from concurrent.futures import ThreadPoolExecutor

        from retail.bronze_columns import VERSION
        from retail.full_flow import india_day
        from retail.local_state import writer_lock
        from retail.source_scheduler import DAILY_START_LIMIT

        protected_trial(self.account)
        with writer_lock(data_root(ROOT, self.account), "cloud-watch.lock"):
            path = self.state / ("columns-v" + VERSION + ".json")
            record = read_json(path, {})
            jobs = read_json(self.state / "bundle.json")["resources"]["jobs"]
            if record.get("run_id"):
                return record  # Never start a second migration for the same version.

            def active(job):
                return self.api(
                    "get", f"/api/2.2/jobs/runs/list?job_id={job['id']}&active_only=true&limit=1"
                ).get("runs")

            with ThreadPoolExecutor(max_workers=5) as pool:
                if any(pool.map(active, jobs.values())):
                    raise ContractError(
                        "Wait for existing project jobs to finish before migrating columns"
                    )
            ledger_path = self.state / "source-scheduler.json"
            ledger = read_json(ledger_path, {"days": {}})
            day = india_day()
            if not record.get("token"):
                from retail.environments import remaining, reserve

                available = (
                    remaining(ROOT, day)
                    if self.account.get("environment")
                    else DAILY_START_LIMIT - ledger["days"].get(day, 0)
                )
                if available < 2:
                    raise ContractError(
                        "Column migration and Silver verification require two remaining daily starts"
                    )
                record = {"token": uuid.uuid4().hex, "version": VERSION, "budget_day": day}
                # Reserve conservatively before the POST; failed responses retain the token.
                ledger["days"][day] = (
                    reserve(ROOT, day, environment_name(self.account))
                    if self.account.get("environment")
                    else ledger["days"].get(day, 0) + 1
                )
                save_state(ledger_path, ledger)
                save_state(path, record)
            result = self.api(
                "post",
                "/api/2.2/jobs/run-now",
                {
                    "job_id": int(jobs["bronze_api"]["id"]),
                    "idempotency_token": record["token"],
                    "queue": {"enabled": False},
                    "job_parameters": {"operation": "migrate-columns"},
                },
            )
            record.update(result)
            save_state(path, record)
            save_state(self.state / "last-run.json", result)
            self.journal_submission("bronze-column-migration", result, record["token"])
            return record

    def run_source(self, source, idempotency_token=None):
        from retail.environments import require_execution

        require_execution(self.account)
        protected_trial(self.account)
        if any(
            not read_json(p).get("rollout_complete") for p in self.state.glob("columns-v*.json")
        ):
            raise ContractError("Bronze column migration/validation is in progress")
        if source not in {"api", "batch", "cdc", "stream"}:
            raise ContractError("Unknown Bronze source")
        summary = read_json(self.state / "bundle.json")
        job_id = summary["resources"]["jobs"]["bronze_" + source]["id"]
        if not idempotency_token and self.api(
            "get", f"/api/2.2/jobs/runs/list?job_id={job_id}&active_only=true&limit=1"
        ).get("runs"):
            raise ContractError(f"The {source} ingestion job is already active")
        if not idempotency_token and self.account.get("environment"):
            import uuid

            from retail.environments import reserve
            from retail.full_flow import india_day

            reserve(ROOT, india_day(), self.target)
            idempotency_token = uuid.uuid4().hex
        body = {"job_id": int(job_id)}
        if idempotency_token:
            body["idempotency_token"] = idempotency_token
            body["queue"] = {"enabled": False}
        result = self.api("post", "/api/2.2/jobs/run-now", body)
        save_state(self.state / "last-run.json", result)
        save_state(self.state / ("last-" + source + ".json"), result)
        self.journal_submission(source, result, idempotency_token)
        return {**result, "source": source}

    def run(self, stream):
        sources = (
            ["api", "batch", "cdc", "stream"]
            if stream is None
            else ["stream"]
            if stream
            else ["api", "batch", "cdc"]
        )
        return {"runs": [self.run_source(source) for source in sources]}

    def run_gold(self):
        import time

        from retail.full_flow import Coordinator
        from retail.local_state import writer_lock

        protected_trial(self.account)
        if any(
            not read_json(p).get("rollout_complete") for p in self.state.glob("columns-v*.json")
        ):
            raise ContractError("Complete the Bronze schema rollout before deploying Gold")
        with writer_lock(data_root(ROOT, self.account), "cloud-watch.lock"):
            coordinator = Coordinator(self, 1)
            if coordinator.active():
                raise ContractError(
                    "Wait for current project runs to finish before Gold deployment"
                )
            if coordinator.remaining() < 1:
                raise ContractError("No daily automatic-start slots remain")
            fingerprint = coordinator.state["silver"].get("committed_fingerprint")
            if not fingerprint:
                raise ContractError("A successful Silver ingestion is required before Gold")
            if not coordinator.submit("silver", fingerprint, time.time(), operation="gold"):
                raise ContractError("Existing Silver job is active; no Gold run started")
            result = {
                "run_id": coordinator.state["silver"]["run_id"],
                "operation": "gold",
                "maximum_starts": 1,
            }
            save_state(self.state / "last-gold-run.json", result)
            return result

    def run_silver(self, operation="build", correction_uri="", idempotency_token=None):
        from retail.environments import require_execution

        require_execution(self.account)
        protected_trial(self.account)
        if not idempotency_token:
            from retail.local_state import writer_lock

            try:
                with writer_lock(data_root(ROOT, self.account), "cloud-watch.lock"):
                    pass
            except ContractError as error:
                raise ContractError(
                    "A coordinator is active. Let full-flow submit Silver after Bronze, or stop the coordinator before a direct Silver run."
                ) from error
        summary = read_json(self.state / "bundle.json")
        job_id = summary["resources"]["jobs"]["silver_ingestion"]["id"]
        if not idempotency_token and self.api(
            "get", f"/api/2.2/jobs/runs/list?job_id={job_id}&active_only=true&limit=1"
        ).get("runs"):
            raise ContractError("A Silver run is already active; check status first")
        if not idempotency_token and self.account.get("environment"):
            import uuid

            from retail.environments import reserve
            from retail.full_flow import india_day

            reserve(ROOT, india_day(), self.target)
            idempotency_token = uuid.uuid4().hex
        result = self.api(
            "post",
            "/api/2.2/jobs/run-now",
            {
                "job_id": int(job_id),
                **(
                    {"idempotency_token": idempotency_token, "queue": {"enabled": False}}
                    if idempotency_token
                    else {}
                ),
                "job_parameters": {"operation": operation, "correction_uri": correction_uri},
            },
        )
        save_state(self.state / "last-run.json", result)
        self.journal_submission("silver", result, idempotency_token)
        return result

    def correct_silver(self, quarantine_id, payload_file, reason):
        """Upload a durable correction request; the job validates it against quarantine."""
        import uuid
        from datetime import datetime, timezone

        from azure.identity import AzureCliCredential
        from azure.storage.filedatalake import DataLakeServiceClient

        protected_trial(self.account)
        payload = read_json(payload_file)
        if not quarantine_id or not isinstance(payload, dict) or not reason.strip():
            raise ContractError(
                "Provide a quarantine ID, JSON object payload file and audit reason"
            )
        request_id = uuid.uuid4().hex
        path = f"{prefix(self.account)}/{self.account['catalog']}/silver_requests/corrections/{request_id}.json"
        request = {
            "id": request_id,
            "quarantine_id": quarantine_id,
            "payload": payload,
            "reason": reason.strip(),
            "source_epoch": self.account["source_epoch"],
            "created_at": datetime.now(timezone.utc).isoformat(),
        }
        encoded = json.dumps(request).encode()
        if len(encoded) > 900000:
            raise ContractError("Correction request exceeds bounded request size")
        with AzureCliCredential() as credential:
            with DataLakeServiceClient(
                f"https://{self.account['storage_account']}.dfs.core.windows.net", credential
            ) as service:
                service.get_file_client("checkpoints", path).upload_data(encoded, overwrite=False)
        uri = f"abfss://checkpoints@{self.account['storage_account']}.dfs.core.windows.net/{path}"
        result = self.run_silver("correct", uri)
        return {**result, "request_id": request_id, "correction_uri": uri}

    def migrate_references(self):
        from retail.environments import require_execution

        require_execution(self.account)
        protected_trial(self.account)
        submission_path = self.state / "reference-migration-submit.json"
        record = read_json(submission_path, {})
        if record.get("run_id"):
            return record
        summary = read_json(self.state / "bundle.json")
        job_id = summary["resources"]["jobs"]["bronze_api"]["id"]
        if self.api("get", f"/api/2.2/jobs/runs/list?job_id={job_id}&active_only=true&limit=1").get(
            "runs"
        ):
            raise ContractError("Wait for the existing Bronze run before migrating")
        settings = self.api("get", f"/api/2.2/jobs/get?job_id={job_id}")["settings"]
        task = dict(settings["tasks"][0])
        task.pop("depends_on", None)
        task["task_key"] = "reference_files_and_silver_inputs"
        task["python_wheel_task"] = dict(task["python_wheel_task"])
        task["python_wheel_task"]["parameters"] = [
            "--mode",
            "migrate-references",
            "--catalog",
            self.account["catalog"],
            "--landing-root",
            self.account["landing_root"],
            "--reference-root",
            self.account["landing_root"].rstrip("/") + "/reference",
            "--checkpoint-root",
            self.account["checkpoint_root"],
            "--source-epoch",
            self.account["source_epoch"],
        ]
        if not record.get("token"):
            import uuid

            from retail.environments import reserve
            from retail.full_flow import india_day

            reserve(ROOT, india_day(), environment_name(self.account))
            record["token"] = uuid.uuid4().hex
            save_state(submission_path, record)
        result = self.api(
            "post",
            "/api/2.2/jobs/runs/submit",
            {
                "idempotency_token": record["token"],
                "run_name": "retail-reference-files-migration-" + environment_name(self.account),
                "tasks": [task],
                "environments": settings["environments"],
                "timeout_seconds": 1800,
                "performance_target": "STANDARD",
            },
        )
        record.update(result)
        save_state(submission_path, record)
        save_state(self.state / "last-run.json", result)
        return result

    def latest_run(self):
        summary = read_json(self.state / "bundle.json")
        job_id = summary["resources"]["jobs"]["bronze_api"]["id"]
        runs = self.api("get", f"/api/2.2/jobs/runs/list?job_id={job_id}&limit=1").get("runs", [])
        if not runs:
            raise ContractError(
                "Submitted run is not visible yet; inspect status before resubmitting"
            )
        return runs[0]

    def jobs(self):
        result = {}
        summary = read_json(self.state / "bundle.json")
        for name, job in summary["resources"]["jobs"].items():
            runs = self.api("get", f"/api/2.2/jobs/runs/list?job_id={job['id']}&limit=1").get(
                "runs", []
            )
            result[name] = {
                "id": job["id"],
                "url": job["url"],
                "latest_run": runs[0]["run_id"] if runs else None,
                "state": runs[0].get("state") if runs else "NOT_RUN",
            }
        return result

    def status(self):
        run = read_json(self.state / "last-run.json", {})
        if "run_id" not in run:
            run = self.latest_run()
            save_state(self.state / "last-run.json", run)
        result = self.api("get", f"/api/2.2/jobs/runs/get?run_id={run['run_id']}")
        save_state(self.state / f"run-{run['run_id']}.json", result)
        return {
            "run_id": run["run_id"],
            "state": result.get("state"),
            "url": result.get("run_page_url"),
            "tasks": [
                {
                    "key": x["task_key"],
                    "run_id": x.get("run_id"),
                    "state": x.get("state"),
                    "cluster": x.get("cluster_instance", {}).get("cluster_id"),
                }
                for x in result.get("tasks", [])
            ],
        }

    def logs(self):
        run = read_json(self.state / "last-run.json", {})
        result = self.api("get", f"/api/2.2/jobs/runs/get?run_id={run['run_id']}")
        outputs = []
        for task in result.get("tasks", []):
            if task.get("state", {}).get("life_cycle_state") not in {
                "TERMINATED",
                "INTERNAL_ERROR",
            }:
                continue
            output = self.api("get", f"/api/2.2/jobs/runs/get-output?run_id={task['run_id']}")
            save_state(self.state / f"output-{task['run_id']}.json", output)
            outputs.append(
                {
                    "task": task["task_key"],
                    "error": output.get("error"),
                    "error_trace": output.get("error_trace", "")[-6000:],
                    "logs": output.get("logs", "")[-2000:],
                }
            )
        return outputs

    def reports(self):
        from azure.identity import AzureCliCredential
        from azure.storage.filedatalake import DataLakeServiceClient

        reports = {}
        with AzureCliCredential() as credential:
            with DataLakeServiceClient(
                f"https://{self.account['storage_account']}.dfs.core.windows.net", credential
            ) as service:
                for phase in (
                    "gold",
                    "bronze-columns",
                    "files-cdc",
                    "stream-batch",
                    "silver",
                    "reference-migration",
                    "reference-migration-preflight",
                    "migrate-references-batch",
                ):
                    file = service.get_file_client(
                        "checkpoints",
                        f"{prefix(self.account)}/{self.account['catalog']}/reports/{phase}.json",
                    )
                    if file.exists():
                        body = json.loads(file.download_file().readall())
                        save_state(self.state / f"report-{phase}.json", body)
                        reports[phase] = body
        return reports


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action",
        choices=[
            "configure",
            "deploy",
            "files",
            "api",
            "batch",
            "cdc",
            "watch",
            "stream",
            "replay",
            "migrate-references",
            "migrate-columns",
            "silver",
            "gold",
            "reprocess",
            "correct",
            "status",
            "jobs",
            "logs",
            "reports",
        ],
    )
    parser.add_argument("--release")
    parser.add_argument("--quarantine-id", default="")
    parser.add_argument("--payload-file", default="")
    parser.add_argument("--reason", default="")
    parser.add_argument("--duration", type=int, default=3600)
    parser.add_argument("--max-starts", type=int, default=4)
    parser.add_argument("--environment", choices=["dev", "qa", "prod"], default=environment_name())
    args = parser.parse_args(argv)
    account = load_account(args.environment, ROOT)
    protected_trial(account)
    workspace = Workspace(account)
    if args.action == "configure":
        result = workspace.configure()
    elif args.action == "deploy":
        result = workspace.deploy(args.release)
    elif args.action in {"api", "batch", "cdc"}:
        result = workspace.run_source(args.action)
    elif args.action == "watch":
        from retail.source_scheduler import watch

        result = watch(workspace, args.duration, args.max_starts)
    elif args.action in {"files", "stream", "replay"}:
        result = workspace.run(None if args.action == "replay" else args.action == "stream")
    elif args.action == "gold":
        result = workspace.run_gold()
    elif args.action in {"silver", "reprocess"}:
        result = workspace.run_silver("build" if args.action == "silver" else "reprocess")
    elif args.action == "correct":
        result = workspace.correct_silver(args.quarantine_id, args.payload_file, args.reason)
    elif args.action == "jobs":
        result = workspace.jobs()
    elif args.action == "logs":
        result = workspace.logs()
    elif args.action == "reports":
        reports = workspace.reports()
        migration = reports.get("reference-migration", {})
        audits = [
            reports[name]
            for name in ("files-cdc", "stream-batch", "migrate-references-batch")
            if name in reports
        ]
        result = {
            "current_silver": reports.get("silver", {}),
            "current_gold": reports.get("gold", {}),
            "current_bronze": max(audits, key=lambda r: r.get("verified_at", ""), default={}),
            "reference_files": len(migration.get("reference_files", {})),
            "silver_dimension_preview": migration.get("silver_dimension_preview", {}),
            "reference_tables_remaining": migration.get("master_tables_remaining", []),
            "historical_reports_saved_locally": sorted(reports),
        }
    elif args.action == "migrate-columns":
        result = workspace.migrate_columns()
    elif args.action == "migrate-references":
        result = workspace.migrate_references()
    else:
        result = workspace.status()
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
