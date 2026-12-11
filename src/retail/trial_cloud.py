"""Bounded four-source cloud bridge. No billing, provisioning or paid-upgrade calls."""

import argparse
import base64
import hashlib
import json
import re
import shutil
import subprocess
import threading
import uuid
from contextlib import contextmanager
from pathlib import Path

from retail.adls import upload_delivery
from retail.bronze import REFERENCE_FILES, broker_record, delivery_records, write_local_delta
from retail.cdc_pipeline import save_state
from retail.delivery import json_line, publish_atomic, verify
from retail.environments import cloud_root, data_root, load_account, prefix, source_path
from retail.environments import name as environment_name
from retail.local_state import writer_lock
from retail.local_workflow import dataset_scope
from retail.reference_files import split_reference_delivery, transaction_delivery
from retail.source_delivery import publish_online
from retail.sources import load_source_config
from retail.validation import ContractError

ROOT = Path(__file__).resolve().parents[2]
SOURCES = ("api", "batch", "cdc", "stream")


def read_json(path, default=None):
    return json.loads(Path(path).read_text(encoding="utf-8")) if Path(path).exists() else default


def az_json(*arguments):
    # Resolve az.cmd explicitly on Windows; never interpolate a shell command.
    executable = shutil.which("az")
    if not executable:
        raise ContractError("Install Azure CLI and run az login first")
    result = subprocess.run(
        [executable, *arguments, "--output", "json", "--only-show-errors"],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    if result.returncode:
        raise ContractError("Azure CLI check failed: " + result.stderr.strip())
    return json.loads(result.stdout)


def assert_protected_trial(account, subscription):
    policies = subscription.get("subscriptionPolicies", {})
    if (
        subscription.get("subscriptionId", "").lower() != account["subscription_id"].lower()
        or subscription.get("state") != "Enabled"
        or policies.get("quotaId") != "FreeTrial_2014-09-01"
        or policies.get("spendingLimit") != "On"
        or account.get("billing_policy") != "protected-free-trial-only"
    ):
        raise ContractError("STOP: requires this enabled Free Trial with spending limit On")


def protected_trial(account):
    subscription = az_json(
        "rest",
        "--method",
        "get",
        "--url",
        f"https://management.azure.com/subscriptions/{account['subscription_id']}?api-version=2022-12-01",
    )
    assert_protected_trial(account, subscription)
    return {"state": subscription["state"], "spending_limit": "On", "offer": "FreeTrial"}


def validate_delivery_epoch(folder, epoch):
    manifest = verify(folder, parse_json=False)
    metadata = manifest.get("metadata", {})
    declared = metadata.get("source_epoch", metadata.get("config", {}).get("source_epoch"))
    if declared is not None and declared != epoch:
        raise ContractError("Delivery belongs to another source epoch")
    for item in manifest["files"]:
        for line in (Path(folder) / item["path"]).read_text(encoding="utf-8").splitlines():
            try:
                body = json.loads(line)
            except ValueError:
                continue  # Malformed business bytes belong in raw Bronze, not dropped here.
            if isinstance(body, dict) and body.get("source_epoch", epoch) != epoch:
                raise ContractError("Record belongs to another source epoch")
    return manifest


def upload_plan(data):
    """Only the active seed and canonical automatic deliveries; never preview/test/archive."""
    data = Path(data)
    initial = [("cdc", data / "landing/cdc/bootstrap"), ("batch", data / "reference/source-seed")]
    initial += [
        ("cdc", p.parent) for p in sorted((data / "landing/cdc/recovery").glob("*/manifest.json"))
    ]
    for feed in ("product_api", "loyalty_api"):
        initial += [
            ("api", p.parent)
            for p in sorted((data / "landing/api/scheduled/local" / feed).glob("*/manifest.json"))
        ]
    batches = sorted((data / "landing/batch/scheduled").glob("*/r*/sales/manifest.json"))
    if batches:
        initial.append(("batch", batches[0].parent))
    initial += [
        ("cdc", p.parent)
        for p in sorted(
            (data / "landing/cdc/changes").glob("*/*/manifest.json"),
            key=lambda p: (p.parent.name, p.parent.parent.name),
        )
    ]
    initial += [
        ("batch", p.parent)
        for p in sorted((data / "landing/batch/scheduled").glob("*/r*/*/manifest.json"))
    ]
    seen = set()
    for source, folder in initial:
        if not (folder / "manifest.json").is_file() or folder in seen:
            continue
        seen.add(folder)
        yield source, folder


def sync_files(data, cloud, account, filesystem, limit, should_stop=None):
    ledger_file = cloud / "state/uploads.json"
    ledger = read_json(ledger_file, {})
    results = []
    for source, folder in upload_plan(data):
        if should_stop and should_stop():
            break
        digest = hashlib.sha256((folder / "manifest.json").read_bytes()).hexdigest()
        key = f"{source}/{digest}"
        if key in ledger:
            continue
        validate_delivery_epoch(folder, account["source_epoch"])
        print(f"Uploading {source}: {folder}", flush=True)
        reference = split_reference_delivery(folder, data / "reference", account["source_epoch"])
        if reference:
            upload_delivery(reference, filesystem, prefix(account), "reference")
        manifest = verify(folder, parse_json=False)
        only_reference = all(Path(x["path"]).stem in REFERENCE_FILES for x in manifest["files"])
        transactional = (
            transaction_delivery(folder, data / "state/cloud-batch", account["source_epoch"])
            if source == "batch"
            else folder
        )
        result = (
            {"path": prefix(account) + "/reference/ready/" + reference.name, "reference_only": True}
            if reference and only_reference
            else upload_delivery(transactional, filesystem, prefix(account), source)
        )
        ledger[key] = result["path"]
        save_state(ledger_file, ledger)
        results.append({"source": source, **result})
        if len(results) >= limit:
            break
    return {"deliveries": results, "local_upload_receipts": len(ledger)}


def download_delivery(filesystem, remote, destination):
    """Download verified immutable data; never trust remote manifest paths."""
    destination = Path(destination)
    digest = remote.rsplit("/", 1)[-1]
    if not re.fullmatch(r"[a-f0-9]{64}", digest):
        raise ContractError("Invalid remote delivery identity")
    directory = filesystem.get_directory_client(remote)
    manifest_bytes = directory.get_file_client("manifest.json").download_file().readall()
    if hashlib.sha256(manifest_bytes).hexdigest() != digest:
        raise ContractError("Remote manifest digest does not match ready directory")
    manifest = json.loads(manifest_bytes)
    names = [item["path"] for item in manifest["files"]]
    if len(names) != len(set(names)) or any(
        not re.fullmatch(r"[a-z][a-z0-9_]*\.ndjson", name) for name in names
    ):
        raise ContractError("Unsafe or duplicate remote manifest filename")
    if destination.exists():
        if (destination / "manifest.json").read_bytes() != manifest_bytes:
            raise ContractError("Local delivery conflicts with cloud manifest")
        verify(destination, parse_json=False)
        return destination
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.parent / (".pending-" + uuid.uuid4().hex)
    temporary.mkdir()
    (temporary / "manifest.json").write_bytes(manifest_bytes)
    for name in names:
        (temporary / name).write_bytes(
            directory.get_file_client(name).download_file(max_concurrency=4).readall()
        )
    verify(temporary, parse_json=False)
    temporary.rename(destination)
    return destination


def stream_groups(folder, epoch, topic):
    manifest = validate_delivery_epoch(folder, epoch)
    if [item["path"] for item in manifest["files"]] != ["eventhub_events.ndjson"]:
        raise ContractError("Unexpected Event Hubs delivery entities")
    records = []
    for line in (Path(folder) / "eventhub_events.ndjson").read_text().splitlines():
        item = json.loads(line)
        if item["topic"] != topic:
            raise ContractError("Event Hubs namespace/topic differs from cloud configuration")
        row = broker_record(
            base64.b64decode(item["body_base64"], validate=True),
            topic,
            int(item["partition_id"]),
            int(item["sequence_number"]),
            epoch,
            query_name="eventhubs-amqp-sequence-v1",
        )
        # _offset is an AMQP sequence number here, NOT a Kafka byte offset.
        # The original Event Hubs offset and enqueue timestamp remain in ADLS envelopes.
        records.append(row)
    return {"online_sale_events": records}


def ingest_files(cloud, account, filesystem, limit):
    ledger_file = cloud / "state/ingested.json"
    ledger = read_json(ledger_file, {})
    results = []
    for source in (*SOURCES, "reference"):
        remote_prefix = f"{prefix(account)}/{source}/ready"
        if not filesystem.get_directory_client(remote_prefix).exists():
            continue
        for item in filesystem.get_paths(path=remote_prefix, recursive=True):
            if item.is_directory or not re.fullmatch(
                re.escape(remote_prefix) + r"/[a-f0-9]{64}/manifest\.json", item.name
            ):
                continue
            remote = item.name.rsplit("/", 1)[0]
            if remote in ledger:
                continue
            print(f"Ingesting {source}: {remote}", flush=True)
            destination = (
                cloud / "reference/ready" / remote.rsplit("/", 1)[-1]
                if source == "reference"
                else cloud / "landing" / source / "ready" / remote.rsplit("/", 1)[-1]
            )
            folder = download_delivery(filesystem, remote, destination)
            validate_delivery_epoch(folder, account["source_epoch"])
            groups = (
                {}
                if source == "reference"
                else (
                    stream_groups(folder, account["source_epoch"], topic_name(account))
                    if source == "stream"
                    else delivery_records(folder, source, account["source_epoch"])
                )
            )
            inserted = write_local_delta(cloud / "bronze", groups)
            ledger[remote] = inserted
            save_state(ledger_file, ledger)  # Only acknowledge after every Delta table commits.
            results.append({"source": source, "path": remote, "inserted": inserted})
            if len(results) >= limit:
                return {"deliveries": results, "total_ingested_deliveries": len(ledger)}
    return {"deliveries": results, "total_ingested_deliveries": len(ledger)}


def topic_name(account):
    return f"{account['eventhub_namespace']}/{account['eventhub_name']}"


def capture_events(events, partition, cloud, account, filesystem):
    if not events:
        return 0
    checkpoint_file = cloud / "state/eventhub.json"
    state = read_json(checkpoint_file, {"topic": topic_name(account), "partitions": {}})
    if state["topic"] != topic_name(account):
        raise ContractError("Event Hubs checkpoint belongs to another namespace/hub")
    previous = state["partitions"].get(partition)
    fresh = [
        event
        for event in events
        if previous is None or event.sequence_number > previous["sequence"]
    ]
    if not fresh:
        return 0
    expected = previous["sequence"] + 1 if previous else 0
    if [event.sequence_number for event in fresh] != list(range(expected, expected + len(fresh))):
        raise ContractError("Event Hubs retention/order gap: recover missing data before advancing")
    envelopes = [
        {
            "source_epoch": account["source_epoch"],
            "topic": topic_name(account),
            "partition_id": partition,
            "sequence_number": event.sequence_number,
            "offset": str(event.offset),
            "enqueued_time": event.enqueued_time.isoformat(),
            "body_base64": base64.b64encode(b"".join(event.body)).decode("ascii"),
        }
        for event in fresh
    ]
    identity = hashlib.sha256(json_line(envelopes).encode()).hexdigest()
    folder = cloud / "stream-spool" / identity
    if not folder.exists():
        publish_atomic(
            folder,
            {"eventhub_events": envelopes},
            {
                "kind": "LIVE_EVENTHUB_AMQP",
                "source_epoch": account["source_epoch"],
                "topic": topic_name(account),
            },
        )
    upload_delivery(folder, filesystem, prefix(account), "stream")
    state["partitions"][partition] = {
        "sequence": fresh[-1].sequence_number,
        "offset": str(fresh[-1].offset),
    }
    save_state(checkpoint_file, state)  # Never advance before ADLS ready publication succeeds.
    return len(fresh)


class EntraSender:
    def __init__(self, account, credential):
        from azure.eventhub import EventHubProducerClient

        self.client = EventHubProducerClient(
            fully_qualified_namespace=account["eventhub_namespace"] + ".servicebus.windows.net",
            eventhub_name=account["eventhub_name"],
            credential=credential,
            transport_type=transport(),
            retry_total=2,
        )

    def send(self, body, partition_key):
        from azure.eventhub import EventData

        batch = self.client.create_batch(partition_key=partition_key)
        event = EventData(json_line(body))
        event.properties = {"event_id": body["event_id"], "schema_version": body["schema_version"]}
        batch.add(event)
        self.client.send_batch(batch, timeout=30)

    def close(self):
        self.client.close()


def transport():
    from azure.eventhub import TransportType

    return TransportType.AmqpOverWebsocket  # TLS/443 works without opening AMQP/5671.


def receive_stream(cloud, account, filesystem, credential, seconds):
    from azure.eventhub import EventHubConsumerClient

    client = EventHubConsumerClient(
        fully_qualified_namespace=account["eventhub_namespace"] + ".servicebus.windows.net",
        eventhub_name=account["eventhub_name"],
        consumer_group=account["consumer_group"],
        credential=credential,
        transport_type=transport(),
        retry_total=2,
    )
    state = read_json(
        cloud / "state/eventhub.json", {"topic": topic_name(account), "partitions": {}}
    )
    if state["topic"] != topic_name(account):
        raise ContractError("Event Hubs checkpoint belongs to another topic")
    positions = {
        p: state["partitions"].get(p, {}).get("offset", "-1") for p in client.get_partition_ids()
    }
    errors, result = [], {"events_landed": 0}
    finished = threading.Event()
    callback_lock = threading.Lock()

    def on_batch(context, events):
        with callback_lock:
            result["events_landed"] += capture_events(
                events, context.partition_id, cloud, account, filesystem
            )

    def on_error(context, error):
        errors.append(str(error))
        finished.set()

    def run():
        try:
            client.receive_batch(
                on_event_batch=on_batch,
                on_error=on_error,
                max_batch_size=50,
                max_wait_time=2,
                starting_position=positions,
                starting_position_inclusive=False,
            )
        except Exception as error:
            errors.append(str(error))
        finally:
            finished.set()

    thread = threading.Thread(target=run)
    thread.start()
    try:
        finished.wait(seconds)
    finally:
        client.close()
        thread.join(timeout=60)
    if thread.is_alive():
        raise ContractError("Event Hubs consumer did not close cleanly")
    if errors:
        raise ContractError("Event Hubs capture failed: " + "; ".join(errors))
    return result


@contextmanager
def storage(account):
    from azure.identity import AzureCliCredential
    from azure.storage.filedatalake import DataLakeServiceClient

    with AzureCliCredential() as credential:
        with DataLakeServiceClient(
            f"https://{account['storage_account']}.dfs.core.windows.net",
            credential,
            max_single_get_size=1024 * 1024,
            max_chunk_get_size=1024 * 1024,
        ) as service:
            yield credential, service.get_file_system_client("landing")


def main(argv=None, stop_requested=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action", choices=["status", "sync", "publish", "capture", "ingest", "tables", "query"]
    )
    parser.add_argument("--limit", type=int, default=8)
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--sql")
    parser.add_argument("--environment", choices=["dev", "qa", "prod"], default=environment_name())
    args = parser.parse_args(argv)
    if not 1 <= args.limit <= 100 or not 5 <= args.seconds <= 300:
        raise ContractError("Use limit 1-100 and capture duration 5-300 seconds")
    account = load_account(args.environment, ROOT)
    source = load_source_config(source_path(ROOT, account))
    if account["source_epoch"] != source["source_epoch"]:
        raise ContractError("Azure and source epochs differ")
    cloud = cloud_root(ROOT, account)
    if args.action in {"tables", "query"}:
        from retail.local_query import query, tables

        if args.action == "tables":
            return tables(cloud)
        if not args.sql:
            raise ContractError("Supply --sql for query")
        return query(cloud, args.sql)
    if args.action != "status":
        from retail.environments import require_execution

        require_execution(account)
    guard = protected_trial(account)  # Every network command fails closed on changed billing.
    if args.action == "status":
        result = {**guard, "storage": account["storage_account"], "stream": topic_name(account)}
    else:
        dataset_scope(data_root(ROOT, account), source)
        with writer_lock(cloud):
            dataset_scope(cloud, source, create=True)
            binding_file = cloud / "state/cloud-binding.json"
            binding = {
                k: account[k]
                for k in [
                    "subscription_id",
                    "storage_account",
                    "eventhub_namespace",
                    "eventhub_name",
                    "consumer_group",
                    "source_epoch",
                ]
            }
            if read_json(binding_file, binding) != binding:
                raise ContractError("Cloud output folder belongs to another deployment")
            save_state(binding_file, binding)
            with storage(account) as (credential, filesystem):
                if args.action == "sync":
                    result = sync_files(
                        data_root(ROOT, account),
                        cloud,
                        account,
                        filesystem,
                        args.limit,
                        should_stop=stop_requested,
                    )
                elif args.action == "ingest":
                    result = ingest_files(cloud, account, filesystem, args.limit)
                elif args.action == "capture":
                    result = receive_stream(cloud, account, filesystem, credential, args.seconds)
                else:
                    sender = EntraSender(account, credential)
                    try:
                        from retail.file_source import FileStore

                        result = publish_online(
                            FileStore(source),
                            source,
                            args.limit,
                            sender,
                            should_stop=stop_requested,
                        )
                    finally:
                        sender.close()
    print(json.dumps(result, indent=2))
    return result


if __name__ == "__main__":
    main()
