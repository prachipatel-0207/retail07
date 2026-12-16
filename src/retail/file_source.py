"""Per-environment JSON source state with a recoverable inventory-command journal."""

import copy
import hashlib
import json
import os
import threading
import time
from contextlib import contextmanager
from pathlib import Path

from retail.environments import DATABASES, PROJECT, data_root
from retail.local_state import writer_lock
from retail.sources import wire_value
from retail.validation import ContractError

_LOCKS = {}
_LOCKS_GUARD = threading.Lock()


def canonical(value):
    return json.dumps(wire_value(value), ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def atomic_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".pending")
    with temporary.open("w", encoding="utf-8", newline="\n") as handle:
        handle.write(canonical(value) + "\n")
        handle.flush()
        os.fsync(handle.fileno())
    temporary.replace(path)


def source_root(config):
    env = next((e for e, db in DATABASES.items() if db == config["database"]), None)
    if env is None:
        raise ContractError("File sources require an explicitly isolated project database")
    if env == "prod":
        from retail.environments import load_account, require_execution

        require_execution(load_account("prod"))
    return data_root(PROJECT, {"environment": env}) / "source"


class FileStore:
    def __init__(self, config, root=None):
        self.config = config
        self.root = Path(root) if root is not None else source_root(config)
        self.identity = {k: config[k] for k in ("database", "source_system", "source_epoch")}
        with _LOCKS_GUARD:
            self.mutex = _LOCKS.setdefault(str(self.root.resolve()), threading.RLock())

    @contextmanager
    def lock(self):
        with self.mutex:
            deadline = time.monotonic() + 30
            while True:
                manager = writer_lock(self.root, "source-files.lock")
                try:
                    manager.__enter__()
                    break
                except ContractError:
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(0.05)
            try:
                yield
            finally:
                manager.__exit__(None, None, None)

    def read(self):
        path = self.root / "state.json"
        if not path.exists():
            raise ContractError(
                "File source not initialized. Run the reviewed source migration or load a seed."
            )
        result = json.loads(path.read_text(encoding="utf-8"))
        if result.get("identity") != self.identity:
            raise ContractError("File source belongs to another database or epoch")
        return result

    def snapshot(self):
        # Atomic replacement makes readers observe the previous or next full state.
        return self.read()

    def initialize(self, state):
        with self.lock():
            if (self.root / "state.json").exists():
                current = self.read()
                if current.get("seed_digest") != state.get("seed_digest"):
                    raise ContractError("File source is already initialized with another seed")
                return
            if state.get("identity") != self.identity:
                raise ContractError("Cannot initialize a foreign source identity")
            atomic_json(self.root / "state.json", state)
            for name, records in state["masters"].items():
                path = self.root / "masters" / (name + ".ndjson")
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("".join(canonical(r) + "\n" for r in records), encoding="utf-8")

    def recover(self, inventory):
        path = self.root / "pending.json"
        if not path.exists():
            return
        pending = json.loads(path.read_text(encoding="utf-8"))
        if pending["identity"] != self.identity:
            raise ContractError("Foreign pending source transaction")
        for field in ("state", "commands"):
            expected = pending.get(field + "_hash")
            if expected != hashlib.sha256(canonical(pending[field]).encode()).hexdigest():
                raise ContractError("Pending source journal integrity check failed")
        current = self.read()
        if current["version"] not in {pending["base_version"], pending["state"]["version"]}:
            raise ContractError("Source journal version conflict; manual investigation required")
        if (
            current["version"] == pending["state"]["version"]
            and hashlib.sha256(canonical(current).encode()).hexdigest() != pending["state_hash"]
        ):
            raise ContractError("Committed file state differs from pending journal")
        if pending["commands"]:
            inventory.apply_inventory(
                pending["request_id"], pending["request_hash"], pending["commands"]
            )
        if current["version"] == pending["base_version"]:
            atomic_json(self.root / "state.json", pending["state"])
        receipt = {k: v for k, v in pending.items() if k != "state"}
        atomic_json(
            self.root
            / "journal"
            / (hashlib.sha256(pending["request_id"].encode()).hexdigest() + ".json"),
            receipt,
        )
        path.unlink()

    def transact(self, inventory, request_id, payload, action):
        if not isinstance(request_id, str) or not 1 <= len(request_id) <= 80:
            raise ContractError("Request identity must contain 1-80 characters")
        fingerprint = hashlib.sha256((canonical(payload) + "\n").encode()).hexdigest()
        with self.lock():
            self.recover(inventory)
            state = self.read()
            previous = state["requests"].get(request_id)
            if previous:
                if previous["hash"] != fingerprint:
                    raise ContractError("Request ID reused with a different payload")
                return copy.deepcopy(previous["result"])
            draft = copy.deepcopy(state)
            commands = []
            result = wire_value(action(draft, commands))
            draft["requests"][request_id] = {"hash": fingerprint, "result": result}
            draft["version"] += 1
            pending = {
                "identity": self.identity,
                "request_id": request_id,
                "request_hash": fingerprint,
                "base_version": state["version"],
                "state": draft,
                "commands": commands,
                "result": result,
            }
            pending["state_hash"] = hashlib.sha256(canonical(draft).encode()).hexdigest()
            pending["commands_hash"] = hashlib.sha256(canonical(commands).encode()).hexdigest()
            atomic_json(self.root / "pending.json", pending)
            self.recover(inventory)
            return result

    def update_receipts(self, action):
        with self.lock():
            if (self.root / "pending.json").exists():
                raise ContractError(
                    "Pending inventory command must recover before updating source receipts"
                )
            state = self.read()
            action(state)
            state["version"] += 1
            atomic_json(self.root / "state.json", state)

    def master(self, name):
        return self.snapshot()["masters"][name]

    def store_sale_lines(self, day):
        result = []
        for sale in self.snapshot()["sales"].values():
            h = sale["header"]
            if h["channel"] != "STORE" or h["business_date"] != day:
                continue
            if len(sale["lines"]) != h["line_count"] or len(sale["snapshots"]) != h["line_count"]:
                raise ContractError("Incomplete committed file-source basket")
            lines = {r["line_no"]: r for r in sale["lines"]}
            for body in sale["snapshots"]:
                line = lines.get(body["line_no"])
                expected = {
                    **(line or {}),
                    "sale_line_count": h["line_count"],
                    **{
                        k: h[k]
                        for k in (
                            "channel",
                            "selling_location_id",
                            "customer_id",
                            "currency",
                            "sale_ts",
                            "business_date",
                            "status",
                        )
                    },
                }
                if line is None or any(body.get(k) != wire_value(v) for k, v in expected.items()):
                    raise ContractError("Sale differs from its immutable source snapshot")
                result.append(body)
        return sorted(result, key=lambda r: (r["sale_id"], r["line_no"]))

    def pending_online_events(self, limit):
        result = [r for r in self.snapshot()["outbox"].values() if r["published_at"] is None]
        return sorted(result, key=lambda r: (r["occurred_at"], r["event_id"]))[:limit]

    def record_online_attempt(self, event_id):
        self.update_receipts(
            lambda s: s["outbox"][event_id].update(
                publish_attempts=s["outbox"][event_id]["publish_attempts"] + 1
            )
        )

    def mark_online_published(self, event_id):
        from datetime import datetime, timezone

        self.update_receipts(
            lambda s: s["outbox"][event_id].update(
                published_at=datetime.now(timezone.utc).isoformat()
            )
        )

    def related(self):
        state = self.snapshot()
        result = copy.deepcopy(state["masters"])
        result.update(
            physical_counts=state["counts"],
            loyalty_ledger=state["loyalty_ledger"],
            return_lines=state["returns"],
        )
        return result
