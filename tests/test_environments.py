"""Environment boundary and immutable release regression checks."""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from retail.environments import PROJECT, data_root, load_account, remaining, reserve, validate
from retail.release import verify
from retail.validation import ContractError


class EnvironmentTests(unittest.TestCase):
    def test_distinct_data_sources_and_cloud_paths(self):
        accounts = [load_account(e) for e in ("dev", "qa", "prod")]
        for key in (
            "catalog",
            "landing_root",
            "checkpoint_root",
            "source_epoch",
            "eventhub_name",
            "reference_root",
        ):
            self.assertEqual(len({a[key] for a in accounts}), 3, key)
        self.assertEqual(data_root(PROJECT, accounts[0]), PROJECT / "data")
        self.assertEqual(len({data_root(PROJECT, a) for a in accounts}), 3)

    def test_cross_environment_paths_and_topics_are_rejected(self):
        for field in (
            "catalog",
            "landing_root",
            "checkpoint_root",
            "reference_root",
            "source_epoch",
            "eventhub_name",
            "consumer_group",
        ):
            qa = load_account("qa")
            qa[field] = load_account("dev")[field]
            with self.assertRaises(ContractError, msg=field):
                validate(qa)

    def test_shared_daily_budget_prevents_three_separate_allowances(self):
        with tempfile.TemporaryDirectory() as d, patch.dict("os.environ", {"RETAIL_DATA_HOME": d}):
            for i in range(12):
                reserve(PROJECT, "2026-12-08", ("dev", "qa", "prod")[i % 3])
            self.assertEqual(remaining(PROJECT, "2026-12-08"), 0)
            with self.assertRaises(ContractError):
                reserve(PROJECT, "2026-12-08", "qa")
            self.assertEqual(remaining(PROJECT, "2026-12-09"), 12)

    def test_release_tampering_is_rejected(self):
        import hashlib

        with tempfile.TemporaryDirectory() as d:
            folder = Path(d)
            wheel = folder / "test.whl"
            wheel.write_bytes(b"original")
            (folder / "release.json").write_text(
                json.dumps(
                    {"wheel": wheel.name, "sha256": hashlib.sha256(wheel.read_bytes()).hexdigest()}
                )
            )
            verify(folder)
            wheel.write_bytes(b"changed")
            with self.assertRaises(ContractError):
                verify(folder)

    def test_prod_provisioning_fails_before_api_call(self):
        from types import SimpleNamespace

        from retail.databricks_deploy import Workspace

        with tempfile.TemporaryDirectory() as d, patch.dict("os.environ", {"RETAIL_DATA_HOME": d}):
            workspace = SimpleNamespace(target="prod", account=load_account("prod"))
            with self.assertRaises(ContractError):
                Workspace.configure(workspace)
            with self.assertRaises(ContractError):
                Workspace.deploy(workspace)
