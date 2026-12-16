"""PROD approval must bind an immutable wheel to actual QA acceptance."""

import copy
import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from retail.environments import load_account, require_execution
from retail.production import (
    REQUIRED_GOLD_CHECKS,
    REQUIRED_SOURCE_CHECKS,
    approve,
    qa_acceptance,
    require_approval,
)
from retail.validation import ContractError


class ProductionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.env = patch.dict(
            "os.environ", {"RETAIL_DATA_HOME": str(self.root / "data"), "GITHUB_ACTIONS": "false"}
        )
        self.env.start()
        self.addCleanup(self.env.stop)
        self.release = self.root / "release"
        self.release.mkdir()
        self.wheel = self.release / "test.whl"
        self.wheel.write_bytes(b"immutable-tested-wheel")
        self.manifest = {
            "wheel": self.wheel.name,
            "sha256": hashlib.sha256(self.wheel.read_bytes()).hexdigest(),
            "commit": "a" * 40,
        }
        (self.release / "release.json").write_text(json.dumps(self.manifest))
        self.receipt = {
            "status": "PASS",
            "environment": "qa",
            "release": self.manifest,
            "four_sources": {
                "status": "PASS",
                "test_id": "b" * 32,
                "checks": {key: True for key in REQUIRED_SOURCE_CHECKS},
            },
            "gold_checks": {key: "PASS" for key in REQUIRED_GOLD_CHECKS},
        }
        self.write_receipt(self.receipt)

    def write_receipt(self, value):
        (self.release / "qa-validation.json").write_text(json.dumps(value))

    def test_no_marker_or_private_boolean_cannot_enable_prod(self):
        account = load_account("prod")
        account["_prod_approved"] = True
        with self.assertRaises(ContractError):
            require_execution(account)

    def test_failed_incomplete_or_different_qa_release_cannot_be_approved(self):
        for change in ("status", "release", "source", "gold"):
            receipt = copy.deepcopy(self.receipt)
            if change == "status":
                receipt["status"] = "FAIL"
            elif change == "release":
                receipt["release"]["sha256"] = "0" * 64
            elif change == "source":
                receipt["four_sources"]["checks"][next(iter(REQUIRED_SOURCE_CHECKS))] = False
            else:
                receipt["gold_checks"][next(iter(REQUIRED_GOLD_CHECKS))] = False
            self.write_receipt(receipt)
            with self.assertRaises(ContractError):
                approve(self.release, "test approval")

    def test_approved_exact_release_allows_prod_but_tampering_blocks_it(self):
        approve(self.release, "user approved release")
        require_approval(load_account("prod"), self.release)
        self.wheel.write_bytes(b"tampered")
        with self.assertRaises(ContractError):
            require_execution(load_account("prod"))

    def test_frozen_receipt_survives_qa_rerun_but_foreign_marker_is_rejected(self):
        approve(self.release, "user approved release")
        receipt = copy.deepcopy(self.receipt)
        receipt["four_sources"]["test_id"] = "c" * 32
        self.write_receipt(receipt)
        require_execution(load_account("prod"))
        self.write_receipt(self.receipt)
        path = self.root / "data/environments/prod/state/prod-approval.json"
        approval = json.loads(path.read_text())
        approval["source_epoch"] = "retail-qa-v1"
        path.write_text(json.dumps(approval))
        with self.assertRaises(ContractError):
            require_execution(load_account("prod"))

    def test_github_promotion_requires_the_prod_main_context(self):
        with patch.dict("os.environ", {"GITHUB_ACTIONS": "true", "RETAIL_PROMOTION_ENV": "qa"}):
            with self.assertRaises(ContractError):
                approve(self.release, "not approved in prod")

    def test_missing_receipt_cannot_authorize_production(self):
        (self.release / "qa-validation.json").unlink()
        with self.assertRaises(ContractError):
            qa_acceptance(self.release)

    def test_altered_frozen_acceptance_proof_disables_prod(self):
        approve(self.release, "user approved release")
        snapshot = next((self.root / "data/environments/prod/state/qa-acceptance").glob("*.json"))
        snapshot.write_text("{}")
        with self.assertRaises(ContractError):
            require_execution(load_account("prod"))
