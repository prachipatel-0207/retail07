"""Explicit, QA-release-bound approval for the isolated trial PROD environment."""

import argparse
import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path

from retail.cdc_pipeline import save_state
from retail.environments import PROJECT, data_root, load_account
from retail.release import verify
from retail.validation import ContractError

REQUIRED_SOURCE_CHECKS = frozenset(
    "online_bronze online_silver online_cdc offline_bronze offline_silver offline_cdc "
    "inventory_matches_sql api_new_capture all_jobs_succeeded transport_empty".split()
)
REQUIRED_GOLD_CHECKS = frozenset(
    "growth_requires_comparable_baseline inventory_daily_key_unique "
    "inventory_mart_no_row_loss_or_fanout positive_basket_denominators "
    "returns_mart_no_row_loss_or_fanout sales_line_key_unique "
    "sales_mart_no_row_loss_or_fanout sales_revenue_reconciles_by_currency "
    "sell_through_bounds shrinkage_bounds unmeasured_shrinkage_is_unavailable "
    "unreconciled_sell_through_is_unavailable".split()
)


def qa_acceptance(release):
    manifest, _ = verify(release)
    path = Path(release).resolve() / "qa-validation.json"
    if not path.exists():
        raise ContractError("PROD requires the exact release's successful QA acceptance receipt")
    receipt = json.loads(path.read_text(encoding="utf-8"))
    validate_receipt(manifest, receipt)
    return manifest, receipt, hashlib.sha256(path.read_bytes()).hexdigest()


def validate_receipt(manifest, receipt):
    source = receipt.get("four_sources", {})
    checks = source.get("checks", {})
    gold = receipt.get("gold_checks", {})
    if (
        receipt.get("status") != "PASS"
        or receipt.get("environment") != "qa"
        or receipt.get("release") != manifest
        or source.get("status") != "PASS"
        or not REQUIRED_SOURCE_CHECKS <= checks.keys()
        or not all(v is True for v in checks.values())
        or not REQUIRED_GOLD_CHECKS <= gold.keys()
        or not all(v is True or v == "PASS" for v in gold.values())
    ):
        raise ContractError("PROD requires matching QA release, four-source and Gold acceptance")


def approve(release, reason):
    if not reason.strip():
        raise ContractError("PROD approval requires a nonblank audit reason")
    account = load_account("prod")
    manifest, receipt, receipt_hash = qa_acceptance(release)
    if os.environ.get("GITHUB_ACTIONS") == "true" and (
        os.environ.get("RETAIL_PROMOTION_ENV") != "prod"
        or os.environ.get("GITHUB_REPOSITORY") != "prachipatel-0207/retail07"
        or os.environ.get("GITHUB_REF") != "refs/heads/main"
    ):
        raise ContractError("GitHub PROD approval must use the protected main/prod workflow")
    snapshot = data_root(PROJECT, account) / "state/qa-acceptance" / (receipt_hash + ".json")
    snapshot.parent.mkdir(parents=True, exist_ok=True)
    payload = (Path(release).resolve() / "qa-validation.json").read_bytes()
    if snapshot.exists():
        if hashlib.sha256(snapshot.read_bytes()).hexdigest() != receipt_hash:
            raise ContractError("Stored immutable QA acceptance snapshot was altered")
    else:
        with snapshot.open("xb") as handle:
            handle.write(payload)
    approval = {
        "status": "APPROVED",
        "environment": "prod",
        "source_epoch": account["source_epoch"],
        "subscription_id": account["subscription_id"],
        "release_directory": str(Path(release).resolve()),
        "release": manifest,
        "qa_receipt_sha256": receipt_hash,
        "qa_test_id": receipt["four_sources"]["test_id"],
        "reason": reason.strip(),
        "approval_source": "github-prod-environment"
        if os.environ.get("GITHUB_ACTIONS") == "true"
        else "explicit-local-promotion",
        "approved_at": datetime.now(timezone.utc).isoformat(),
    }
    save_state(data_root(PROJECT, account) / "state/prod-approval.json", approval)
    return approval


def require_approval(account, release=None):
    path = data_root(PROJECT, account) / "state/prod-approval.json"
    if not path.exists():
        raise ContractError("PROD requires explicit promotion of a QA-accepted release")
    approval = json.loads(path.read_text(encoding="utf-8"))
    if any(
        approval.get(key) != expected
        for key, expected in {
            "status": "APPROVED",
            "environment": "prod",
            "source_epoch": account["source_epoch"],
            "subscription_id": account["subscription_id"],
        }.items()
    ):
        raise ContractError("PROD approval identity does not match this environment")
    manifest, _ = verify(approval["release_directory"])
    receipt_hash = approval["qa_receipt_sha256"]
    if (
        not isinstance(receipt_hash, str)
        or len(receipt_hash) != 64
        or any(c not in "0123456789abcdef" for c in receipt_hash)
    ):
        raise ContractError("Invalid approved QA receipt digest")
    snapshot = data_root(PROJECT, account) / "state/qa-acceptance" / (receipt_hash + ".json")
    if not snapshot.exists() or hashlib.sha256(snapshot.read_bytes()).hexdigest() != receipt_hash:
        raise ContractError("PROD approved QA receipt snapshot changed or disappeared")
    validate_receipt(manifest, json.loads(snapshot.read_text(encoding="utf-8")))
    if manifest != approval["release"]:
        raise ContractError("PROD approved release changed")
    if release and verify(release)[0] != manifest:
        raise ContractError("PROD deployment must use the exact approved QA wheel")
    return approval


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["check", "promote"])
    parser.add_argument("--release", required=True)
    parser.add_argument("--reason", default="")
    args = parser.parse_args()
    if args.action == "check":
        from retail.trial_cloud import protected_trial

        account = load_account("prod")
        protected_trial(account)
        result = require_approval(account, args.release)
    else:
        from retail.ci_delivery import accept_prod

        result = accept_prod(args.release, args.reason)
    print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    main()
