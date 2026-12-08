"""Prepare small isolated QA data using the existing public product response cache."""

import json

from retail.business import RetailBusiness
from retail.cdc_pipeline import save_state
from retail.delivery import publish
from retail.environments import PROJECT, data_root, home, load_account, source_path
from retail.local_workflow import dataset_scope, rows
from retail.reference import generate
from retail.sources import connect_source, load_source_config
from retail.validation import ContractError


def prepare():
    account = load_account("qa")
    root = data_root(PROJECT, account)
    source_config = load_source_config(source_path(PROJECT, account))
    dataset_scope(root, source_config, create=True)
    seed = root / "reference/source-seed"
    if not seed.exists():
        products = list(rows(home(PROJECT) / "reference/source-seed/products.ndjson"))[:8]
        codes = {p["barcode"] for p in products}
        catalog = root / "reference/catalog.ndjson"
        catalog.parent.mkdir(parents=True, exist_ok=True)
        catalog.write_text(
            "".join(
                json.dumps(
                    {
                        **{k: p[k] for k in ("barcode", "product_name", "brand", "category")},
                        "source_record_id": "qa-public-cache-" + p["barcode"],
                    }
                )
                + "\n"
                for p in products
            )
        )
        config = json.loads((PROJECT / "conf/local.json").read_text())
        config.update(
            environment="qa",
            source_epoch=account["source_epoch"],
            store_count=2,
            warehouse_count=1,
            customer_count=20,
            start_at="2026-12-07T00:00:00.000Z",
        )
        config_path = root / "reference/seed-config.json"
        save_state(config_path, config)
        generate(config_path, seed, catalog)
    if not (root / "reference/product-api-cache/manifest.json").exists():
        codes = {p["barcode"] for p in rows(seed / "products.ndjson")}
        responses = []
        for r in rows(home(PROJECT) / "reference/product-api-cache/api_product_responses.ndjson"):
            captures = [
                a.get("response", {}) for a in r.get("original_capture", {}).get("attempts", [])
            ]
            if any(
                str(a.get("code", a.get("product", {}).get("code", ""))) in codes for a in captures
            ):
                responses.append(r)
        if not responses:
            raise ContractError("No matching cached public API responses for QA products")
        publish(
            root / "reference/product-api-cache",
            {"api_product_responses": responses},
            {
                "kind": "CACHED_REST_RESPONSES",
                "live_calls": 0,
                "note": "Separate QA public API cache",
            },
        )
    with connect_source(source_config) as source:
        business = RetailBusiness(source, source_config)
        business.setup()
        result = business.load_seed(seed)
    print(json.dumps({"environment": "qa", "root": str(root), "seed": result}, default=str))


if __name__ == "__main__":
    prepare()
