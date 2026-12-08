"""Source-to-Bronze project commands; no Azure write happens without an explicit upload."""

import argparse
import json
from pathlib import Path

from retail.api_source import fetch_loyalty, fetch_products, replay_product_cache
from retail.bronze import delivery_records, write_local_delta
from retail.business import RetailBusiness, instant
from retail.cdc_pipeline import bootstrap, poll
from retail.delivery import publish
from retail.sources import connect_source, load_source_config, wire_value


def related_export(source, output):
    queries = {
        "products": "SELECT * FROM dbo.product",
        "locations": "SELECT * FROM dbo.location",
        "customers": "SELECT * FROM dbo.customer",
        "memberships": "SELECT * FROM dbo.loyalty_membership",
        "promotions": "SELECT * FROM dbo.promotion",
        "promotion_products": "SELECT * FROM dbo.promotion_product",
        "inventory_policies": "SELECT * FROM dbo.inventory_policy",
        "suppliers": "SELECT * FROM dbo.supplier",
        "physical_counts": "SELECT * FROM dbo.physical_count",
        "loyalty_ledger": "SELECT * FROM dbo.loyalty_ledger",
        "return_lines": "SELECT l.*,h.customer_id,h.return_location_id,h.return_channel,h.return_ts,h.business_date,h.reason_code,h.status FROM dbo.return_line l JOIN dbo.return_header h ON h.return_id=l.return_id",
    }
    source.connection.execute("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;")
    try:
        data = {
            name: [{k: wire_value(v) for k, v in row.items()} for row in source._rows(sql)]
            for name, sql in queries.items()
        }
        result = publish(output, data, {"kind": "SQL_REFERENCE_AND_RELATED_EXPORT"})
        source.connection.commit()
        return result
    except Exception:
        source.connection.rollback()
        raise


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="conf/source.local.json")
    sub = parser.add_subparsers(dest="command", required=True)
    seed = sub.add_parser("load-seed")
    seed.add_argument("--delivery", required=True)
    for name in ["purchase", "return", "replenish", "receive", "count"]:
        p = sub.add_parser(name)
        p.add_argument("--request", required=True, help="JSON business request file")
    p = sub.add_parser("export-related")
    p.add_argument("--output", required=True)
    p = sub.add_parser("bootstrap-cdc")
    p.add_argument("--output", required=True)
    p.add_argument("--state", required=True)
    p = sub.add_parser("poll-cdc")
    p.add_argument("--spool-root", required=True)
    p.add_argument("--state", required=True)
    p = sub.add_parser("fetch-products")
    p.add_argument("--barcodes", nargs="+", required=True)
    p.add_argument("--output", required=True)
    p = sub.add_parser("fetch-loyalty")
    p.add_argument("--url", default="http://127.0.0.1:8765")
    p.add_argument("--output", required=True)
    p = sub.add_parser("serve-loyalty")
    p.add_argument("--port", type=int, default=8765)
    p = sub.add_parser("simulate")
    p.add_argument("--run-id", required=True)
    p.add_argument("--baskets", type=int, default=100)
    p.add_argument("--start-at", required=True)
    p.add_argument("--seed", type=int, default=7)
    p = sub.add_parser("replay-api-cache")
    p.add_argument("--input", required=True)
    p.add_argument("--output", required=True)
    p = sub.add_parser("local-bronze")
    p.add_argument("--delivery", required=True)
    p.add_argument("--source-type", choices=["api", "batch", "cdc"], required=True)
    p.add_argument("--root", required=True)
    p = sub.add_parser("inject-faults")
    p.add_argument("--delivery", required=True)
    p.add_argument("--output", required=True)
    p.add_argument("--rate", type=float, default=0.02)
    p.add_argument("--seed", type=int, default=7)
    p = sub.add_parser("upload-adls")
    p.add_argument("--delivery", required=True)
    p.add_argument("--source-type", choices=["api", "batch", "cdc"], required=True)
    p.add_argument("--account", required=True)
    p.add_argument("--filesystem", default="landing")
    p.add_argument("--prefix", default="retail/dev")
    args = parser.parse_args(argv)
    cfg = load_source_config(args.config)
    if args.command == "fetch-products":
        result = fetch_products(args.barcodes, args.output)
    elif args.command == "fetch-loyalty":
        result = fetch_loyalty(args.url, args.output)
    elif args.command == "serve-loyalty":
        from retail.loyalty_api import serve

        serve(cfg, args.port)
        return 0
    elif args.command == "replay-api-cache":
        result = replay_product_cache(args.input, args.output)
    elif args.command == "local-bronze":
        result = write_local_delta(
            args.root, delivery_records(args.delivery, args.source_type, cfg["source_epoch"])
        )
    elif args.command == "inject-faults":
        from retail.faults import inject

        result = inject(args.delivery, args.output, args.rate, args.seed)
    elif args.command == "upload-adls":
        from azure.identity import DefaultAzureCredential
        from azure.storage.filedatalake import DataLakeServiceClient

        from retail.adls import upload_delivery

        with DefaultAzureCredential() as credential:
            with DataLakeServiceClient(
                f"https://{args.account}.dfs.core.windows.net", credential=credential
            ) as service:
                result = upload_delivery(
                    args.delivery,
                    service.get_file_system_client(args.filesystem),
                    args.prefix,
                    args.source_type,
                )
    else:
        with connect_source(cfg) as source:
            business = RetailBusiness(source, cfg)
            business.setup()
            if args.command == "load-seed":
                result = business.load_seed(args.delivery)
            elif args.command == "export-related":
                result = related_export(source, args.output)
            elif args.command == "bootstrap-cdc":
                business.epoch()
                source.connection.commit()
                result = bootstrap(source, cfg, args.output, args.state)
            elif args.command == "poll-cdc":
                business.epoch()
                source.connection.commit()
                result = poll(source, cfg, args.spool_root, args.state)
            elif args.command == "simulate":
                from retail.simulator import simulate

                result = simulate(business, args.run_id, args.baskets, args.start_at, args.seed)
            else:
                request = json.loads(Path(args.request).read_text(encoding="utf-8"))
                request["when"] = instant(request["when"])
                fn = {
                    "purchase": business.purchase,
                    "return": business.return_sale,
                    "replenish": business.replenish,
                    "receive": business.receive_due,
                    "count": business.count,
                }[args.command]
                result = fn(**request)
    print(json.dumps(result, indent=2, default=wire_value))
    return 1 if result.get("metadata", {}).get("status") == "PARTIAL_OR_FAILED" else 0


if __name__ == "__main__":
    raise SystemExit(main())
