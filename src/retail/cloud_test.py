"""Read existing job reports to verify the last bounded daytime test."""

import hashlib
import json
from pathlib import Path

from retail.cdc_pipeline import save_state
from retail.environments import cloud_root, data_root, source_path
from retail.sources import connect_source, load_source_config
from retail.trial_cloud import ROOT, protected_trial, read_json
from retail.validation import ContractError


def verify_test(workspace):
    data = data_root(ROOT, workspace.account)
    catalog = workspace.account.get("catalog", "retail_dev")
    trial = protected_trial(workspace.account)
    flow = read_json(data / "state/full-flow.json")
    if flow.get("status") != "COMPLETE" or not flow.get("test_id"):
        raise ContractError("The last flow must be a COMPLETE daytime test before verification")
    generated = flow["generation"]["result"]
    before = read_json(data / "state/all-sources-test-before.json")
    reports = workspace.reports()
    silver = reports["silver"]
    prior = before.get("silver", {})
    baseline = prior.get(
        "bronze_row_counts", before.get("files-cdc", {}).get("table_row_counts", {})
    )
    after = silver["bronze_row_counts"]
    checks, sales = {}, {}
    for channel, table in (("online", "online_sale_events"), ("offline", "store_sale_lines")):
        sale_id = generated["sales"][channel]["sale_id"]
        expected = len(generated["plans"][channel]["lines"])
        raw = [
            r
            for r in silver["bronze_recent_records"][table]
            if r["payload"].get("sale_id") == sale_id
        ]
        accepted = [r for r in silver["recent_sales"] if r["sale_id"] == sale_id]
        cdc = [
            r
            for r in silver["bronze_recent_records"]["inventory_movement_cdc"]
            if r["payload"].get("raw_payload", {}).get("sale_id") == sale_id
        ]
        evidence = silver.get("sale_evidence", {})
        raw_count = evidence.get(table, {}).get(sale_id, len(raw))
        accepted_count = evidence.get("fact_sales", {}).get(sale_id, len(accepted))
        cdc_count = evidence.get("inventory_movement_cdc", {}).get(sale_id, len(cdc))
        checks[channel + "_bronze"] = raw_count == expected
        checks[channel + "_silver"] = accepted_count == expected
        checks[channel + "_cdc"] = cdc_count == expected
        sales[channel] = {
            "sale_id": sale_id,
            "expected_lines": expected,
            "bronze_lines": raw_count,
            "silver_lines": accepted_count,
            "cdc_movements": cdc_count,
            "raw_locations": [{k: r.get(k) for k in ("file_path", "topic", "offset")} for r in raw],
        }
    keys = {
        (p["location"], line["product_id"])
        for p in generated["plans"].values()
        for line in p["lines"]
    }
    observed = {(r["location_id"], r["product_id"]): r for r in silver["recent_inventory"]}
    inventory = []
    with connect_source(load_source_config(source_path(ROOT, workspace.account))) as source:
        for location, product in sorted(keys):
            row = source._rows(
                "SELECT on_hand_qty,reserved_qty,last_movement_seq FROM dbo.inventory_balance WHERE location_id=? AND product_id=?",
                location,
                product,
            )[0]
            target = observed.get((location, product), {})
            matches = all(target.get(k) == v for k, v in row.items())
            inventory.append(
                {
                    "location_id": location,
                    "product_id": product,
                    "sql": row,
                    "silver": {k: target.get(k) for k in row},
                    "matches": matches,
                }
            )
    checks["inventory_matches_sql"] = all(r["matches"] for r in inventory)
    checks["api_new_capture"] = after["api_customer_membership"] > baseline.get(
        "api_customer_membership", 0
    )
    checks["all_jobs_succeeded"] = all(
        r.get("last_result") == "SUCCESS" for r in flow["jobs"].values()
    )
    checks["transport_empty"] = not any(flow["transport_pending"].values())
    ledger = read_json(cloud_root(ROOT, workspace.account) / "state/uploads.json")
    folders = [Path(p) for p in generated["api_folders"]] + [
        Path(generated["batch_folder"]) / kind for kind in ("sales", "reference")
    ]
    files = []
    for folder in folders:
        kind = "api" if folder in [Path(p) for p in generated["api_folders"]] else "batch"
        fingerprint = hashlib.sha256((folder / "manifest.json").read_bytes()).hexdigest()
        remote = ledger.get(kind + "/" + fingerprint)
        files.append(
            {
                "local_folder": str(folder),
                "adls_folder": workspace.account["landing_root"].split("/retail/", 1)[0]
                + "/"
                + remote
                if remote
                else None,
            }
        )
    reference_origin = hashlib.sha256(
        (Path(generated["batch_folder"]) / "reference/manifest.json").read_bytes()
    ).hexdigest()
    for manifest in (data / "reference/ready").glob("*/manifest.json"):
        if (
            read_json(manifest).get("metadata", {}).get("source_manifest_sha256")
            == reference_origin
        ):
            files.append(
                {
                    "local_folder": str(manifest.parent),
                    "adls_folder": workspace.account["reference_root"]
                    + "/ready/"
                    + manifest.parent.name,
                    "contents": "MASTER_FILES",
                }
            )
    result = {
        "status": "PASS" if all(checks.values()) else "FAIL",
        "test_id": flow["test_id"],
        "trial": trial,
        "cloud_starts": flow["cloud_starts"],
        "checks": checks,
        "sales": sales,
        "inventory": inventory,
        "bronze_counts": {
            t: {"before": baseline.get(t, 0), "after": n, "added": n - baseline.get(t, 0)}
            for t, n in after.items()
        },
        "silver_sales": {
            "before": prior.get("table_rows", {}).get("fact_sales", 0),
            "after": silver["table_rows"]["fact_sales"],
        },
        "publication_id": silver["publication_id"],
        "input_versions": silver["inputs"]["bronze_versions"],
        "files": files,
        "native_cdc_operations": reports["files-cdc"]["native_cdc_operations"],
    }
    save_state(data / "state/all-sources-test-verification.json", result)
    ids = [r["sale_id"].replace("'", "''") for r in sales.values()]
    values = ",".join("'" + s + "'" for s in ids)
    predicates = " OR ".join(
        "(location_id='"
        + location.replace("'", "''")
        + "' AND product_id='"
        + product.replace("'", "''")
        + "')"
        for location, product in sorted(keys)
    )
    sql = f"""-- Exact IDs from daytime test {flow["test_id"]}. Use an existing query surface.
-- These queries inspect data; they do not rerun the ingestion jobs.
SELECT sale_id,line_no,product_id,product_name,quantity,total_amount,_ingested_at,_file_path,raw_payload FROM {catalog}.bronze.store_sale_lines
WHERE sale_id IN ({values});
SELECT sale_id,line_no,product_id,product_name,quantity,total_amount,_ingested_at,_topic,_partition,_offset,raw_payload FROM {catalog}.bronze.online_sale_events
WHERE sale_id IN ({values});
SELECT sale_id,sale_line_no,movement_id,signed_qty,operation,start_lsn,_ingested_at,raw_payload FROM {catalog}.bronze.inventory_movement_cdc
WHERE sale_id IN ({values});
SELECT http_status,page,has_more,_ingested_at,_file_path,raw_payload FROM {catalog}.bronze.api_customer_membership
ORDER BY _ingested_at DESC LIMIT 1;
SELECT * FROM {catalog}.silver.fact_sales WHERE sale_id IN ({values}) ORDER BY sale_id,line_no;
SELECT s.sale_id,s.line_no,c.channel_code,p.product_name,
       selling.location_name AS sold_by,fulfillment.location_name AS stock_from,
       s.quantity,s.unit_price,s.total_amount
FROM {catalog}.silver.fact_sales s
JOIN {catalog}.silver.dim_product p ON p.product_sk=s.product_sk
JOIN {catalog}.silver.dim_channel c ON c.channel_sk=s.channel_sk
JOIN {catalog}.silver.dim_store selling ON selling.store_sk=s.selling_store_sk
JOIN {catalog}.silver.dim_store fulfillment ON fulfillment.store_sk=s.fulfillment_store_sk
WHERE s.sale_id IN ({values}) ORDER BY s.sale_id,s.line_no;
SELECT * FROM {catalog}.silver.inventory_current WHERE {predicates};
SELECT * FROM {catalog}.silver_control.current;
SELECT * FROM {catalog}.silver.quarantine_records
WHERE get_json_object(candidate_payload,'$.sale_id') IN ({values});
DESCRIBE DETAIL {catalog}.bronze.store_sale_lines;
DESCRIBE DETAIL {catalog}.bronze.online_sale_events;
DESCRIBE DETAIL {catalog}.silver_storage.fact_sales;
"""
    out = data / "preview/cloud-test.sql"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(sql, encoding="utf-8")
    if not all(checks.values()):
        raise ContractError("Daytime verification failed: " + json.dumps(checks))
    return result
