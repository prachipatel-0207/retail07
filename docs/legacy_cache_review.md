# Legacy source review

The old project at `C:\ps-07-final` was inspected read-only. Relevant inputs are the
barcode discovery and captured product validation files under `02_data/api/products`.
Old Functions settings, keys, Azure resources and logs were not imported or reused.

Initial CSV profile: 1,000 unique discovered barcodes; v3 validation has 999 HTTP-200
responses and one retry case. Only 667 v3 product names are populated. Optional missing
brand/category fields are not equivalent to missing required product identity/name.

The new importer reads captured raw v3 envelopes, not the CSV's old business labels.
It requires a successful HTTP/product response, a supported string barcode shape and
nonblank name. It preserves raw rows and rejects separately, without live API requests.
Exact imported counts/reasons are appended after running the importer.

## Imported result

Accepted 667 / rejected 333 / raw preserved 1,000. Rejection counts: {"NO_SUCCESSFUL_HTTP_RESPONSE": 1, "PRODUCT_NAME_MISSING": 332}.
No old file was modified; raw SHA-256 before/after matched.
