"""Local CLI; no credentials or Azure calls are required."""

import argparse
import json
import sys

from retail.cache import import_cache
from retail.delivery import verify
from retail.reference import generate
from retail.validation import ContractError


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    seed = commands.add_parser("generate-reference")
    seed.add_argument("--config", required=True)
    seed.add_argument("--output", required=True)
    seed.add_argument("--catalog", help="Accepted catalog.ndjson from import-cache")
    cache = commands.add_parser("import-cache")
    cache.add_argument("--input", required=True)
    cache.add_argument("--output", required=True)
    delivery = commands.add_parser("verify-delivery")
    delivery.add_argument("--path", required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == "generate-reference":
            result = generate(args.config, args.output, args.catalog)
        elif args.command == "import-cache":
            result = import_cache(args.input, args.output)
        else:
            result = verify(args.path)
    except (OSError, ValueError, ContractError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 1
    print(
        json.dumps(
            {
                "command": args.command,
                "metadata": result["metadata"],
                "row_counts": {item["path"]: item["row_count"] for item in result["files"]},
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0
