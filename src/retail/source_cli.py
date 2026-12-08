"""Source delivery commands; online publishing requires an explicit --send."""

import argparse
import json
import os
import sys

from retail.source_delivery import export_cdc, export_store_batch, preview_online, publish_online
from retail.sources import connect_source, load_source_config


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="conf/source.local.json")
    commands = parser.add_subparsers(dest="command", required=True)
    batch = commands.add_parser("export-store-batch")
    batch.add_argument("--date", required=True, help="Selling-location business date, YYYY-MM-DD")
    batch.add_argument("--output", required=True)
    online = commands.add_parser("publish-online")
    online.add_argument("--limit", type=int, default=100)
    online.add_argument("--output", help="Required for preview; unused in send mode")
    online.add_argument("--send", action="store_true", help="Actually send to Event Hubs")
    cdc = commands.add_parser("export-cdc")
    cdc.add_argument("--capture-instance", required=True)
    cdc.add_argument("--from-lsn", required=True)
    cdc.add_argument("--to-lsn", required=True)
    cdc.add_argument("--limit", type=int, default=10000)
    cdc.add_argument("--output", required=True)
    args = parser.parse_args(argv)
    sender = None
    try:
        config = load_source_config(args.config)
        if args.command == "publish-online":
            if not args.send and not args.output:
                raise ValueError("Preview requires a new --output folder; --send is never implied")
            if args.send:
                secret = os.environ.get("RETAIL_EVENTHUB_CONNECTION_STRING")
                if not secret:
                    raise ValueError("Set RETAIL_EVENTHUB_CONNECTION_STRING for explicit send mode")
                from retail.eventhub_sender import EventHubSender

                sender = EventHubSender(secret, config["eventhub_name"])
        with connect_source(config) as source:
            if args.command == "export-store-batch":
                result = export_store_batch(source, config, args.date, args.output)
            elif args.command == "export-cdc":
                result = export_cdc(
                    source,
                    config,
                    args.capture_instance,
                    args.from_lsn,
                    args.to_lsn,
                    args.output,
                    args.limit,
                )
            elif args.send:
                result = publish_online(source, config, args.limit, sender)
            else:
                result = preview_online(source, config, args.limit, args.output)
        print(json.dumps(result, indent=2, ensure_ascii=False))
        return 0
    except Exception as error:
        # Connection strings are never interpolated into logs. In particular, do not
        # print SDK exceptions that might include a credential-bearing service address.
        if args.command == "publish-online" and args.send:
            print(
                f"ERROR: online publish failed ({type(error).__name__}); inspect outbox before retry",
                file=sys.stderr,
            )
        else:
            print(f"ERROR: {error}", file=sys.stderr)
        return 1
    finally:
        if sender is not None:
            try:
                sender.close()
            except Exception:
                print(
                    "WARNING: producer cleanup failed; no credential details logged",
                    file=sys.stderr,
                )


if __name__ == "__main__":
    raise SystemExit(main())
