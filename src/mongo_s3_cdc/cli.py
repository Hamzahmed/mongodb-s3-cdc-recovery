from __future__ import annotations

import argparse
import json
import logging
import signal
import time
from pathlib import Path

from .batch import BatchLoader
from .config import Settings, load_collection_configs
from .inspect import collection_summary
from .patch import PatchLoader, read_ids
from .storage import build_object_store
from .worker import CollectionWorker


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(description="MongoDB CDC to S3-compatible object storage")
    commands = root.add_subparsers(dest="command", required=True)
    commands.add_parser("stream", help="run configured stream collections")
    commands.add_parser("batch", help="run configured batch collections once")

    patch = commands.add_parser("patch", help="write targeted repair records")
    patch.add_argument("--collection", required=True)
    patch.add_argument("--id", action="append", default=[])
    patch.add_argument("--ids-file", type=Path)
    patch.add_argument("--start")
    patch.add_argument("--end")

    inspect = commands.add_parser("inspect", help="show object and validation metadata")
    inspect.add_argument("--collection", required=True)
    return root


def main() -> None:
    args = parser().parse_args()
    settings = Settings.from_env()
    logging.basicConfig(
        level=getattr(logging, settings.log_level, logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    configs = load_collection_configs(settings.collections_config)
    object_store = build_object_store(settings)

    if args.command == "stream":
        workers = [
            CollectionWorker(config=config, settings=settings, object_store=object_store)
            for config in configs
            if config.mode == "stream"
        ]
        for worker in workers:
            worker.start()

        def stop(*_: object) -> None:
            for worker in workers:
                worker.stop()

        signal.signal(signal.SIGINT, stop)
        signal.signal(signal.SIGTERM, stop)
        while any(worker.is_alive() for worker in workers):
            time.sleep(1)
        for worker in workers:
            worker.join()
        return

    if args.command == "batch":
        for config in configs:
            if config.mode == "batch":
                BatchLoader(
                    config=config, settings=settings, object_store=object_store
                ).run()
        return

    if args.command == "inspect":
        print(json.dumps(collection_summary(object_store, args.collection), indent=2))
        return

    config = next(
        (item for item in configs if item.collection_name == args.collection), None
    )
    if config is None:
        raise SystemExit(f"unknown collection: {args.collection}")
    loader = PatchLoader(config=config, settings=settings, object_store=object_store)
    try:
        ids = list(args.id)
        if args.ids_file:
            ids.extend(read_ids(args.ids_file))
        if ids:
            print(f"patched {loader.by_ids(ids)} records")
        elif args.start and args.end:
            print(f"patched {loader.by_date_range(args.start, args.end)} records")
        else:
            raise SystemExit("provide --id/--ids-file or both --start and --end")
    finally:
        loader.close()


if __name__ == "__main__":
    main()
