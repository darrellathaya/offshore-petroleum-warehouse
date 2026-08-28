"""CLI: python -m ingest [--all | --table NAME] [--summary]

Exists so Stage 1 can start collecting before Dagster is built, and so a fetch
can be exercised without booting an orchestrator. Dagster calls the same
service functions; it is a caller, not a container.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import uuid
from pathlib import Path

from ingest.bronze import BronzeLoader
from ingest.fetcher import Fetcher
from ingest.registry import REPO_ROOT, load_registry
from ingest.service import fetch_table
from ingest.store import BlobStore, FetchLog


def blob_root() -> Path:
    return Path(os.environ.get("RAW_BLOB_ROOT", REPO_ROOT / "raw"))


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="ingest")
    p.add_argument("--table", action="append", help="fetch only this table (repeatable)")
    p.add_argument("--all", action="store_true", help="fetch every table in the registry")
    p.add_argument("--summary", action="store_true", help="print fetch_events summary and exit")
    p.add_argument("--bronze", action="store_true",
                   help="parse any unloaded blobs into bronze tables (implied by --all)")
    p.add_argument("-v", "--verbose", action="store_true")
    args = p.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
    )

    fetch_log = FetchLog()
    fetch_log.ensure_schema()

    if args.bronze and not (args.all or args.table):
        loader = BronzeLoader(BlobStore(blob_root()))
        for r in loader.load_pending():
            print(f"  bronze.{r.table:<26} {r.semantic_sha256[:12]}  {r.rows} rows")
        return 0

    if args.summary:
        for k, v in fetch_log.summary().items():
            print(f"  {k:<16} {v}")
        return 0

    defaults, specs = load_registry()
    if args.table:
        wanted = set(args.table)
        unknown = wanted - {s.name for s in specs}
        if unknown:
            p.error(f"unknown table(s): {sorted(unknown)}")
        specs = [s for s in specs if s.name in wanted]
    elif not args.all:
        p.error("give --all or --table NAME")

    run_id = os.environ.get("DAGSTER_RUN_ID") or f"cli-{uuid.uuid4().hex[:12]}"
    blobs = BlobStore(blob_root())

    failures = 0
    with Fetcher(defaults) as fetcher:
        for spec in specs:
            outcome = fetch_table(spec, fetcher, blobs, fetch_log, run_id)
            if not outcome.ok:
                failures += 1

    # Loading is separate from fetching on purpose: a parser bug must be fixable
    # by re-running bronze against blobs already on disk, never by re-fetching.
    loader = BronzeLoader(blobs)
    loaded = loader.load_pending()
    for r in loaded:
        print(f"  bronze.{r.table:<26} {r.semantic_sha256[:12]}  {r.rows} rows")

    print(f"\nrun_id={run_id}  tables={len(specs)}  failures={failures}  bronze_loads={len(loaded)}")
    for k, v in fetch_log.summary().items():
        print(f"  {k:<16} {v}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
