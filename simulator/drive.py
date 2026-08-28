"""Drive the simulator: advance the virtual clock and run the REAL pipeline.

    python -m simulator.drive --days 30
    python -m simulator.drive --days 10 --fault-on 4 --fault-mode outage

Lands in a separate database and a separate blob root, so nothing it produces
can ever be mistaken for real retrieval history. That separation is the point:
synthetic data used to test the machinery is legitimate; synthetic data mixed
into the ledger would make the ledger worthless.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import urllib.request
from pathlib import Path

from ingest.bootstrap import ensure_database
from ingest.bronze import BronzeLoader
from ingest.fetcher import Fetcher
from ingest.registry import load_registry
from ingest.service import fetch_table
from ingest.store import BlobStore, FetchLog

log = logging.getLogger("drive")
CONTROL = os.environ.get("SIM_CONTROL_URL", "http://simulator:8080")


def _post(path: str) -> object:
    with urllib.request.urlopen(urllib.request.Request(CONTROL + path, method="POST"), timeout=30) as r:
        return json.loads(r.read())


def _get(path: str) -> object:
    with urllib.request.urlopen(CONTROL + path, timeout=30) as r:
        return json.loads(r.read())


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="simulator.drive")
    p.add_argument("--days", type=int, default=30)
    p.add_argument("--reset", action="store_true", help="reseed the simulator to day 0 first")
    p.add_argument("--fault-on", type=int, help="virtual day on which to arm a fault")
    p.add_argument("--fault-mode", default="outage", choices=["outage", "html", "truncate", "drift"])
    p.add_argument("--fault-table", default="company_reserves")
    args = p.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(levelname)-7s %(name)s: %(message)s")

    ensure_database(os.environ.get("POSTGRES_DB", "sandbox"))
    fetch_log = FetchLog()
    fetch_log.ensure_schema()
    blobs = BlobStore(Path(os.environ["RAW_BLOB_ROOT"]))
    loader = BronzeLoader(blobs)
    defaults, specs = load_registry()

    if args.reset:
        _post("/control/reset")

    failures = 0
    with Fetcher(defaults) as fetcher:
        for _ in range(args.days):
            entry = _post("/control/advance?days=1")[0]
            day, vdate = entry["day"], entry["date"]

            if args.fault_on == day:
                _post(f"/control/fault?mode={args.fault_mode}&table={args.fault_table}")
                log.info("day %d: armed %s on %s", day, args.fault_mode, args.fault_table)

            for spec in specs:
                out = fetch_table(spec, fetcher, blobs, fetch_log, run_id=f"sim-day-{day:03d}")
                if not out.ok:
                    failures += 1
                    log.warning("day %d %s: %s", day, spec.name, out.drift or out.error)
            loader.load_pending()

            if entry["changes"]:
                for table, notes in entry["changes"].items():
                    for n in notes[:3]:
                        log.info("day %d (%s) %s: %s", day, vdate, table, n)

    state = _get("/control/state")
    print(f"\nvirtual date now {state['date']} (day {state['day']}), failures={failures}")
    for k, v in fetch_log.summary().items():
        print(f"  {k:<22} {v}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
