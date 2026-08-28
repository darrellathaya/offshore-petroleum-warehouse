"""One Dagster asset per registry table, generated at definition time.

Two traps are designed out rather than tested for:

* Each asset closes over its own validated TableSpec, so there is no run_config
  anywhere. A schedule cannot carry a wrong op name because it carries nothing.
  (Asset ["raw","x"] is op raw__x; hand-writing that is how it goes wrong.)
* These are @asset, not @multi_asset, so compute_kind and per-spec kinds cannot
  conflict - and a failure on one table does not kill the other five.

Deliberately NOT partitioned. Daily partitions look natural and are actively
dangerous here: partitions imply backfill, and retrieval history cannot be
backfilled. A partitioned fetch asset lets someone "backfill 2026-01-15", which
fetches TODAY's bytes and files them under January, silently corrupting the one
piece of evidence this project exists to collect. Retrieval time is a fact about
when the request happened, not a partition dimension.

No `from __future__ import annotations` in this module: it breaks Dagster's
Config/type inference.
"""

import os
from pathlib import Path

from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetSelection,
    Failure,
    MaterializeResult,
    MetadataValue,
    ScheduleDefinition,
    asset,
    define_asset_job,
)

from ingest.bronze import BronzeLoader
from ingest.fetcher import Fetcher
from ingest.registry import REPO_ROOT, TableSpec, load_registry
from ingest.service import fetch_table
from ingest.store import BlobStore, FetchLog

GROUP = "raw_ingest"

DEFAULTS, SPECS = load_registry()  # import time: a bad registry fails at load


def _build_asset(spec: TableSpec):
    @asset(
        name=spec.name,
        key_prefix=["raw"],
        group_name=GROUP,
        compute_kind="python",
        description=f"Immutable snapshot of Sodir FactPages `{spec.name}` with retrieval metadata.",
    )
    def _fetch_asset(context: AssetExecutionContext) -> MaterializeResult:
        fetch_log = FetchLog()
        fetch_log.ensure_schema()  # idempotent; initdb.d runs once per volume, this runs always
        blobs = BlobStore(Path(os.environ.get("RAW_BLOB_ROOT", REPO_ROOT / "raw")))

        with Fetcher(DEFAULTS) as fetcher:
            outcome = fetch_table(spec, fetcher, blobs, fetch_log, context.run_id)

        metadata = {
            "fetch_id": outcome.fetch_id,
            "http_status": outcome.http_status or -1,
            "byte_count": outcome.byte_count or 0,
            "sha256": MetadataValue.text(outcome.sha256 or ""),
            "blob_is_new": outcome.blob_is_new,
            "url": MetadataValue.url(spec.url),
        }

        # The event row is already committed above, so the evidence survives the
        # failure. Raising here is what makes drift fail LOUDLY (acceptance
        # criterion) instead of quietly flowing into silver.
        if outcome.drift:
            raise Failure(description=f"{spec.name}: {outcome.drift}", metadata=metadata)
        if not outcome.ok:
            raise Failure(description=f"{spec.name}: {outcome.error}", metadata=metadata)

        return MaterializeResult(metadata=metadata)

    return _fetch_asset


raw_assets = [_build_asset(s) for s in SPECS]

fetch_all_job = define_asset_job(
    name="fetch_all",
    selection=AssetSelection.groups(GROUP),
    description="Snapshot every registered FactPages table.",
)

# 05:00 Europe/Oslo: after Sodir's overnight publish window, well clear of any
# business-hours load on a public regulator's server.
daily_fetch_schedule = ScheduleDefinition(
    name="daily_fetch",
    job=fetch_all_job,
    cron_schedule="0 5 * * *",
    execution_timezone="Europe/Oslo",
)


@asset(
    name="bronze_load",
    group_name=GROUP,
    compute_kind="python",
    deps=[AssetKey(["raw", s.name]) for s in SPECS],
    description="Parse every not-yet-loaded blob into bronze.<table>. All columns TEXT.",
)
def bronze_load(context: AssetExecutionContext) -> MaterializeResult:
    loader = BronzeLoader(BlobStore(Path(os.environ.get("RAW_BLOB_ROOT", REPO_ROOT / "raw"))))
    results = loader.load_pending()
    return MaterializeResult(
        metadata={
            "blobs_loaded": len(results),
            "rows_loaded": sum(r.rows for r in results),
            "tables": MetadataValue.text(", ".join(sorted({r.table for r in results})) or "(none pending)"),
        }
    )


raw_assets.append(bronze_load)
