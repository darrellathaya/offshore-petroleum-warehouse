"""Wires fetcher + storage together. The only module that knows about both.

Drift detection is two-layer:
  1. against `expected_columns` in sources.yml, for tables we model - a change
     must be reviewed by a human, and the git diff is the audit trail;
  2. against this table's own previous successful fetch, for everything else -
     zero maintenance, catches drift on all 75+ tables for free.
Layer 1 lives in the fetcher (it has the spec). Layer 2 lives here (it needs
the log). Neither alone is enough: (1) does not scale to tables we have not
profiled, (2) silently lets the first fetch define truth.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

from ingest.fetcher import Fetcher
from ingest.registry import TableSpec
from ingest.store import BlobStore, FetchLog

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Outcome:
    table: str
    fetch_id: int
    ok: bool
    http_status: int | None
    byte_count: int | None
    sha256: str | None
    blob_is_new: bool
    drift: str | None
    error: str | None


def fetch_table(
    spec: TableSpec, fetcher: Fetcher, blobs: BlobStore, fetch_log: FetchLog,
    run_id: str | None = None,
) -> Outcome:
    result = fetcher.fetch(spec)

    drift = result.drift
    if result.ok and drift is None and result.header_columns is not None:
        previous = fetch_log.last_header_columns(spec.name)
        if previous is not None and previous != result.header_columns:
            missing = [c for c in previous if c not in result.header_columns]
            added = [c for c in result.header_columns if c not in previous]
            drift = f"schema drift vs previous fetch: missing={missing} added={added}"

    blob = None
    if result.ok and result.body is not None:
        # Blob to disk BEFORE the log row. A crash in between leaves an orphan
        # blob, which is harmless. The reverse order leaves a log row pointing at
        # a file that does not exist - a corrupt ledger you cannot repair.
        #
        # Note drift does NOT suppress the write: a hard failure (HTML error page,
        # transport error) has no body worth keeping, but drifted data is real
        # data and is exactly what you will want to inspect.
        blob = blobs.put(spec.name, result.body,
                         result.semantic_sha256, result.content_sha256)

    fetch_id = fetch_log.record(result, blob, drift, run_id)

    if drift:
        log.error("%s: %s", spec.name, drift)
    elif not result.ok:
        log.error("%s: FAILED %s", spec.name, result.error)
    else:
        log.info(
            "%s: ok %s bytes semantic=%s bytes=%s %s",
            spec.name, blob.byte_count, blob.sha256[:12], blob.content_sha256[:12],
            "NEW" if blob.is_new else "unchanged",
        )

    return Outcome(
        table=spec.name, fetch_id=fetch_id, ok=result.ok and drift is None,
        http_status=result.http_status,
        byte_count=blob.byte_count if blob else None,
        sha256=blob.sha256 if blob else None,
        blob_is_new=bool(blob and blob.is_new),
        drift=drift, error=result.error,
    )
