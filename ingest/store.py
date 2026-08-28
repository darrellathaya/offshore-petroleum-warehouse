"""Storage layer: immutable blobs on disk, an append-only fetch log in Postgres.

Blobs are content-addressed by sha256, so idempotency is structural rather than
checked: fetching the same unchanged table ten times produces ten fetch_events
and one blob. There is no "have we already got this?" branch to get wrong.

The log records every ATTEMPT, including failures and no-change fetches. Logging
only successes makes "the source did not change" indistinguishable from "the job
did not run", and that distinction is the entire freshness monitor.
"""

from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass
from pathlib import Path

import psycopg

DDL = """
CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.fetch_events (
    fetch_id        bigserial PRIMARY KEY,
    run_id          text,
    table_name      text        NOT NULL,
    url             text        NOT NULL,
    requested_at    timestamptz NOT NULL,
    retrieved_at    timestamptz NOT NULL,
    elapsed_ms      integer     NOT NULL,
    attempts        integer     NOT NULL,
    http_status     integer,
    ok              boolean     NOT NULL,
    byte_count      bigint,
    content_sha256  char(64),   -- exact bytes off the wire
    semantic_sha256 char(64),   -- data only, volatile cols dropped; the blob name
    header_sha256   char(64),
    header_columns  text[],
    blob_is_new     boolean,
    drift           text,
    error           text
);

-- Idempotent forward-migration. CREATE TABLE IF NOT EXISTS does NOT add columns
-- to a table that already exists, and ensure_schema() runs at every startup
-- against a database that may predate this column. It must come BEFORE the index
-- that references it, or the whole DDL transaction aborts on an existing table.
ALTER TABLE raw.fetch_events ADD COLUMN IF NOT EXISTS semantic_sha256 char(64);

CREATE INDEX IF NOT EXISTS ix_fetch_events_table_time
    ON raw.fetch_events (table_name, retrieved_at DESC);
CREATE INDEX IF NOT EXISTS ix_fetch_events_sha
    ON raw.fetch_events (content_sha256);
CREATE INDEX IF NOT EXISTS ix_fetch_events_semantic
    ON raw.fetch_events (table_name, semantic_sha256);

-- `ok` means the FETCH succeeded (transport fine, payload is real CSV). It stays
-- true when the schema drifted, because the retrieval itself worked and the data
-- is real. Monitoring must therefore ask for `NOT ok OR drift IS NOT NULL`, which
-- is what this view is for - it is too easy to write `WHERE NOT ok` and silently
-- miss every drift.
CREATE OR REPLACE VIEW raw.fetch_health AS
SELECT fetch_id, table_name, retrieved_at, http_status, attempts,
       byte_count, content_sha256, semantic_sha256, blob_is_new,
       CASE WHEN NOT ok THEN 'failed'
            WHEN drift IS NOT NULL THEN 'drifted'
            WHEN blob_is_new THEN 'changed'
            ELSE 'unchanged' END AS outcome,
       coalesce(drift, error) AS detail
FROM raw.fetch_events;
"""


def dsn_from_env() -> str:
    if os.environ.get("PG_DSN"):
        return os.environ["PG_DSN"]
    return (
        f"host={os.environ.get('POSTGRES_HOST', 'localhost')} "
        f"port={os.environ.get('POSTGRES_PORT', '5432')} "
        f"dbname={os.environ.get('POSTGRES_DB', 'warehouse')} "
        f"user={os.environ.get('POSTGRES_USER', 'warehouse')} "
        f"password={os.environ.get('POSTGRES_PASSWORD', 'warehouse')}"
    )


@dataclass(frozen=True)
class BlobRef:
    sha256: str            # semantic hash: the blob's identity and filename
    content_sha256: str    # exact bytes; differs from sha256 when volatile cols exist
    path: Path
    byte_count: int
    is_new: bool


class BlobStore:
    def __init__(self, root: Path | str) -> None:
        self.root = Path(root)

    def path_for(self, table: str, sha: str) -> Path:
        return self.root / table / f"{sha}.csv"

    def put(self, table: str, body: bytes, semantic_sha: str, content_sha: str) -> BlobRef:
        # Keyed by the SEMANTIC hash, so five of six tables do not deposit a fresh
        # multi-megabyte copy every day purely because datesyncNPD rolled over.
        # The stored bytes are still the unmodified original.
        dest = self.path_for(table, semantic_sha)
        if dest.exists():
            return BlobRef(semantic_sha, content_sha, dest, len(body), is_new=False)

        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_suffix(".csv.tmp")
        # Write + fsync + atomic rename. A half-written blob that the log points
        # at is unrecoverable corruption; an orphan tmp file is a wasted inode.
        with open(tmp, "wb") as fh:
            fh.write(body)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, dest)
        dir_fd = os.open(dest.parent, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
        return BlobRef(semantic_sha, content_sha, dest, len(body), is_new=True)


class FetchLog:
    def __init__(self, dsn: str | None = None) -> None:
        self.dsn = dsn or dsn_from_env()

    def _connect(self) -> psycopg.Connection:
        return psycopg.connect(self.dsn)

    def ensure_schema(self) -> None:
        # Called by every entrypoint at startup, never by initdb.d - that runs
        # once per volume lifetime, and this volume gets destroyed constantly.
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(DDL)

    def last_header_columns(self, table: str) -> tuple[str, ...] | None:
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """SELECT header_columns FROM raw.fetch_events
                   WHERE table_name = %s AND ok AND header_columns IS NOT NULL
                   ORDER BY retrieved_at DESC LIMIT 1""",
                (table,),
            )
            row = cur.fetchone()
        return tuple(row[0]) if row and row[0] else None

    def record(self, result, blob: BlobRef | None, drift: str | None, run_id: str | None) -> int:
        cols = result.header_columns
        header_sha = (
            hashlib.sha256("\x1f".join(cols).encode("utf-8")).hexdigest() if cols else None
        )
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """INSERT INTO raw.fetch_events (
                       run_id, table_name, url, requested_at, retrieved_at, elapsed_ms,
                       attempts, http_status, ok, byte_count, content_sha256,
                       semantic_sha256, header_sha256, header_columns, blob_is_new,
                       drift, error)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                   RETURNING fetch_id""",
                (
                    run_id, result.table_name, result.url, result.requested_at,
                    result.retrieved_at, result.elapsed_ms, result.attempts,
                    result.http_status, result.ok,
                    blob.byte_count if blob else None,
                    blob.content_sha256 if blob else None,
                    blob.sha256 if blob else None,
                    header_sha, list(cols) if cols else None,
                    blob.is_new if blob else None,
                    drift, result.error,
                ),
            )
            return cur.fetchone()[0]

    def summary(self) -> dict[str, int]:
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """SELECT count(*), count(*) FILTER (WHERE ok),
                          count(DISTINCT semantic_sha256), count(DISTINCT content_sha256),
                          count(*) FILTER (WHERE drift IS NOT NULL)
                   FROM raw.fetch_events"""
            )
            events, ok, blobs, byte_variants, drifts = cur.fetchone()
        return {
            "events": events,
            "ok": ok,
            "distinct_blobs": blobs,            # distinct DATASET states
            "distinct_byte_hashes": byte_variants,  # >= blobs, thanks to datesyncNPD
            "drifts": drifts,
        }
