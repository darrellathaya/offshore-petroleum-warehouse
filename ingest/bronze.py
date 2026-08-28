"""Bronze: blobs -> queryable Postgres rows. Parsed, but NOT typed or cleaned.

Every column is TEXT. Casting to numeric(12,5), masking the water column's
false zeros, and handling the Oe rounding tolerance are silver's job - a type
change upstream must never be able to break the landing.

Keyed by semantic_sha256, NOT by fetch_id. That is the whole design:

  * fetch_events answers "when did we look, and what did we see?"  (one row per
    retrieval, every day, forever)
  * bronze answers "what did that dataset state actually contain?" (one copy per
    DISTINCT state)

Keying bronze by fetch_id would re-insert 28,348 production rows every single day
whether or not anything changed - ~10 million rows/year of duplicates. Joining
the two gives you as-of queries for free: pick the fetch you care about, take its
semantic_sha256, read those rows. That is the restatement machinery, already
built, before Stage 6 exists.

Idempotent: a blob already in bronze.blob_loads is skipped; re-loading one
deletes its rows first, so a re-run is a no-op rather than a duplicate.
"""

from __future__ import annotations

import csv
import io
import logging
from dataclasses import dataclass
from pathlib import Path

import psycopg
from psycopg import sql

from ingest.store import BlobStore, dsn_from_env

log = logging.getLogger(__name__)

REGISTRY_DDL = """
CREATE SCHEMA IF NOT EXISTS bronze;

CREATE TABLE IF NOT EXISTS bronze.blob_loads (
    table_name      text        NOT NULL,
    semantic_sha256 char(64)    NOT NULL,
    loaded_at       timestamptz NOT NULL DEFAULT now(),
    row_count       integer     NOT NULL,
    column_count    integer     NOT NULL,
    source_columns  text[]      NOT NULL,
    PRIMARY KEY (table_name, semantic_sha256)
);
"""


@dataclass(frozen=True)
class LoadResult:
    table: str
    semantic_sha256: str
    rows: int
    skipped: bool


def _pg_name(source_column: str) -> str:
    """Lowercase the source column name.

    Postgres folds unquoted identifiers to lowercase, so keeping `prfYear` would
    force every downstream query and every dbt model to quote it forever. The
    original casing is not lost - it is in fetch_events.header_columns and in the
    blob itself.
    """
    return source_column.strip().lower()


def parse_blob(path: Path) -> tuple[list[str], list[list[str]]]:
    text = path.read_bytes().decode("utf-8-sig")   # BOM: every FactPages export has one
    reader = csv.reader(io.StringIO(text, newline=""))
    header = next(reader)
    rows = [r for r in reader if any(c.strip() for c in r)]  # drop the trailing blank line
    return header, rows


class BronzeLoader:
    def __init__(self, blobs: BlobStore, dsn: str | None = None) -> None:
        self.blobs = blobs
        self.dsn = dsn or dsn_from_env()

    def _connect(self) -> psycopg.Connection:
        return psycopg.connect(self.dsn)

    def ensure_schema(self) -> None:
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(REGISTRY_DDL)

    def _ensure_table(self, cur, table: str, columns: list[str]) -> None:
        ident = sql.Identifier("bronze", table)
        cur.execute(
            sql.SQL("""CREATE TABLE IF NOT EXISTS {} (
                           semantic_sha256 char(64) NOT NULL,
                           row_num integer NOT NULL,
                           PRIMARY KEY (semantic_sha256, row_num))""").format(ident)
        )
        # Additive drift: a new upstream column becomes a new nullable column.
        # Removals are left in place - historic rows still have values in them,
        # and dropping would destroy data we already collected.
        for col in columns:
            cur.execute(
                sql.SQL("ALTER TABLE {} ADD COLUMN IF NOT EXISTS {} text").format(
                    ident, sql.Identifier(col))
            )

    def pending(self) -> list[tuple[str, str]]:
        """Distinct (table, semantic_sha256) seen by a successful fetch but not loaded."""
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute("""
                SELECT DISTINCT e.table_name, e.semantic_sha256
                FROM raw.fetch_events e
                LEFT JOIN bronze.blob_loads l
                       ON l.table_name = e.table_name
                      AND l.semantic_sha256 = e.semantic_sha256
                WHERE e.ok AND e.semantic_sha256 IS NOT NULL AND l.semantic_sha256 IS NULL
                ORDER BY 1, 2""")
            return [(r[0], r[1]) for r in cur.fetchall()]

    def load_blob(self, table: str, semantic_sha: str) -> LoadResult:
        path = self.blobs.path_for(table, semantic_sha)
        if not path.is_file():
            raise FileNotFoundError(f"ledger references a blob that is not on disk: {path}")

        header, rows = parse_blob(path)
        columns = [_pg_name(c) for c in header]
        if len(set(columns)) != len(columns):
            raise ValueError(f"{table}: column names collide after lowercasing: {header}")

        with self._connect() as conn, conn.cursor() as cur:
            self._ensure_table(cur, table, columns)
            ident = sql.Identifier("bronze", table)
            # Delete-then-insert rather than ON CONFLICT: a re-load must replace
            # the blob's rows wholesale, including if the row count shrank.
            cur.execute(sql.SQL("DELETE FROM {} WHERE semantic_sha256 = %s").format(ident),
                        (semantic_sha,))

            target = sql.SQL(", ").join(
                [sql.Identifier("semantic_sha256"), sql.Identifier("row_num")]
                + [sql.Identifier(c) for c in columns]
            )
            copy_stmt = sql.SQL("COPY {} ({}) FROM STDIN").format(ident, target)
            with cur.copy(copy_stmt) as cp:
                for i, row in enumerate(rows, start=1):
                    padded = list(row[: len(columns)]) + [None] * (len(columns) - len(row))
                    cp.write_row([semantic_sha, i, *padded])

            cur.execute(
                """INSERT INTO bronze.blob_loads
                       (table_name, semantic_sha256, row_count, column_count, source_columns)
                   VALUES (%s,%s,%s,%s,%s)
                   ON CONFLICT (table_name, semantic_sha256) DO UPDATE
                       SET row_count = EXCLUDED.row_count, loaded_at = now()""",
                (table, semantic_sha, len(rows), len(columns), header),
            )
        log.info("bronze.%s <- %s: %d rows, %d columns", table, semantic_sha[:12], len(rows), len(columns))
        return LoadResult(table, semantic_sha, len(rows), skipped=False)

    def load_pending(self) -> list[LoadResult]:
        self.ensure_schema()
        results = [self.load_blob(t, s) for t, s in self.pending()]
        if not results:
            log.info("bronze: nothing pending")
        self.refresh_latest_views()
        return results

    def refresh_latest_views(self) -> None:
        """bronze.v_<table>_latest - the most recently retrieved state.

        Convenience for browsing in a SQL client. The history is still in the
        base table; this view just spares you looking up the current hash.
        """
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute("SELECT DISTINCT table_name FROM bronze.blob_loads ORDER BY 1")
            for (table,) in cur.fetchall():
                cur.execute(
                    sql.SQL("""CREATE OR REPLACE VIEW {} AS
                               SELECT * FROM {} WHERE semantic_sha256 = (
                                   SELECT e.semantic_sha256 FROM raw.fetch_events e
                                   WHERE e.table_name = {} AND e.ok
                                   ORDER BY e.retrieved_at DESC LIMIT 1)""").format(
                        sql.Identifier("bronze", f"v_{table}_latest"),
                        sql.Identifier("bronze", table),
                        sql.Literal(table),
                    )
                )
