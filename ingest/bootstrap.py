"""Create databases that services depend on, idempotently, at startup.

Postgres creates only POSTGRES_DB, and /docker-entrypoint-initdb.d runs ONCE per
volume lifetime - so anything created there vanishes on `down -v` and never comes
back. Anything a service depends on, that service must create itself.

Dagster's run/event storage gets its own database rather than sharing the
warehouse: ~20 internal tables (runs, event_logs, asset_keys, ...) in the same
database you open in a SQL client is noise you have to look past every time.

Usage:  python -m ingest.bootstrap dagster
"""

from __future__ import annotations

import logging
import os
import sys

import psycopg
from psycopg import sql

log = logging.getLogger(__name__)


def admin_dsn() -> str:
    """Connect to the maintenance database - you cannot CREATE DATABASE from
    inside the database you are creating."""
    return (
        f"host={os.environ.get('POSTGRES_HOST', 'localhost')} "
        f"port={os.environ.get('POSTGRES_PORT', '5432')} "
        f"dbname=postgres "
        f"user={os.environ.get('POSTGRES_USER', 'warehouse')} "
        f"password={os.environ.get('POSTGRES_PASSWORD', 'warehouse')}"
    )


def ensure_database(name: str) -> bool:
    """True if we created it, False if it was already there.

    CREATE DATABASE cannot run inside a transaction, so check-then-create is
    inherently racy: the webserver and the daemon start simultaneously, both see
    it missing, both issue CREATE, and one dies on a unique-violation against
    pg_database. With `sh -c "bootstrap && dagster-daemon"` that kills the daemon
    outright while the webserver comes up fine - the exact failure mode where
    schedules silently never run.

    Catching the duplicate is the fix; there is no lock-free way to avoid the
    race, and advisory locks would need a database to hold them.
    """
    with psycopg.connect(admin_dsn(), autocommit=True) as conn, conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (name,))
        if cur.fetchone():
            return False
        try:
            # CREATE DATABASE cannot be parameterised, hence sql.Identifier quoting.
            cur.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        except (psycopg.errors.DuplicateDatabase, psycopg.errors.UniqueViolation):
            return False        # lost the race; the other process created it
        return True


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)-7s bootstrap: %(message)s")
    names = (argv if argv is not None else sys.argv[1:]) or ["dagster"]
    for name in names:
        created = ensure_database(name)
        log.info("database %r %s", name, "created" if created else "already present")
    return 0


if __name__ == "__main__":
    sys.exit(main())
