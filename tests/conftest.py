import os
import pytest
import psycopg

from ingest.registry import FetchDefaults

PINNED = ("prfInformationCarrier", "prfYear", "prfMonth")
CSV_OK = "﻿" + ",".join(PINNED) + "\nTROLL,2025,1\nGRANE,2025,1\n"


@pytest.fixture
def defaults():
    # Fast retries so the suite does not sleep for real.
    return FetchDefaults(
        cadence="daily", timeout_s=5, connect_timeout_s=2, max_retries=3,
        backoff_base_s=0.001, min_interval_s=0.0, user_agent="test/0.0",
        volatile_columns=(),
    )


@pytest.fixture
def pg_dsn():
    dsn = os.environ.get(
        "TEST_PG_DSN",
        "host=localhost port=55432 dbname=warehouse user=warehouse password=warehouse",
    )
    try:
        with psycopg.connect(dsn, connect_timeout=3):
            pass
    except Exception as exc:                       # pragma: no cover
        pytest.skip(f"no Postgres for integration tests: {exc}")
    yield dsn
    # Integration tests share the dev database. Their table names are all
    # uuid-suffixed `t_...`, so clean them out rather than leaving synthetic rows
    # in a ledger whose entire purpose is being trustworthy evidence.
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(r"DELETE FROM raw.fetch_events WHERE table_name LIKE 't\_%%'")
