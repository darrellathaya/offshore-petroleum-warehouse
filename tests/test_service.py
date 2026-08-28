"""Integration: real Postgres, real disk, mocked HTTP.

These are the tests that prove the Stage 1 acceptance criteria.
"""
import uuid

import httpx
import psycopg
import pytest

from ingest.fetcher import Fetcher
from ingest.registry import TableSpec
from ingest.service import fetch_table
from ingest.store import BlobStore, FetchLog
from tests.conftest import CSV_OK, PINNED


@pytest.fixture
def log(pg_dsn):
    fl = FetchLog(pg_dsn)
    fl.ensure_schema()
    fl.ensure_schema()          # idempotent: every entrypoint calls it at startup
    return fl


@pytest.fixture
def blobs(tmp_path):
    return BlobStore(tmp_path / "raw")


def spec(name=None, pinned=PINNED):
    return TableSpec(name=name or f"t_{uuid.uuid4().hex[:10]}",
                     url="https://example.invalid/x", cadence="daily",
                     expected_columns=pinned)


def fetcher_for(defaults, *bodies, status=200, ctype="text/csv"):
    seq = list(bodies)
    def handler(request):
        body = seq.pop(0) if len(seq) > 1 else seq[0]
        return httpx.Response(status, text=body, headers={"content-type": ctype})
    return Fetcher(defaults, httpx.Client(transport=httpx.MockTransport(handler)))


def events_for(dsn, table):
    with psycopg.connect(dsn) as c, c.cursor() as cur:
        cur.execute(
            """SELECT ok, semantic_sha256, blob_is_new, drift, error, byte_count, content_sha256
               FROM raw.fetch_events WHERE table_name=%s ORDER BY fetch_id""", (table,))
        return cur.fetchall()


def test_rerunning_does_not_duplicate(defaults, log, blobs, pg_dsn):
    """Acceptance: N runs of unchanged content => N events, 1 blob."""
    s = spec()
    with fetcher_for(defaults, CSV_OK) as f:
        for _ in range(3):
            fetch_table(s, f, blobs, log, run_id="test")

    rows = events_for(pg_dsn, s.name)
    assert len(rows) == 3                                   # every ATTEMPT logged
    assert len({r[1] for r in rows}) == 1                   # one distinct sha256
    assert [r[2] for r in rows] == [True, False, False]     # blob written once
    assert len(list((blobs.root / s.name).glob("*.csv"))) == 1


def test_changed_content_adds_a_blob_but_keeps_history(defaults, log, blobs, pg_dsn):
    """The restatement mechanism: same table, two retrievals, two blobs."""
    s = spec()
    restated = CSV_OK.replace("TROLL,2025,1", "TROLL,2025,2")
    with fetcher_for(defaults, CSV_OK, restated) as f:
        fetch_table(s, f, blobs, log, run_id="t1")
        fetch_table(s, f, blobs, log, run_id="t2")

    rows = events_for(pg_dsn, s.name)
    assert len(rows) == 2
    assert rows[0][1] != rows[1][1]                         # different content hash
    assert [r[2] for r in rows] == [True, True]
    assert len(list((blobs.root / s.name).glob("*.csv"))) == 2


def test_drift_against_previous_fetch_is_detected(defaults, log, blobs, pg_dsn):
    """Layer 2 drift: unpinned table, compared to its own last successful fetch."""
    s = spec(pinned=None)
    drifted = CSV_OK.replace("prfMonth", "prfMonthNo")
    with fetcher_for(defaults, CSV_OK, drifted) as f:
        first = fetch_table(s, f, blobs, log, run_id="t1")
        second = fetch_table(s, f, blobs, log, run_id="t2")

    assert first.drift is None and first.ok
    assert second.drift and "prfMonthNo" in second.drift
    assert not second.ok                                    # fails loudly
    assert second.sha256 is not None                        # ...but keeps the evidence


def test_drift_against_pinned_contract_is_detected(defaults, log, blobs):
    """Layer 1 drift: pinned table, first fetch, no history needed."""
    s = spec()
    with fetcher_for(defaults, CSV_OK.replace("prfYear", "prfYr")) as f:
        out = fetch_table(s, f, blobs, log, run_id="t1")
    assert out.drift and "prfYear" in out.drift and not out.ok


def test_failed_fetch_is_logged_with_no_blob(defaults, log, blobs, pg_dsn):
    """A failed fetch is still a fetch. Only logging successes makes 'source
    unchanged' indistinguishable from 'the job did not run'."""
    s = spec()
    with fetcher_for(defaults, "<html>error</html>", ctype="text/html") as f:
        out = fetch_table(s, f, blobs, log, run_id="t1")

    rows = events_for(pg_dsn, s.name)
    assert len(rows) == 1
    ok, sha, is_new, drift, error, byte_count, content_sha = rows[0]
    assert ok is False and sha is None and content_sha is None and byte_count is None
    assert "markup" in error
    assert not out.blob_is_new
    assert not (blobs.root / s.name).exists()


def test_every_logged_sha_exists_on_disk(defaults, log, blobs, pg_dsn):
    """Ledger/volume reconciliation - the check that catches a volume and a
    database drifting apart."""
    s = spec()
    with fetcher_for(defaults, CSV_OK) as f:
        fetch_table(s, f, blobs, log, run_id="t1")
    for ok, sha, *_ in events_for(pg_dsn, s.name):
        if sha:
            assert blobs.path_for(s.name, sha).is_file()


def test_volatile_column_does_not_count_as_a_change(defaults, log, blobs, pg_dsn):
    """5 of 6 FactPages tables stamp every row with the current date in
    `datesyncNPD`. Byte hashes therefore differ daily while the data is
    identical. Only the semantic hash may drive blob storage."""
    from dataclasses import replace
    d = replace(defaults, volatile_columns=("datesyncNPD",))
    s = spec(pinned=None)
    day1 = "fldName,cmpLongName,datesyncNPD\nTROLL,Equinor,27.08.2026\n"
    day2 = "fldName,cmpLongName,datesyncNPD\nTROLL,Equinor,28.08.2026\n"

    with fetcher_for(d, day1, day2) as f:
        a = fetch_table(s, f, blobs, log, run_id="d1")
        b = fetch_table(s, f, blobs, log, run_id="d2")

    assert a.sha256 == b.sha256                       # same dataset state
    assert not b.blob_is_new                          # so no second 4 MB copy
    assert len(list((blobs.root / s.name).glob("*.csv"))) == 1

    rows = events_for(pg_dsn, s.name)
    assert len(rows) == 2                             # both retrievals still logged
    assert rows[0][6] != rows[1][6]                   # ...and byte hashes DID differ


def test_real_change_still_creates_a_blob_despite_volatile_column(defaults, log, blobs):
    from dataclasses import replace
    d = replace(defaults, volatile_columns=("datesyncNPD",))
    s = spec(pinned=None)
    day1 = "fldName,cmpLongName,datesyncNPD\nTROLL,Equinor,27.08.2026\n"
    day2 = "fldName,cmpLongName,datesyncNPD\nTROLL,Aker BP,28.08.2026\n"
    with fetcher_for(d, day1, day2) as f:
        a = fetch_table(s, f, blobs, log, run_id="d1")
        b = fetch_table(s, f, blobs, log, run_id="d2")
    assert a.sha256 != b.sha256 and b.blob_is_new
    assert len(list((blobs.root / s.name).glob("*.csv"))) == 2
