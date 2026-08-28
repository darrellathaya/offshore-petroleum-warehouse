import uuid

import psycopg
import pytest

from ingest.bronze import BronzeLoader, parse_blob
from ingest.store import BlobStore


@pytest.fixture
def loader(tmp_path, pg_dsn):
    blobs = BlobStore(tmp_path / "raw")
    ldr = BronzeLoader(blobs, pg_dsn)
    ldr.ensure_schema()
    yield ldr
    with psycopg.connect(pg_dsn) as c, c.cursor() as cur:
        cur.execute(r"SELECT DISTINCT table_name FROM bronze.blob_loads WHERE table_name LIKE 'b\_%'")
        for (t,) in cur.fetchall():
            cur.execute(f'DROP VIEW IF EXISTS bronze."v_{t}_latest"')
            cur.execute(f'DROP TABLE IF EXISTS bronze."{t}"')
        cur.execute(r"DELETE FROM bronze.blob_loads WHERE table_name LIKE 'b\_%'")
        cur.execute(r"DELETE FROM raw.fetch_events WHERE table_name LIKE 'b\_%'")


def seed(loader, body: bytes, table=None):
    table = table or f"b_{uuid.uuid4().hex[:10]}"
    ref = loader.blobs.put(table, body, semantic_sha=f"{uuid.uuid4().hex}{uuid.uuid4().hex}"[:64],
                           content_sha="0" * 64)
    return table, ref.sha256


BODY = "﻿prfInformationCarrier,prfYear,prfPrdOilNetMillSm3\nTROLL,2025,1.5\nGRANE,2025,0.2\n\n"


def rows_in(dsn, table):
    with psycopg.connect(dsn) as c, c.cursor() as cur:
        cur.execute(f'SELECT count(*) FROM bronze."{table}"')
        return cur.fetchone()[0]


def test_parse_strips_bom_and_trailing_blank_line(tmp_path):
    p = tmp_path / "x.csv"
    p.write_bytes(BODY.encode())
    header, rows = parse_blob(p)
    assert header[0] == "prfInformationCarrier"       # BOM gone
    assert len(rows) == 2                             # blank line dropped


def test_load_creates_lowercased_columns(loader, pg_dsn):
    table, sha = seed(loader, BODY.encode())
    loader.load_blob(table, sha)
    with psycopg.connect(pg_dsn) as c, c.cursor() as cur:
        cur.execute("""SELECT column_name FROM information_schema.columns
                       WHERE table_schema='bronze' AND table_name=%s ORDER BY ordinal_position""", (table,))
        cols = [r[0] for r in cur.fetchall()]
    # Lowercased so downstream SQL never has to quote identifiers.
    assert cols == ["semantic_sha256", "row_num", "prfinformationcarrier",
                    "prfyear", "prfprdoilnetmillsm3"]
    assert rows_in(pg_dsn, table) == 2


def test_reloading_the_same_blob_does_not_duplicate(loader, pg_dsn):
    table, sha = seed(loader, BODY.encode())
    loader.load_blob(table, sha)
    loader.load_blob(table, sha)
    loader.load_blob(table, sha)
    assert rows_in(pg_dsn, table) == 2


def test_two_states_of_one_table_coexist(loader, pg_dsn):
    """The restatement mechanism: two dataset states, both retained, keyed by hash."""
    table, sha1 = seed(loader, BODY.encode())
    restated = BODY.replace("TROLL,2025,1.5", "TROLL,2025,1.7")
    _, sha2 = seed(loader, restated.encode(), table=table)
    loader.load_blob(table, sha1)
    loader.load_blob(table, sha2)

    assert rows_in(pg_dsn, table) == 4
    with psycopg.connect(pg_dsn) as c, c.cursor() as cur:
        cur.execute(f'''SELECT semantic_sha256, prfprdoilnetmillsm3 FROM bronze."{table}"
                        WHERE prfinformationcarrier='TROLL' ORDER BY semantic_sha256''')
        vals = {sha: v for sha, v in cur.fetchall()}
    assert sorted(vals.values()) == ["1.5", "1.7"]     # both beliefs preserved


def test_additive_drift_adds_a_nullable_column(loader, pg_dsn):
    table, sha1 = seed(loader, BODY.encode())
    loader.load_blob(table, sha1)
    drifted = BODY.replace("prfPrdOilNetMillSm3", "prfPrdOilNetMillSm3,prfNewColumn") \
                  .replace("TROLL,2025,1.5", "TROLL,2025,1.5,x").replace("GRANE,2025,0.2", "GRANE,2025,0.2,y")
    _, sha2 = seed(loader, drifted.encode(), table=table)
    loader.load_blob(table, sha2)

    with psycopg.connect(pg_dsn) as c, c.cursor() as cur:
        cur.execute(f'SELECT prfnewcolumn FROM bronze."{table}" WHERE semantic_sha256=%s ORDER BY row_num', (sha1,))
        old = [r[0] for r in cur.fetchall()]
        cur.execute(f'SELECT prfnewcolumn FROM bronze."{table}" WHERE semantic_sha256=%s ORDER BY row_num', (sha2,))
        new = [r[0] for r in cur.fetchall()]
    assert old == [None, None]      # history keeps its shape
    assert new == ["x", "y"]


def test_missing_blob_is_a_loud_failure(loader):
    with pytest.raises(FileNotFoundError, match="not on disk"):
        loader.load_blob("b_nope", "f" * 64)


def test_ensure_database_is_race_safe(pg_dsn, monkeypatch):
    """Webserver and daemon boot simultaneously and both try to CREATE DATABASE.
    Losing that race must be a no-op, not a crash that kills the daemon."""
    import concurrent.futures as cf
    import os
    from ingest import bootstrap

    monkeypatch.setattr(bootstrap, "admin_dsn", lambda: pg_dsn.replace("dbname=warehouse", "dbname=postgres"))
    name = f"race_{os.getpid()}"
    try:
        with cf.ThreadPoolExecutor(max_workers=6) as ex:
            created = [f.result() for f in [ex.submit(bootstrap.ensure_database, name) for _ in range(6)]]
        assert sum(created) <= 1        # at most one creator, and nobody raised
        assert bootstrap.ensure_database(name) is False
    finally:
        with psycopg.connect(pg_dsn.replace("dbname=warehouse", "dbname=postgres"),
                             autocommit=True) as c, c.cursor() as cur:
            cur.execute(f'DROP DATABASE IF EXISTS "{name}"')
