"""A fake Sokkeldirektoratet FactPages endpoint.

Serves the same URL shape as the real one, so the ENTIRE real pipeline runs
against it unmodified - fetcher, retries, payload validation, both drift layers,
content vs semantic hashing, bronze load. Nothing is stubbed. Point
`sources.sim.yml` at it and everything downstream believes it is talking to
Sodir.

Rejected alternative: writing synthetic blobs and fetch_events straight into the
store. Faster, but it tests nothing - it would bypass every component the
simulation is supposed to exercise, and it would put fabricated rows in a ledger
whose entire value is being trustworthy.

Control plane (never touched by the pipeline):
    POST /control/advance?days=N   advance the virtual clock, mutating state
    POST /control/fault?mode=M     arm a fault for the NEXT request of each table
    POST /control/reset            reseed from the real blobs, day 0
    GET  /control/state            virtual date, day index, row counts

Faults, each mapping to a failure this source can really produce:
    outage    503 -> exercises retry/backoff
    html      200 with an HTML error page  (SSRS does this on a fault)
    truncate  200 with 300 rows            (what Top100=false being lost looks like)
    drift     200 with a renamed column    (upstream schema change)
"""

from __future__ import annotations

import csv
import io
import json
import logging
import os
import threading
from datetime import date, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlparse

from simulator.mutations import Table, advance

log = logging.getLogger("simulator")

SEED_DIR = Path(os.environ.get("SIM_SEED_DIR", "/app/raw"))
START_DATE = date.fromisoformat(os.environ.get("SIM_START_DATE", "2026-08-28"))
SEED = int(os.environ.get("SIM_SEED", "20260828"))
HTML_ERROR = (
    "<html><head><title>Reporting Services Error</title></head>"
    "<body><h2>An error has occurred during report processing.</h2></body></html>"
)


class World:
    """Mutable virtual state. Guarded by a lock: the fetcher is sequential, but
    the control plane can be driven concurrently."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.tables: dict[str, Table] = {}
        self.day = 0
        self.today = START_DATE
        self.faults: dict[str, str] = {}
        self.history: list[dict] = []
        self.reset()

    def reset(self) -> None:
        seed_dir = Path(os.environ.get("SIM_SEED_DIR", SEED_DIR))
        if not seed_dir.is_dir():
            raise FileNotFoundError(
                f"simulator seed directory {seed_dir} does not exist - run a real "
                f"fetch first, the simulation is seeded from actual retrieved data")
        with self._lock:
            self.tables = {}
            for tdir in sorted(seed_dir.iterdir()):
                blobs = sorted(tdir.glob("*.csv")) if tdir.is_dir() else []
                if not blobs:
                    continue
                raw = blobs[0].read_bytes()
                text = raw.decode("utf-8-sig")
                rows = list(csv.reader(io.StringIO(text, newline="")))
                self.tables[tdir.name] = Table(
                    name=tdir.name, header=rows[0],
                    rows=[r for r in rows[1:] if any(c.strip() for c in r)],
                    crlf=b"\r\n" in raw[:4096], bom=raw.startswith(b"\xef\xbb\xbf"),
                )
            self.day, self.today, self.faults, self.history = 0, START_DATE, {}, []
        log.info("seeded %d tables from %s", len(self.tables), seed_dir)

    def advance(self, days: int) -> list[dict]:
        out = []
        for _ in range(days):
            with self._lock:
                self.day += 1
                self.today += timedelta(days=1)
                notes = advance(self.tables, self.today, SEED, self.day)
                entry = {"day": self.day, "date": self.today.isoformat(), "changes": notes}
            self.history.append(entry)
            out.append(entry)
        return out

    def render(self, table: str) -> bytes:
        with self._lock:
            t = self.tables[table]
            header, rows = list(t.header), [list(r) for r in t.rows]
            fault = self.faults.pop(table, None)
        if fault == "truncate":
            rows = rows[:300]
        elif fault == "drift":
            header = [c + "Renamed" if i == len(header) - 2 else c for i, c in enumerate(header)]
        buf = io.StringIO(newline="")
        w = csv.writer(buf, lineterminator="\r\n" if t.crlf else "\n")
        w.writerow(header)
        w.writerows(rows)
        body = buf.getvalue().encode("utf-8")
        return (b"\xef\xbb\xbf" + body) if t.bom else body


_WORLD: World | None = None
_WORLD_LOCK = threading.Lock()


def get_world() -> World:
    """Lazy singleton: importing this module must not require the seed data to
    exist, or the test suite cannot import it without a populated volume."""
    global _WORLD
    with _WORLD_LOCK:
        if _WORLD is None:
            _WORLD = World()
    return _WORLD


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args) -> None:
        log.debug(fmt, *args)

    def _send(self, status: int, body: bytes, ctype: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        # Mirrors the real server: Last-Modified is the RENDER time, not the data
        # time, which is why conditional GET is useless against FactPages.
        self.send_header("Last-Modified", self.date_time_string())
        self.end_headers()
        self.wfile.write(body)

    def _json(self, obj) -> None:
        self._send(200, json.dumps(obj, indent=2).encode(), "application/json")

    def _table_from(self, path_qs: str) -> str | None:
        # Real shape: /public?/Factpages/external/tableview/<TABLE>&rs:Command=...
        for part in unquote(path_qs).split("&"):
            if "/tableview/" in part:
                return part.rsplit("/tableview/", 1)[1]
        return None

    def do_POST(self) -> None:
        u = urlparse(self.path)
        q = parse_qs(u.query)
        if u.path == "/control/advance":
            self._json(get_world().advance(int(q.get("days", ["1"])[0])))
        elif u.path == "/control/fault":
            mode = q.get("mode", ["outage"])[0]
            tables = q.get("table", list(get_world().tables))
            with get_world()._lock:
                for t in tables:
                    get_world().faults[t] = mode
            self._json({"armed": mode, "tables": tables})
        elif u.path == "/control/reset":
            get_world().reset()
            self._json({"reset": True, "date": get_world().today.isoformat()})
        else:
            self._send(404, b"no", "text/plain")

    def do_GET(self) -> None:
        u = urlparse(self.path)
        if u.path == "/control/state":
            self._json({
                "day": get_world().day, "date": get_world().today.isoformat(),
                "tables": {n: len(t.rows) for n, t in get_world().tables.items()},
                "armed_faults": dict(get_world().faults),
                "history": get_world().history[-10:],
            })
            return

        table = self._table_from(u.query)
        if table is None or table not in get_world().tables:
            self._send(404, b"unknown table", "text/plain")
            return

        with get_world()._lock:
            fault = get_world().faults.get(table)
        if fault == "outage":
            with get_world()._lock:
                get_world().faults.pop(table, None)
            self._send(503, b"upstream unavailable", "text/plain")
            return
        if fault == "html":
            with get_world()._lock:
                get_world().faults.pop(table, None)
            self._send(200, HTML_ERROR.encode(), "text/html; charset=utf-8")
            return

        self._send(200, get_world().render(table), "text/csv; charset=utf-8")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)-7s simulator: %(message)s")
    port = int(os.environ.get("SIM_PORT", "8080"))
    log.info("fake FactPages on :%d, virtual date %s", port, get_world().today)
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()


if __name__ == "__main__":
    main()
