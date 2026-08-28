"""HTTP layer. Knows nothing about storage, Postgres or Dagster.

Two ideas worth understanding before reading the code:

1. HTTP 200 is not success. This endpoint is an SQL Server Reporting Services
   report export; a bad table name or a server-side fault comes back as 200 with
   an HTML error page. `raise_for_status()` passes, you hash the error page, and
   the fetch log records a clean success containing garbage. So the payload is
   validated, not just the status line.

2. Schema drift is not a failed fetch. A hard failure (transport error, HTML
   body) yields no blob - there is nothing worth keeping. Drift yields a blob
   that IS kept, flagged, because the changed data is the evidence you want to
   inspect. Those two outcomes are separate fields, not one boolean.

Conditional GET is deliberately not attempted. Verified 2026-08-28: the server's
`Last-Modified` is the report RENDER time, not the data modification time (two
probes 4s apart returned 03:06:23 and 03:06:29), and `If-Modified-Since` returns
200 with the full body, never 304. Every fetch is a full download and content
hashing is the only way to detect change.
"""

from __future__ import annotations

import logging
import random
import time
from dataclasses import dataclass
from datetime import datetime, timezone

import httpx

from ingest.hashing import content_sha256, semantic_sha256
from ingest.registry import FetchDefaults, TableSpec

log = logging.getLogger(__name__)

# Worth another attempt: transient server/proxy states and explicit throttling.
# Everything else (404, 400, 403) is a bug in our request - retrying just adds
# load to a public regulator's server for no benefit.
RETRYABLE_STATUS = frozenset({408, 425, 429, 500, 502, 503, 504})
MAX_BACKOFF_S = 60.0
MIN_PLAUSIBLE_COLUMNS = 2


@dataclass(frozen=True)
class FetchResult:
    table_name: str
    url: str
    requested_at: datetime
    retrieved_at: datetime
    elapsed_ms: int
    attempts: int
    http_status: int | None
    ok: bool                             # transport fine AND payload is real CSV
    body: bytes | None                   # populated only when ok
    content_sha256: str | None           # exact bytes
    semantic_sha256: str | None          # data only; the blob identity
    header_columns: tuple[str, ...] | None
    drift: str | None                    # body good, but columns are not as pinned
    error: str | None


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _parse_header(body: bytes) -> tuple[str, ...]:
    # utf-8-sig, because this endpoint emits a BOM. Without it the first column
    # name is literally '﻿prfInformationCarrier' and every downstream lookup
    # by that name silently misses.
    first_line = body.split(b"\n", 1)[0]
    return tuple(c.strip() for c in first_line.decode("utf-8-sig").rstrip("\r").split(","))


class Fetcher:
    def __init__(self, defaults: FetchDefaults, client: httpx.Client | None = None) -> None:
        self._d = defaults
        self._own_client = client is None
        self._client = client or httpx.Client(
            timeout=httpx.Timeout(defaults.timeout_s, connect=defaults.connect_timeout_s),
            headers={"User-Agent": defaults.user_agent, "Accept": "text/csv, */*"},
            follow_redirects=True,
        )
        self._last_request_monotonic: float | None = None

    def __enter__(self) -> "Fetcher":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        if self._own_client:
            self._client.close()

    def _respect_rate_limit(self) -> None:
        if self._last_request_monotonic is None:
            return
        wait = self._d.min_interval_s - (time.monotonic() - self._last_request_monotonic)
        if wait > 0:
            time.sleep(wait)

    def _backoff(self, attempt: int, retry_after: str | None) -> float:
        if retry_after:
            try:
                return min(float(retry_after), MAX_BACKOFF_S)
            except ValueError:
                pass  # Retry-After may be an HTTP-date; fall through to exponential
        # Jitter matters even with a single client: without it, a retry storm from
        # a restarted container hits the origin in lockstep.
        return min(self._d.backoff_base_s * (2 ** (attempt - 1)) + random.random(), MAX_BACKOFF_S)

    def _validate(
        self, body: bytes, content_type: str, spec: TableSpec
    ) -> tuple[tuple[str, ...] | None, str | None, str | None]:
        """-> (header_columns, hard_error, drift)."""
        if not body.strip():
            return None, "empty body", None
        if "html" in content_type.lower() or body.lstrip()[:1] == b"<":
            return None, f"expected CSV, got markup (content-type={content_type!r})", None

        try:
            cols = _parse_header(body)
        except UnicodeDecodeError as exc:
            return None, f"header is not valid UTF-8: {exc}", None

        if len(cols) < MIN_PLAUSIBLE_COLUMNS or any(not c for c in cols):
            return None, f"implausible header: {cols!r}", None

        drift = None
        if spec.expected_columns and cols != spec.expected_columns:
            missing = [c for c in spec.expected_columns if c not in cols]
            added = [c for c in cols if c not in spec.expected_columns]
            drift = (
                f"schema drift vs pinned contract: missing={missing} added={added} "
                f"reordered={not missing and not added}"
            )
        return cols, None, drift

    def fetch(self, spec: TableSpec) -> FetchResult:
        requested_at = _now()
        started = time.monotonic()
        last_status: int | None = None
        last_error = "no attempt made"

        for attempt in range(1, self._d.max_retries + 1):
            self._respect_rate_limit()
            try:
                resp = self._client.get(spec.url)
                self._last_request_monotonic = time.monotonic()
            except httpx.HTTPError as exc:
                last_status, last_error = None, f"{type(exc).__name__}: {exc}"
                self._last_request_monotonic = time.monotonic()
                log.warning("%s attempt %d/%d failed: %s", spec.name, attempt, self._d.max_retries, last_error)
                if attempt < self._d.max_retries:
                    time.sleep(self._backoff(attempt, None))
                continue

            last_status = resp.status_code
            if resp.status_code in RETRYABLE_STATUS:
                last_error = f"HTTP {resp.status_code}"
                log.warning("%s attempt %d/%d: %s", spec.name, attempt, self._d.max_retries, last_error)
                if attempt < self._d.max_retries:
                    time.sleep(self._backoff(attempt, resp.headers.get("Retry-After")))
                continue

            if resp.status_code != 200:
                # Non-retryable: our request is wrong. Fail now rather than
                # hammering a public server four more times.
                return self._result(spec, requested_at, started, attempt, resp.status_code,
                                    error=f"HTTP {resp.status_code}")

            cols, hard_error, drift = self._validate(resp.content, resp.headers.get("content-type", ""), spec)
            if hard_error:
                return self._result(spec, requested_at, started, attempt, resp.status_code, error=hard_error)

            return self._result(
                spec, requested_at, started, attempt, resp.status_code,
                body=resp.content, header_columns=cols, drift=drift,
                content_sha=content_sha256(resp.content),
                semantic_sha=semantic_sha256(resp.content, self._d.volatile_columns),
            )

        return self._result(spec, requested_at, started, self._d.max_retries, last_status,
                            error=f"exhausted {self._d.max_retries} attempts; last: {last_error}")

    def _result(self, spec, requested_at, started, attempts, status, *,
                body=None, header_columns=None, drift=None, error=None,
                content_sha=None, semantic_sha=None) -> FetchResult:
        return FetchResult(
            table_name=spec.name,
            url=spec.url,
            requested_at=requested_at,
            retrieved_at=_now(),
            elapsed_ms=int((time.monotonic() - started) * 1000),
            attempts=attempts,
            http_status=status,
            ok=error is None,
            body=body,
            content_sha256=content_sha,
            semantic_sha256=semantic_sha,
            header_columns=header_columns,
            drift=drift,
            error=error or drift,
        )
