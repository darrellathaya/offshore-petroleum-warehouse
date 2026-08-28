import httpx
import pytest

from ingest.fetcher import Fetcher
from ingest.registry import TableSpec
from tests.conftest import CSV_OK, PINNED

URL = "https://example.invalid/x"


def spec(pinned=PINNED):
    return TableSpec(name="t", url=URL, cadence="daily", expected_columns=pinned)


def client_returning(*responses):
    seq = list(responses)
    def handler(request):
        return seq.pop(0) if len(seq) > 1 else seq[0]
    return httpx.Client(transport=httpx.MockTransport(handler))


def csv_response(text=CSV_OK, status=200):
    return httpx.Response(status, text=text, headers={"content-type": "text/csv; charset=utf-8"})


def test_happy_path_strips_bom(defaults):
    with Fetcher(defaults, client_returning(csv_response())) as f:
        r = f.fetch(spec())
    assert r.ok and r.drift is None and r.attempts == 1
    assert r.header_columns == PINNED          # BOM stripped, else '﻿prfInformationCarrier'
    assert r.body.startswith("﻿".encode())


def test_html_error_page_with_status_200_is_a_failure(defaults):
    # SSRS returns 200 with markup on a fault. raise_for_status() would pass.
    html = httpx.Response(200, text="<html><body>Report error</body></html>",
                          headers={"content-type": "text/html"})
    with Fetcher(defaults, client_returning(html)) as f:
        r = f.fetch(spec())
    assert not r.ok and r.body is None
    assert "markup" in r.error


def test_schema_drift_keeps_the_body(defaults):
    drifted = CSV_OK.replace("prfMonth", "prfMonthNo")
    with Fetcher(defaults, client_returning(csv_response(drifted))) as f:
        r = f.fetch(spec())
    assert r.ok                                  # transport + payload fine
    assert r.drift and "prfMonth" in r.drift     # ...but the contract changed
    assert r.body is not None                    # drifted data is evidence: keep it


def test_retries_then_succeeds(defaults):
    with Fetcher(defaults, client_returning(httpx.Response(503), csv_response())) as f:
        r = f.fetch(spec())
    assert r.ok and r.attempts == 2


def test_does_not_retry_client_errors(defaults):
    with Fetcher(defaults, client_returning(httpx.Response(404))) as f:
        r = f.fetch(spec())
    assert not r.ok and r.attempts == 1 and "404" in r.error


def test_exhausts_retries_on_persistent_5xx(defaults):
    with Fetcher(defaults, client_returning(httpx.Response(503))) as f:
        r = f.fetch(spec())
    assert not r.ok and r.attempts == defaults.max_retries
    assert "exhausted" in r.error


def test_transport_error_is_recorded_not_raised(defaults):
    def boom(request):
        raise httpx.ConnectError("no route to host")
    with Fetcher(defaults, httpx.Client(transport=httpx.MockTransport(boom))) as f:
        r = f.fetch(spec())
    assert not r.ok and r.http_status is None and "ConnectError" in r.error


def test_empty_body_rejected(defaults):
    with Fetcher(defaults, client_returning(csv_response(""))) as f:
        r = f.fetch(spec())
    assert not r.ok and "empty" in r.error
