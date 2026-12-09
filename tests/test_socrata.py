from datetime import datetime

import pytest
import requests

from pipeline.config import SF311
from pipeline.socrata import SocrataClient, SocrataError, build_where


class FakeResponse:
    def __init__(self, status_code=200, payload=None, headers=None):
        self.status_code = status_code
        self._payload = payload or []
        self.headers = headers or {}
        self.text = str(payload)

    def json(self):
        return self._payload


class FakeSession:
    """Returns queued responses (or raises queued exceptions) and records each call's params."""

    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []
        self.headers = {}

    def get(self, url, params=None, timeout=None):
        self.calls.append(params)
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def rows(*ids):
    return [{":id": i, "service_request_id": i.upper()} for i in ids]


def client(session, **kw):
    kw.setdefault("page_size", 2)
    return SocrataClient(session=session, backoff_seconds=0, **kw)


# --- build_where ---------------------------------------------------------------

def test_where_full_load_has_only_history_floor():
    assert build_where(SF311) == "requested_datetime >= '2025-01-01'"


def test_where_incremental_adds_half_open_window():
    where = build_where(SF311, datetime(2026, 12, 7, 22), datetime(2026, 12, 8, 23, 59, 59, 123))
    assert where == (
        "requested_datetime >= '2025-01-01'"
        " AND data_loaded_at >= '2026-12-07T22:00:00'"
        " AND data_loaded_at < '2026-12-08T23:59:59'"
    )


# --- paging ----------------------------------------------------------------------

def test_keyset_paging_walks_all_pages_and_strips_id():
    session = FakeSession([FakeResponse(payload=rows("a", "b")), FakeResponse(payload=rows("c"))])
    pages = list(client(session).iter_pages(SF311, "x = 1"))

    assert [[r["service_request_id"] for r in p] for p in pages] == [["A", "B"], ["C"]]
    assert all(":id" not in r for p in pages for r in p)
    # first page: plain filter; second page: continues after the last :id seen
    assert session.calls[0]["$where"] == "x = 1"
    assert session.calls[1]["$where"] == "(x = 1) AND :id > 'b'"
    assert session.calls[0]["$order"] == ":id"
    assert session.calls[0]["$select"].startswith(":id,service_request_id,")


def test_full_last_page_triggers_one_more_request_that_ends_on_empty():
    session = FakeSession([FakeResponse(payload=rows("a", "b")), FakeResponse(payload=[])])
    pages = list(client(session).iter_pages(SF311, "x = 1"))
    assert len(pages) == 1 and len(session.calls) == 2


# --- retries ---------------------------------------------------------------------

def test_retries_on_429_5xx_and_network_errors():
    session = FakeSession([
        FakeResponse(429, headers={"Retry-After": "0"}),
        FakeResponse(503),
        requests.ConnectionError("reset"),
        FakeResponse(payload=rows("a")),
    ])
    pages = list(client(session).iter_pages(SF311, "x = 1"))
    assert len(pages) == 1 and len(session.calls) == 4


def test_gives_up_after_max_retries():
    session = FakeSession([FakeResponse(500)] * 3)
    with pytest.raises(SocrataError, match="gave up after 3 tries"):
        list(client(session, max_retries=2).iter_pages(SF311, "x = 1"))


def test_bad_request_fails_fast_without_retry():
    session = FakeSession([FakeResponse(400, payload={"message": "bad query"})])
    with pytest.raises(SocrataError, match="HTTP 400"):
        list(client(session).iter_pages(SF311, "x = 1"))
    assert len(session.calls) == 1


def test_app_token_is_sent_as_header():
    session = FakeSession([])
    SocrataClient(session=session, app_token="tok")
    assert session.headers["X-App-Token"] == "tok"
