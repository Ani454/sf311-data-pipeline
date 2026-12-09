from datetime import datetime

from pipeline.config import SF311
from pipeline.load import ensure_raw_table, is_empty, load, upsert_rows


class FakeClient:
    def __init__(self, pages):
        self.pages = pages
        self.wheres = []

    def iter_pages(self, dataset, where):
        self.wheres.append(where)
        yield from self.pages


def req(id_, status="Open", **extra):
    return {"service_request_id": id_, "status_description": status, **extra}


def fetch(pg, query):
    with pg.cursor() as cur:
        cur.execute(query)
        return cur.fetchall()


def test_load_creates_table_and_inserts_all_pages(pg):
    client = FakeClient([[req("1"), req("2")], [req("3")]])
    assert load(pg, SF311, client=client) == 3
    assert fetch(pg, "SELECT service_request_id FROM raw.sf311 ORDER BY 1") == [("1",), ("2",), ("3",)]
    assert client.wheres == ["requested_datetime >= '2025-01-01'"]


def test_reload_updates_existing_rows_instead_of_duplicating(pg):
    load(pg, SF311, client=FakeClient([[req("1"), req("2")]]))
    load(pg, SF311, client=FakeClient([[req("2", status="Closed", closed_date="2026-01-02T00:00:00.000")]]))
    assert fetch(pg, "SELECT service_request_id, status_description, closed_date FROM raw.sf311 ORDER BY 1") == [
        ("1", "Open", None),
        ("2", "Closed", "2026-01-02T00:00:00.000"),
    ]


def test_incremental_window_is_passed_to_the_api(pg):
    client = FakeClient([])
    load(pg, SF311, datetime(2026, 12, 7, 6), datetime(2026, 12, 8, 6), client=client)
    assert client.wheres[0].endswith(
        "data_loaded_at >= '2026-12-07T06:00:00' AND data_loaded_at < '2026-12-08T06:00:00'"
    )


def test_duplicate_ids_in_one_page_keep_the_last(pg):
    ensure_raw_table(pg, SF311)
    assert upsert_rows(pg, SF311, [req("1", "Open"), req("1", "Closed"), {"status_description": "no id"}]) == 1
    assert fetch(pg, "SELECT status_description FROM raw.sf311") == [("Closed",)]


def test_is_empty(pg):
    ensure_raw_table(pg, SF311)
    assert is_empty(pg, SF311)
    upsert_rows(pg, SF311, [req("1")])
    assert not is_empty(pg, SF311)
