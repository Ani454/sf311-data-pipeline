"""Load Socrata pages into raw.<dataset> tables in Postgres, upserting on the business key."""
from __future__ import annotations

import logging
from datetime import datetime
from zoneinfo import ZoneInfo

from psycopg2 import sql
from psycopg2.extras import execute_values

from pipeline.config import Dataset
from pipeline.socrata import SocrataClient, build_where

log = logging.getLogger(__name__)

RAW_SCHEMA = "raw"
SOURCE_TZ = ZoneInfo("America/Los_Angeles")  # data_loaded_at is SF local time


def raw_table(dataset: Dataset) -> sql.Identifier:
    return sql.Identifier(RAW_SCHEMA, dataset.name)


def ensure_raw_table(conn, dataset: Dataset) -> None:
    """Create raw.<name>: every source column as text, keyed on the business id.

    Raw keeps the API's strings untouched; typing happens in the staging views.
    """
    cols = [
        sql.SQL("{} text{}").format(
            sql.Identifier(c),
            sql.SQL(" PRIMARY KEY") if c == dataset.id_field else sql.SQL(""),
        )
        for c in dataset.columns
    ]
    cols.append(sql.SQL("_ingested_at timestamptz NOT NULL DEFAULT now()"))
    with conn.cursor() as cur:
        # The DAG loads datasets in parallel, and concurrent CREATE ... IF NOT EXISTS
        # can still collide in the catalog; serialize it (lock held until commit).
        cur.execute("SELECT pg_advisory_xact_lock(hashtext('pipeline.ensure_raw_table'))")
        cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(RAW_SCHEMA)))
        cur.execute(
            sql.SQL("CREATE TABLE IF NOT EXISTS {} ({})").format(
                raw_table(dataset), sql.SQL(", ").join(cols)
            )
        )


def is_empty(conn, dataset: Dataset) -> bool:
    with conn.cursor() as cur:
        cur.execute(sql.SQL("SELECT NOT EXISTS (SELECT 1 FROM {})").format(raw_table(dataset)))
        return cur.fetchone()[0]


def plan_window(
    interval_start: datetime | None,
    interval_end: datetime | None,
    *,
    full_refresh: bool,
    table_empty: bool,
) -> tuple[datetime | None, datetime | None]:
    """Pick the data_loaded_at window for a run, as SF-local naive datetimes.

    A full load (no window) runs when asked, when the raw table is empty, or when
    there is no data interval. Otherwise the window is the run's data interval,
    converted from its own (aware) time zone to SF local time.
    """
    if full_refresh or table_empty or interval_start is None or interval_end is None:
        return None, None
    return tuple(
        ts.astimezone(SOURCE_TZ).replace(tzinfo=None) for ts in (interval_start, interval_end)
    )


def upsert_rows(conn, dataset: Dataset, rows: list[dict]) -> int:
    """Insert rows, replacing any existing row with the same id. Returns rows written."""
    if not rows:
        return 0
    # A page can't hold the same id twice, but guard anyway: ON CONFLICT
    # fails if one statement touches a key twice. Last one wins.
    by_id = {r[dataset.id_field]: r for r in rows if r.get(dataset.id_field)}
    values = [tuple(r.get(c) for c in dataset.columns) for r in by_id.values()]

    col_ids = sql.SQL(", ").join(map(sql.Identifier, dataset.columns))
    updates = sql.SQL(", ").join(
        sql.SQL("{0} = EXCLUDED.{0}").format(sql.Identifier(c))
        for c in dataset.columns
        if c != dataset.id_field
    )
    stmt = sql.SQL(
        "INSERT INTO {table} ({cols}) VALUES %s "
        "ON CONFLICT ({key}) DO UPDATE SET {updates}, _ingested_at = now()"
    ).format(
        table=raw_table(dataset),
        cols=col_ids,
        key=sql.Identifier(dataset.id_field),
        updates=updates,
    )
    with conn.cursor() as cur:
        execute_values(cur, stmt.as_string(cur), values, page_size=5000)
    return len(values)


def load(
    conn,
    dataset: Dataset,
    loaded_from: datetime | None = None,
    loaded_to: datetime | None = None,
    client: SocrataClient | None = None,
) -> int:
    """Fetch rows for the window (or everything since the history floor) and upsert them.

    Each page is committed on its own, so a failed run keeps what it already
    loaded; rerunning is safe because writes are upserts.
    """
    client = client or SocrataClient()
    ensure_raw_table(conn, dataset)
    conn.commit()

    where = build_where(dataset, loaded_from, loaded_to)
    log.info("%s: loading where %s", dataset.name, where)
    total = 0
    for page in client.iter_pages(dataset, where):
        total += upsert_rows(conn, dataset, page)
        conn.commit()
        log.info("%s: %d rows so far", dataset.name, total)
    log.info("%s: done, %d rows upserted", dataset.name, total)
    return total

