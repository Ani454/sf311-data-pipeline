"""Minimal Socrata (SODA) client: column selection, keyset paging, retries."""
from __future__ import annotations

import logging
import time
from datetime import datetime
from typing import Iterator

import requests

from pipeline import config
from pipeline.config import Dataset

log = logging.getLogger(__name__)

RETRY_STATUSES = {429, 500, 502, 503, 504}


class SocrataError(RuntimeError):
    pass


def _literal(ts: datetime | str) -> str:
    """Format a value as a SoQL floating-timestamp literal."""
    if isinstance(ts, datetime):
        ts = ts.replace(tzinfo=None, microsecond=0).isoformat()
    return f"'{ts}'"


def build_where(
    dataset: Dataset,
    loaded_from: datetime | str | None = None,
    loaded_to: datetime | str | None = None,
) -> str:
    """History floor plus an optional [loaded_from, loaded_to) window on data_loaded_at.

    Full load: no window. Incremental load: window from the Airflow data interval.
    Timestamps are SF local time, like the dataset's own floating timestamps.
    """
    clauses = [f"{dataset.history_field} >= {_literal(dataset.history_start)}"]
    if loaded_from is not None:
        clauses.append(f"{config.WATERMARK_FIELD} >= {_literal(loaded_from)}")
    if loaded_to is not None:
        clauses.append(f"{config.WATERMARK_FIELD} < {_literal(loaded_to)}")
    return " AND ".join(clauses)


class SocrataClient:
    def __init__(
        self,
        base_url: str = config.SOCRATA_BASE_URL,
        app_token: str | None = config.SOCRATA_APP_TOKEN,
        page_size: int = config.PAGE_SIZE,
        max_retries: int = 5,
        backoff_seconds: float = 2.0,
        timeout: float = 120.0,
        session: requests.Session | None = None,
    ):
        self.base_url = base_url.rstrip("/")
        self.page_size = page_size
        self.max_retries = max_retries
        self.backoff_seconds = backoff_seconds
        self.timeout = timeout
        self.session = session or requests.Session()
        if app_token:
            self.session.headers["X-App-Token"] = app_token

    def _get(self, dataset_id: str, params: dict) -> list[dict]:
        url = f"{self.base_url}/resource/{dataset_id}.json"
        for attempt in range(self.max_retries + 1):
            try:
                resp = self.session.get(url, params=params, timeout=self.timeout)
            except (requests.ConnectionError, requests.Timeout) as exc:
                reason, retry_after = repr(exc), None
            else:
                if resp.status_code == 200:
                    return resp.json()
                if resp.status_code not in RETRY_STATUSES:
                    raise SocrataError(
                        f"{dataset_id}: HTTP {resp.status_code}: {resp.text[:500]}"
                    )
                reason = f"HTTP {resp.status_code}"
                retry_after = resp.headers.get("Retry-After")

            if attempt == self.max_retries:
                raise SocrataError(f"{dataset_id}: gave up after {attempt + 1} tries ({reason})")
            wait = (
                float(retry_after)
                if retry_after and retry_after.isdigit()
                else self.backoff_seconds * 2**attempt
            )
            log.warning("%s: %s, retry %d in %.0fs", dataset_id, reason, attempt + 1, wait)
            time.sleep(wait)
        raise AssertionError("unreachable")

    def iter_pages(self, dataset: Dataset, where: str) -> Iterator[list[dict]]:
        """Yield pages of rows matching `where`, using keyset paging on the system :id.

        Each page asks for rows with :id greater than the last one seen, so every
        request costs the same and rows are never skipped or repeated mid-download.
        The :id key is removed from the rows before they are yielded.
        """
        select = ",".join((":id",) + dataset.columns)
        last_id: str | None = None
        while True:
            page_where = where if last_id is None else f"({where}) AND :id > '{last_id}'"
            rows = self._get(
                dataset.dataset_id,
                {
                    "$select": select,
                    "$where": page_where,
                    "$order": ":id",
                    "$limit": self.page_size,
                },
            )
            if not rows:
                return
            last_id = rows[-1][":id"]
            for row in rows:
                row.pop(":id", None)
            yield rows
            if len(rows) < self.page_size:
                return


if __name__ == "__main__":
    # Smoke test: python -m pipeline.socrata sf311 [page_size]
    import json
    import sys

    logging.basicConfig(level=logging.INFO)
    ds = config.DATASETS[sys.argv[1] if len(sys.argv) > 1 else "sf311"]
    client = SocrataClient(page_size=int(sys.argv[2]) if len(sys.argv) > 2 else 3)
    where = build_where(ds)
    print("where:", where)
    first = next(client.iter_pages(ds, where))
    print(f"{len(first)} rows; first row:")
    print(json.dumps(first[0], indent=2))
