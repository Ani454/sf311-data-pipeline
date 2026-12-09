"""Build the staging views and mart tables by running the SQL files in sql/."""
from __future__ import annotations

import logging
from pathlib import Path

log = logging.getLogger(__name__)

SQL_DIR = Path(__file__).resolve().parent.parent / "sql"
LAYERS = ("staging", "mart")


def sql_files(layer: str) -> list[Path]:
    return sorted((SQL_DIR / layer).glob("*.sql"))


def build(conn, layers: tuple[str, ...] = LAYERS) -> None:
    """Run every layer's files in name order, in one transaction.

    Readers keep seeing the previous marts until the whole rebuild commits;
    if any file fails, nothing changes.
    """
    files = {layer: sql_files(layer) for layer in layers}
    missing = [layer for layer, paths in files.items() if not paths]
    if missing:
        raise FileNotFoundError(f"no .sql files for {missing} under {SQL_DIR}")
    try:
        with conn.cursor() as cur:
            for layer in layers:
                for path in files[layer]:
                    log.info("running %s/%s", layer, path.name)
                    cur.execute(path.read_text())
        conn.commit()
    except Exception:
        conn.rollback()
        raise
