"""Daily SF 311 + SFPD pipeline: Socrata -> raw (upsert) -> staging views -> mart tables.

Each run loads rows the publisher (re)wrote during the run's data interval,
using Socrata's data_loaded_at. The first run (empty raw table) or a manual run
with full_refresh=true loads everything since the history floor instead.
The publisher refreshes both datasets around 03:00-04:00 SF time, so runs
fire at 06:00 SF time, covering the 24 hours before.
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import Connection, Param, dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

CONN_ID = "sf_issues_db"


def warehouse_conn():
    """A psycopg2 connection to the warehouse.

    Not PostgresHook.get_conn(): recent Postgres providers return a psycopg 3
    connection, and the pipeline code is written for psycopg2.
    """
    import psycopg2

    c = Connection.get(CONN_ID)
    return psycopg2.connect(
        host=c.host, port=c.port or 5432, dbname=c.schema, user=c.login, password=c.password
    )


@dag(
    dag_id="sf_issues",
    schedule=CronDataIntervalTimetable("0 6 * * *", timezone="America/Los_Angeles"),
    start_date=pendulum.datetime(2026, 12, 1, tz="America/Los_Angeles"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    params={
        "full_refresh": Param(False, type="boolean", description="Reload all history instead of one interval"),
    },
    tags=["sf311", "sfpd"],
    doc_md=__doc__,
)
def sf_issues():
    @task(execution_timeout=timedelta(hours=2))
    def load_dataset(name: str, params=None, data_interval_start=None, data_interval_end=None):
        from pipeline import load
        from pipeline.config import DATASETS

        dataset = DATASETS[name]
        conn = warehouse_conn()
        try:
            load.ensure_raw_table(conn, dataset)
            conn.commit()
            loaded_from, loaded_to = load.plan_window(
                data_interval_start,
                data_interval_end,
                full_refresh=bool(params and params.get("full_refresh")),
                table_empty=load.is_empty(conn, dataset),
            )
            return load.load(conn, dataset, loaded_from, loaded_to)
        finally:
            conn.close()

    @task
    def build_marts():
        from pipeline import transform

        conn = warehouse_conn()
        try:
            transform.build(conn)
        finally:
            conn.close()

    loads = [load_dataset.override(task_id=f"load_{name}")(name) for name in ("sf311", "sfpd")]
    loads >> build_marts()


sf_issues()
