import os

import pytest

psycopg2 = pytest.importorskip("psycopg2")

ADMIN_DSN = os.getenv("TEST_PG_ADMIN_DSN", "postgresql://airflow:airflow@postgres:5432/airflow")
TEST_DB = "sf_issues_test"


@pytest.fixture
def pg():
    """A connection to a fresh, empty sf_issues_test database (needs the compose Postgres)."""
    try:
        admin = psycopg2.connect(ADMIN_DSN, connect_timeout=3)
    except psycopg2.OperationalError:
        pytest.skip("Postgres not reachable; run tests inside the Airflow container")
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute(f"DROP DATABASE IF EXISTS {TEST_DB} WITH (FORCE)")
        cur.execute(f"CREATE DATABASE {TEST_DB}")
    conn = psycopg2.connect(ADMIN_DSN.rsplit("/", 1)[0] + "/" + TEST_DB)
    try:
        yield conn
    finally:
        conn.close()
        with admin.cursor() as cur:
            cur.execute(f"DROP DATABASE IF EXISTS {TEST_DB} WITH (FORCE)")
        admin.close()
