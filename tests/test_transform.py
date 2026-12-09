from pipeline.config import SF311, SFPD
from pipeline.load import ensure_raw_table, upsert_rows
from pipeline.transform import build


def fetch(pg, query):
    with pg.cursor() as cur:
        cur.execute(query)
        return cur.fetchall()


def seed(pg):
    for ds in (SF311, SFPD):
        ensure_raw_table(pg, ds)
    upsert_rows(pg, SF311, [
        {"service_request_id": "1", "requested_datetime": "2026-12-01T08:00:00.000",
         "closed_date": "2026-12-01T10:00:00.000", "status_description": "Closed",
         "service_name": "Graffiti", "analysis_neighborhood": "Mission", "supervisor_district": "9.0",
         "data_loaded_at": "2026-12-03T03:00:00.000"},
        {"service_request_id": "2", "requested_datetime": "2026-12-01T09:00:00.000",
         "closed_date": "2026-12-02T09:00:00.000", "status_description": "Closed",
         "service_name": "Graffiti", "analysis_neighborhood": "Mission",
         "data_loaded_at": "2026-12-03T03:00:00.000"},
        {"service_request_id": "3", "requested_datetime": "2026-12-02T09:00:00.000",
         "status_description": "Open", "service_name": "Encampments"},
        # close date before the request was opened: kept out of closed counts
        {"service_request_id": "4", "requested_datetime": "2026-12-01T09:00:00.000",
         "closed_date": "1899-12-31T23:07:00.000", "status_description": "Closed",
         "service_name": "Graffiti", "analysis_neighborhood": "Mission",
         "data_loaded_at": "2026-12-03T03:00:00.000"},
    ])
    upsert_rows(pg, SFPD, [
        # incident 10 appears twice (two incident codes): counted once
        {"row_id": "a", "incident_id": "10", "incident_datetime": "2026-12-01T01:00:00.000",
         "report_datetime": "2026-12-01T02:00:00.000", "analysis_neighborhood": "Mission",
         "incident_category": "Larceny Theft"},
        {"row_id": "b", "incident_id": "10", "incident_datetime": "2026-12-01T01:00:00.000",
         "report_datetime": "2026-12-03T02:00:00.000", "analysis_neighborhood": "Mission",
         "incident_category": "Vandalism"},
        {"row_id": "c", "incident_id": "11", "incident_datetime": "2026-12-02T01:00:00.000",
         "analysis_neighborhood": "Mission", "filed_online": "true"},
    ])
    pg.commit()


def test_staging_types_and_dedup(pg):
    seed(pg)
    build(pg)
    assert fetch(pg, "SELECT service_request_id, supervisor_district, hours_to_close, neighborhood, "
                     "closed_at IS NULL, has_invalid_close_date FROM staging.sf311_requests ORDER BY 1") == [
        ("1", 9, 2.0, "Mission", False, False),
        ("2", None, 24.0, "Mission", False, False),
        ("3", None, None, "Unknown", True, False),
        ("4", None, None, "Mission", True, True),
    ]
    assert fetch(pg, "SELECT incident_id, incident_category, filed_online "
                     "FROM staging.sfpd_incidents ORDER BY 1") == [
        ("10", "Vandalism", False), ("11", None, True),
    ]


def test_neighborhood_daily(pg):
    seed(pg)
    build(pg)
    rows = fetch(pg, "SELECT day::text, neighborhood, requests_opened, requests_closed, "
                     "median_hours_to_close, sfpd_incidents FROM mart.neighborhood_daily ORDER BY 1, 2")
    assert rows == [
        ("2026-12-01", "Mission", 3, 1, 13.0, 1),
        ("2026-12-02", "Mission", 0, 1, None, 1),
        ("2026-12-02", "Unknown", 1, 0, None, 0),
    ]


def test_service_daily_and_rebuild_is_repeatable(pg):
    seed(pg)
    build(pg)
    build(pg)  # second run drops and recreates cleanly
    assert fetch(pg, "SELECT day::text, service_name, requests_opened, still_open, median_hours_to_close "
                     "FROM mart.sf311_service_daily ORDER BY 1, 2") == [
        ("2026-12-01", "Graffiti", 3, 0, 13.0),
        ("2026-12-02", "Encampments", 1, 1, None),
    ]
