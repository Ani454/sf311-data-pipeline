-- One typed row per 311 service request.
-- Source timestamps are SF local "floating" times, kept as timestamp without time zone.
CREATE SCHEMA IF NOT EXISTS staging;

DROP VIEW IF EXISTS staging.sf311_requests;
CREATE VIEW staging.sf311_requests AS
SELECT
    service_request_id,
    NULLIF(requested_datetime, '')::timestamp                AS requested_at,
    NULLIF(closed_date, '')::timestamp                       AS closed_at,
    NULLIF(updated_datetime, '')::timestamp                  AS updated_at,
    status_description                                       AS status,
    status_notes,
    agency_responsible,
    service_name,
    service_subtype,
    service_details,
    address,
    street,
    NULLIF(supervisor_district, '')::numeric::int            AS supervisor_district,
    COALESCE(NULLIF(analysis_neighborhood, ''), 'Unknown')   AS neighborhood,
    police_district,
    NULLIF(lat, '')::double precision                        AS latitude,
    NULLIF(long, '')::double precision                       AS longitude,
    source,
    CASE
        WHEN NULLIF(closed_date, '')::timestamp >= NULLIF(requested_datetime, '')::timestamp
        THEN EXTRACT(EPOCH FROM NULLIF(closed_date, '')::timestamp
                              - NULLIF(requested_datetime, '')::timestamp) / 3600.0
    END                                                      AS hours_to_close,
    NULLIF(data_loaded_at, '')::timestamp                    AS source_loaded_at
FROM raw.sf311;
