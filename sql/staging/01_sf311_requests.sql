-- One typed row per 311 service request.
-- Source timestamps are SF local "floating" times, kept as timestamp without time zone.
CREATE SCHEMA IF NOT EXISTS staging;

DROP VIEW IF EXISTS staging.sf311_requests;
CREATE VIEW staging.sf311_requests AS
WITH typed AS (
    SELECT
        r.*,
        NULLIF(requested_datetime, '')::timestamp  AS requested_ts,
        NULLIF(closed_date, '')::timestamp         AS closed_ts,
        NULLIF(data_loaded_at, '')::timestamp      AS loaded_ts
    FROM raw.sf311 r
)
SELECT
    service_request_id,
    requested_ts                                             AS requested_at,
    -- The source has close dates before the request was opened, an 1899
    -- placeholder, and dates after the row was published. Keep a close date
    -- only if it falls between the request and publication; flag the rest.
    CASE WHEN closed_ts BETWEEN requested_ts AND loaded_ts THEN closed_ts END AS closed_at,
    (closed_ts IS NOT NULL
        AND closed_ts NOT BETWEEN requested_ts AND loaded_ts)   AS has_invalid_close_date,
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
    CASE WHEN closed_ts BETWEEN requested_ts AND loaded_ts
         THEN EXTRACT(EPOCH FROM closed_ts - requested_ts) / 3600.0
    END                                                      AS hours_to_close,
    loaded_ts                                                AS source_loaded_at
FROM typed;
