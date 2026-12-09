-- One typed row per SFPD incident.
-- The source has one row per incident *code*, so an incident can appear several
-- times (and again in supplement reports). Keep the most recently reported row.
CREATE SCHEMA IF NOT EXISTS staging;

DROP VIEW IF EXISTS staging.sfpd_incidents;
CREATE VIEW staging.sfpd_incidents AS
SELECT DISTINCT ON (incident_id)
    incident_id,
    incident_number,
    cad_number,
    NULLIF(incident_datetime, '')::timestamp                 AS incident_at,
    NULLIF(report_datetime, '')::timestamp                   AS reported_at,
    report_type_description                                  AS report_type,
    COALESCE(filed_online = 'true', false)                   AS filed_online,  -- omitted by the API when false
    incident_category,
    incident_subcategory,
    incident_description,
    resolution,
    intersection,
    police_district,
    COALESCE(NULLIF(analysis_neighborhood, ''), 'Unknown')   AS neighborhood,
    NULLIF(supervisor_district, '')::numeric::int            AS supervisor_district,
    NULLIF(latitude, '')::double precision                   AS latitude,
    NULLIF(longitude, '')::double precision                  AS longitude,
    NULLIF(data_loaded_at, '')::timestamp                    AS source_loaded_at
FROM raw.sfpd
WHERE incident_id IS NOT NULL
ORDER BY incident_id, NULLIF(report_datetime, '')::timestamp DESC NULLS LAST, row_id DESC;
