-- Daily activity per neighborhood: 311 requests opened/closed and SFPD incidents.
CREATE SCHEMA IF NOT EXISTS mart;

DROP TABLE IF EXISTS mart.neighborhood_daily;
CREATE TABLE mart.neighborhood_daily AS
WITH opened AS (
    SELECT requested_at::date AS day, neighborhood,
           count(*) AS requests_opened,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY hours_to_close) AS median_hours_to_close
    FROM staging.sf311_requests
    WHERE requested_at IS NOT NULL
    GROUP BY 1, 2
), closed AS (
    SELECT closed_at::date AS day, neighborhood, count(*) AS requests_closed
    FROM staging.sf311_requests
    WHERE closed_at IS NOT NULL
    GROUP BY 1, 2
), incidents AS (
    SELECT incident_at::date AS day, neighborhood, count(*) AS sfpd_incidents
    FROM staging.sfpd_incidents
    WHERE incident_at IS NOT NULL
    GROUP BY 1, 2
)
SELECT
    day,
    neighborhood,
    COALESCE(o.requests_opened, 0)  AS requests_opened,
    COALESCE(c.requests_closed, 0)  AS requests_closed,
    o.median_hours_to_close,
    COALESCE(i.sfpd_incidents, 0)   AS sfpd_incidents
FROM opened o
FULL JOIN closed c    USING (day, neighborhood)
FULL JOIN incidents i USING (day, neighborhood);

ALTER TABLE mart.neighborhood_daily ADD PRIMARY KEY (day, neighborhood);
