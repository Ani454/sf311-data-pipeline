-- Daily 311 volume and resolution speed per service type, by request date.
CREATE SCHEMA IF NOT EXISTS mart;

DROP TABLE IF EXISTS mart.sf311_service_daily;
CREATE TABLE mart.sf311_service_daily AS
SELECT
    requested_at::date                                                   AS day,
    COALESCE(service_name, 'Unknown')                                    AS service_name,
    count(*)                                                             AS requests_opened,
    count(*) FILTER (WHERE status = 'Open')                              AS still_open,
    percentile_cont(0.5) WITHIN GROUP (ORDER BY hours_to_close)          AS median_hours_to_close,
    percentile_cont(0.9) WITHIN GROUP (ORDER BY hours_to_close)          AS p90_hours_to_close
FROM staging.sf311_requests
WHERE requested_at IS NOT NULL
GROUP BY 1, 2;

ALTER TABLE mart.sf311_service_daily ADD PRIMARY KEY (day, service_name);
