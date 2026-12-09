-- Runs once, when the Postgres volume is first created.
-- Airflow's metadata lives in the "airflow" database; pipeline data lives in "sf_issues".
CREATE DATABASE sf_issues OWNER airflow;
