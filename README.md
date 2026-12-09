# SF 311 + SFPD data pipeline

A daily Airflow pipeline that pulls San Francisco's 311 service requests and SFPD
incident reports from DataSF (Socrata), lands them in Postgres, and builds
neighborhood-level daily marts.

```
DataSF (Socrata API)
  ├─ 311 cases        vw6y-z8j6   since 2025-01-01
  └─ SFPD incidents   wg3w-h783   since 2024-01-01
        │  keyset-paged, retried          pipeline/socrata.py
        ▼
raw.sf311, raw.sfpd                       pipeline/load.py
  all columns as text, upserted on the business key
        ▼
staging.sf311_requests, staging.sfpd_incidents (views)   sql/staging/
  typed columns; SFPD collapsed to one row per incident
        ▼
mart.neighborhood_daily, mart.sf311_service_daily (tables)   sql/mart/
```

## Run it

Needs Docker.

```sh
cp .env.example .env    # optional: add a free Socrata app token for higher rate limits
docker compose up -d
```

- Airflow UI: <http://localhost:8081> (no login; local demo only)
- Warehouse: `psql postgresql://airflow:airflow@localhost:5433/sf_issues`

The `sf_issues` DAG starts unpaused. Its first run finds the raw tables empty and
does a full load (about 2M rows, roughly 17 minutes). Later runs are incremental.

## Results

Measured on a laptop (Docker Desktop), December 2026:

| | Full load (first run) | Daily incremental run |
|---|---|---|
| 311 rows fetched | 1,701,581 in 17 min | 31,303 in 10 s |
| SFPD rows fetched | 294,879 in 3 min | 221 in 3 s |
| Mart rebuild | 8 s | 8 s |
| Whole run | ~17 min (loads run in parallel) | **~19 s** |

Data-quality checks in staging flag **4,493** 311 requests whose close date is
impossible (before the request was opened, an 1899 placeholder, or after the row
was published), so they don't distort daily closed counts or resolution times.

What the marts show: across 1.68M requests, the median 311 case closes in
12.6 hours, but that hides a ~400× spread between service types.

![Median time to close by 311 service type](docs/resolution_time_by_service.png)

The chart is rebuilt with `docs/make_chart.py`.

## How the incremental load works

Socrata stamps every row with `data_loaded_at` when the publisher (re)writes it.
Each run fetches rows whose `data_loaded_at` falls in the run's data interval
(the 24 hours before 06:00 SF time) and upserts them. Rows that changed,
such as a 311 case being closed, come through again and replace the old version.

- **Full reload:** trigger the DAG with `full_refresh = true`.
- **Reruns and retries** are safe: every write is an upsert, and each page is
  committed as it lands.
- **Marts** are rebuilt from scratch in one transaction at the end of each run,
  so readers never see a half-built table.

Known limits:

- Rows deleted at the source stay in `raw`. A `full_refresh` reloads every row,
  but it doesn't remove deleted ones; truncate the raw table first for that.
- A run that is skipped (for example, Airflow was down) leaves a gap of
  `data_loaded_at` days. Catchup is off, so fill the gap with a `full_refresh`
  run or an Airflow backfill over the missed dates.

## Design decisions

**ELT, not ETL.** Rows land in `raw` exactly as the API returns them (all text),
and every transformation is SQL inside Postgres. When the business logic
changes, the marts are rebuilt from `raw` with no re-download from the API,
and `raw` stays a faithful record of what the source said.

**Watermark on `data_loaded_at`, not on event dates.** A 311 case opened in
March can be closed in June; filtering on `requested_datetime` would never see
that update. `data_loaded_at` changes whenever the publisher rewrites a row, so
windowing on it catches new rows *and* updates to old ones.

**Data-interval windows instead of "max value seen so far".** Each run's window
comes from its Airflow data interval, so a rerun or backfill of a given day
fetches exactly the same rows, and runs stay deterministic.

**Upserts keyed on the business id.** Combined with deterministic windows,
this makes every task idempotent: retries, reruns and overlapping windows can
never create duplicates.

**Keyset paging on Socrata's `:id`.** Offset paging gets slower with every page
and can skip or repeat rows if the data changes mid-download. Paging on
"`:id` greater than the last one seen" costs the same per page and is stable.

**Staging views, mart tables.** Views keep staging always in sync with `raw` at
no storage cost; marts are materialized because they are what people query.
They are rebuilt in a single transaction, so readers never see a half-built table.

**SFPD collapsed to one row per incident.** The source has one row per offence
code, so counting rows would over-count incidents (about 295k rows vs. 235k
incidents). Staging keeps the most recently reported row per `incident_id`.

## Marts

| table | grain | columns |
|---|---|---|
| `mart.neighborhood_daily` | day × analysis neighborhood | 311 requests opened and closed, median hours to close, SFPD incidents |
| `mart.sf311_service_daily` | day × 311 service type | requests opened, still open, median and p90 hours to close |

Both datasets use DataSF's 41 *analysis neighborhoods*, so they join cleanly.
Rows without one are grouped as `Unknown`.

## Tests

The loader and transform tests use a throwaway `sf_issues_test` database, so run
them inside the Airflow container:

```sh
docker compose exec airflow-scheduler python -m pytest -q /opt/airflow/tests
```

Smoke-test the API client on its own: `python -m pipeline.socrata sfpd 3`.

## Layout

```
airflow/dags/sf_issues.py   the DAG
pipeline/config.py          dataset definitions and settings
pipeline/socrata.py         Socrata client
pipeline/load.py            raw-table creation, upserts, load window
pipeline/transform.py       runs sql/staging then sql/mart
sql/                        staging views and mart tables
docker/postgres-init/       creates the sf_issues database
```
