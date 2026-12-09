"""Dataset definitions and runtime settings."""
from __future__ import annotations

import os
from dataclasses import dataclass

SOCRATA_BASE_URL = os.getenv("SOCRATA_BASE_URL", "https://data.sf.gov")
SOCRATA_APP_TOKEN = os.getenv("SOCRATA_APP_TOKEN") or None
PAGE_SIZE = int(os.getenv("SOCRATA_PAGE_SIZE", "50000"))

# Socrata's row-level load timestamp: changes whenever the publisher (re)writes a row.
WATERMARK_FIELD = "data_loaded_at"


@dataclass(frozen=True)
class Dataset:
    name: str            # short name used in table names and logs
    dataset_id: str      # Socrata 4x4 id
    id_field: str        # unique business key of a row
    history_field: str   # date the history floor applies to
    history_start: str   # ISO date; rows before it are ignored
    columns: tuple[str, ...]


SF311 = Dataset(
    name="sf311",
    dataset_id="vw6y-z8j6",
    id_field="service_request_id",
    history_field="requested_datetime",
    history_start=os.getenv("SF311_HISTORY_START", "2025-01-01"),
    columns=(
        "service_request_id",
        "requested_datetime",
        "closed_date",
        "updated_datetime",
        "status_description",
        "status_notes",
        "agency_responsible",
        "service_name",
        "service_subtype",
        "service_details",
        "address",
        "street",
        "supervisor_district",
        "neighborhoods_sffind_boundaries",
        "analysis_neighborhood",
        "police_district",
        "lat",
        "long",
        "source",
        "data_as_of",
        "data_loaded_at",
    ),
)

SFPD = Dataset(
    name="sfpd",
    dataset_id="wg3w-h783",
    id_field="row_id",
    history_field="incident_datetime",
    history_start=os.getenv("SFPD_HISTORY_START", "2024-01-01"),
    columns=(
        "row_id",
        "incident_id",
        "incident_number",
        "cad_number",
        "incident_datetime",
        "report_datetime",
        "report_type_code",
        "report_type_description",
        "filed_online",
        "incident_code",
        "incident_category",
        "incident_subcategory",
        "incident_description",
        "resolution",
        "intersection",
        "cnn",
        "police_district",
        "analysis_neighborhood",
        "supervisor_district",
        "latitude",
        "longitude",
        "data_as_of",
        "data_loaded_at",
    ),
)

DATASETS = {d.name: d for d in (SF311, SFPD)}
