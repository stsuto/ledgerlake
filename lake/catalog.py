"""The connection to the Iceberg REST catalog, Lakekeeper."""

from __future__ import annotations

from pyiceberg.catalog import Catalog, load_catalog

from lake.settings import LakeSettings

WAREHOUSE = "ledgerlake"


def connect_catalog(settings: LakeSettings) -> Catalog:
    return load_catalog(
        "lakekeeper", type="rest", uri=f"{settings.lakekeeper_url}/catalog", warehouse=WAREHOUSE
    )
