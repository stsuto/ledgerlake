"""`ledgerlake init`: the object store, the warehouse, the lake tables and DuckDB's extensions.

Every step is skipped if its result exists, so `init` can be run again at any time. It never
changes a table that is already there.
"""

from __future__ import annotations

import json
import urllib.error
import urllib.request
from typing import Any

import pyarrow.fs
from pyiceberg.catalog import Catalog
from pyiceberg.schema import Schema

from lake import duckdb_extensions
from lake.catalog import WAREHOUSE, connect_catalog
from lake.settings import StackSettings
from lake.tables import (
    AUDIT_RUNS,
    BRONZE_EVENTS,
    NO_COMMIT_RETRIES,
    REJECTED_EVENTS,
    RESOLUTIONS,
    SILVER_ACCOUNTS,
    SILVER_ENTRIES,
    SILVER_LINES,
    LakeNames,
    arrow_table,
)

BUCKET = "ledgerlake"
REGION = "local-01"  # Silo has no regions, but the S3 protocol wants a name


def init(settings: StackSettings) -> None:
    # First, because it needs nothing else and a mismatch must stop everything after it.
    duckdb_extensions.install_and_verify()
    print("init: DuckDB extensions installed, checksums match")
    create_bucket(settings)
    create_warehouse(settings)
    create_tables(connect_catalog(settings.lake), LakeNames())
    print("init: warehouse and lake tables present")


def create_bucket(settings: StackSettings) -> None:
    s3 = pyarrow.fs.S3FileSystem(
        endpoint_override=settings.s3_endpoint,
        access_key=settings.s3_user,
        secret_key=settings.s3_password,
        region=REGION,
        force_virtual_addressing=False,
        allow_bucket_creation=True,
    )
    s3.create_dir(BUCKET)  # does nothing if the bucket exists


def create_warehouse(settings: StackSettings) -> None:
    """Tell Lakekeeper about the bucket. The warehouse is what a client names to connect."""
    management = f"{settings.lake.lakekeeper_url}/management/v1"
    if not _http("GET", f"{management}/info")["bootstrapped"]:
        _http("POST", f"{management}/bootstrap", {"accept-terms-of-use": True})
    if WAREHOUSE in [
        warehouse["name"] for warehouse in _http("GET", f"{management}/warehouse")["warehouses"]
    ]:
        return
    _http(
        "POST",
        f"{management}/warehouse",
        {
            "warehouse-name": WAREHOUSE,
            "storage-profile": {
                "type": "s3",
                "bucket": BUCKET,
                "key-prefix": "warehouse",
                "endpoint": settings.s3_endpoint,
                "region": REGION,
                "path-style-access": True,
                "flavor": "s3-compat",
                # Short-lived credentials for each client. DuckDB cannot use the alternative,
                # remote signing.
                "sts-enabled": True,
            },
            "storage-credential": {
                "type": "s3",
                "credential-type": "access-key",
                "access-key-id": settings.s3_user,
                "secret-access-key": settings.s3_password,
            },
        },
    )


def create_tables(catalog: Catalog, names: LakeNames) -> None:
    """Create the lake tables, and give each silver table one empty snapshot on `main`."""
    tables = {
        names.bronze_events: BRONZE_EVENTS,
        names.silver_accounts: SILVER_ACCOUNTS,
        names.silver_entries: SILVER_ENTRIES,
        names.silver_lines: SILVER_LINES,
        names.audit_runs: AUDIT_RUNS,
        names.rejected_events: REJECTED_EVENTS,
        names.resolutions: RESOLUTIONS,
    }
    for name, schema in tables.items():
        catalog.create_namespace_if_not_exists(name.split(".")[0])
        catalog.create_table_if_not_exists(name, schema=schema, properties=NO_COMMIT_RETRIES)
    for name in names.silver:
        _first_snapshot(catalog, name, tables[name])


def _first_snapshot(catalog: Catalog, name: str, schema: Schema) -> None:
    """A branch needs a snapshot to start from. Without one, PyIceberg would start the audit
    branch from nothing, and `main` could not be checked to be its ancestor."""
    table = catalog.load_table(name)
    if table.current_snapshot() is None:
        table.append(arrow_table(schema, []))


def _http(method: str, url: str, body: dict[str, Any] | None = None) -> Any:
    request = urllib.request.Request(
        url,
        data=json.dumps(body).encode() if body is not None else None,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            raw = response.read()
    except urllib.error.HTTPError as error:
        # The body says what Lakekeeper objected to; the exception alone gives only the status.
        raise RuntimeError(f"{method} {url}: HTTP {error.code}: {error.read().decode()}") from error
    return json.loads(raw) if raw else None
