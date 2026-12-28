"""Scenario 2 of SPEC.md: the bronze writer is stopped after its Iceberg commit, then restarted.
Expected: no duplicate (topic, partition, offset) in bronze and no duplicate rows in silver.

On the real pipeline: traffic from Postgres, through Debezium and Kafka, into the real bronze table
and the published silver tables."""

from __future__ import annotations

import os
import subprocess
import sys
from collections import defaultdict

from pyiceberg.catalog import Catalog

from lake import crashpoints, stack
from lake.applier.run import Outcome, run
from lake.catalog import connect_catalog
from lake.settings import REPO_ROOT, StackSettings
from lake.tables import LakeNames
from source.seeder.traffic import plan_traffic, run_traffic
from tests.integration.pipeline import assert_silver_equals_source, wait_until_in_bronze, write_sentinel


def offsets_in_bronze(catalog: Catalog) -> dict[tuple[str, int], list[int]]:
    """The offsets in bronze for each topic and partition, sorted, repeated ones included."""
    fields = ("topic", "partition", "offset")
    rows = catalog.load_table(LakeNames().bronze_events).scan(selected_fields=fields).to_arrow().to_pylist()
    offsets: dict[tuple[str, int], list[int]] = defaultdict(list)
    for row in rows:
        offsets[row["topic"], row["partition"]].append(row["offset"])
    return {partition: sorted(found) for partition, found in offsets.items()}


def test_a_writer_killed_after_its_commit_leaves_no_duplicate(lake_stack: StackSettings) -> None:
    catalog = connect_catalog(lake_stack.lake)
    stack.compose(lake_stack, "--profile", "capture", "stop", "bronze-writer")
    before = offsets_in_bronze(catalog)
    run_traffic(lake_stack.source, plan_traffic(4, operations_per_connection=10, merchants=3))
    sentinel = write_sentinel(lake_stack)

    # The same writer as in the container, started here so that the test sees its exit code. It
    # dies between its first commit and its next poll: the rows are in bronze, and nothing but the
    # snapshot itself says how far it got.
    killed = subprocess.run(
        [sys.executable, "-m", "lake.bronze.writer"],
        cwd=REPO_ROOT,
        env={**os.environ, **lake_stack.env, crashpoints.VARIABLE: "bronze.after_commit"},
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert killed.returncode == crashpoints.EXIT_CODE, killed.stdout + killed.stderr
    assert offsets_in_bronze(catalog) != before, "the writer died without having committed anything"

    stack.compose(lake_stack, "--profile", "capture", "up", "-d", "bronze-writer")
    wait_until_in_bronze(catalog, sentinel)

    for partition, offsets in offsets_in_bronze(catalog).items():
        # Every offset once: no duplicate, and no gap either.
        assert offsets == list(range(len(offsets))), partition
    assert run(catalog, LakeNames()).outcome is Outcome.PUBLISHED
    assert_silver_equals_source(lake_stack, catalog)
