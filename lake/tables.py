"""The lake tables: names, schemas and properties. `ledgerlake init` creates them.

Bronze keeps row images as JSON strings, so a change of the source schema cannot break it.
Typed columns appear only in silver. Field ids are written out because they are what Iceberg
uses to identify a column for ever: a renumbered field is a different column.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import pyarrow as pa
from pyiceberg.io.pyarrow import schema_to_pyarrow
from pyiceberg.schema import Schema
from pyiceberg.types import BooleanType, IntegerType, LongType, NestedField, StringType, TimestamptzType


@dataclass(frozen=True)
class LakeNames:
    """The full names of the lake tables. The tests give each lake of their own a suffix."""

    suffix: str = ""

    @property
    def bronze_events(self) -> str:
        return f"bronze{self.suffix}.cdc_events"

    @property
    def silver_accounts(self) -> str:
        return f"silver{self.suffix}.accounts"

    @property
    def silver_entries(self) -> str:
        return f"silver{self.suffix}.journal_entries"

    @property
    def silver_lines(self) -> str:
        return f"silver{self.suffix}.journal_lines"

    @property
    def audit_runs(self) -> str:
        return f"ops{self.suffix}.audit_runs"

    @property
    def rejected_events(self) -> str:
        return f"quarantine{self.suffix}.rejected_events"

    @property
    def resolutions(self) -> str:
        return f"ops{self.suffix}.resolutions"

    @property
    def silver(self) -> tuple[str, str, str]:
        """The three published tables, in the fixed order in which a run publishes them."""
        return (self.silver_accounts, self.silver_entries, self.silver_lines)


BRONZE_EVENTS = Schema(
    NestedField(1, "source_table", StringType(), required=True),
    NestedField(2, "op", StringType(), required=True),
    NestedField(3, "lsn", LongType(), required=True),
    NestedField(4, "source_tx_id", LongType(), required=True),
    NestedField(5, "source_ts", TimestamptzType(), required=True),
    NestedField(6, "topic", StringType(), required=True),
    NestedField(7, "partition", IntegerType(), required=True),
    NestedField(8, "offset", LongType(), required=True),
    NestedField(9, "key", StringType()),  # none on a truncate
    NestedField(10, "before", StringType()),
    NestedField(11, "after", StringType()),
    NestedField(12, "batch_id", StringType(), required=True),
    NestedField(13, "ingested_at", TimestamptzType(), required=True),
)

# identifier_field_ids is the primary key. PyIceberg's upsert matches rows on it; Iceberg itself
# does not enforce it, which is why the audit has check I8.
SILVER_ACCOUNTS = Schema(
    NestedField(1, "id", LongType(), required=True),
    NestedField(2, "code", StringType(), required=True),
    NestedField(3, "merchant_id", StringType()),  # none for the platform's own accounts
    NestedField(4, "currency", StringType(), required=True),
    NestedField(5, "normal_side", StringType(), required=True),
    NestedField(6, "allow_negative", BooleanType(), required=True),
    NestedField(7, "balance_minor", LongType(), required=True),
    NestedField(8, "held_minor", LongType(), required=True),
    NestedField(9, "version", LongType(), required=True),
    NestedField(10, "created_at", TimestamptzType(), required=True),
    identifier_field_ids=[1],
)
SILVER_ENTRIES = Schema(
    NestedField(1, "id", StringType(), required=True),
    NestedField(2, "entry_type", StringType(), required=True),
    NestedField(3, "business_key", StringType(), required=True),
    NestedField(4, "currency", StringType(), required=True),
    NestedField(5, "reverses_entry_id", StringType()),  # set on a reversal only
    NestedField(6, "metadata", StringType(), required=True),  # JSON text
    NestedField(7, "created_at", TimestamptzType(), required=True),
    identifier_field_ids=[1],
)
SILVER_LINES = Schema(
    NestedField(1, "id", LongType(), required=True),
    NestedField(2, "entry_id", StringType(), required=True),
    NestedField(3, "line_no", IntegerType(), required=True),
    NestedField(4, "account_id", LongType(), required=True),
    NestedField(5, "side", StringType(), required=True),
    NestedField(6, "amount_minor", LongType(), required=True),
    identifier_field_ids=[1],
)

# One row per state change of a run (SPEC.md, "Publishing"). The columns that hold a list or a
# set of results are JSON text.
AUDIT_RUNS = Schema(
    NestedField(1, "seq", LongType(), required=True),
    NestedField(2, "run_id", StringType(), required=True),
    NestedField(3, "state", StringType(), required=True),
    NestedField(4, "reason", StringType()),  # for state `blocked`
    NestedField(5, "cursor_lsn", LongType(), required=True),
    NestedField(6, "checkpoint_id", StringType()),
    NestedField(7, "accounts_snapshot_id", LongType()),
    NestedField(8, "entries_snapshot_id", LongType()),
    NestedField(9, "lines_snapshot_id", LongType()),
    NestedField(10, "check_results", StringType()),
    NestedField(11, "quarantined_source_txs", StringType()),
    NestedField(12, "degraded_accounts", StringType()),
    NestedField(13, "checkpoint_committed_at", TimestamptzType()),
    NestedField(14, "recorded_at", TimestamptzType(), required=True),
)

# One row per event of a source transaction that a run did not apply. The rows of a run count only
# once that run is `complete`: a blocked run quarantines too, and the next one does it again.
REJECTED_EVENTS = Schema(
    NestedField(1, "run_id", StringType(), required=True),
    NestedField(2, "source_tx_id", LongType(), required=True),
    NestedField(3, "end_lsn", LongType(), required=True),  # of the transaction's END marker
    NestedField(4, "rejected_by", StringType(), required=True),  # C1, C2, C3 or resolve
    NestedField(5, "reason", StringType(), required=True),
    NestedField(6, "source_table", StringType(), required=True),
    NestedField(7, "op", StringType(), required=True),
    NestedField(8, "lsn", LongType(), required=True),
    NestedField(9, "key", StringType()),
    NestedField(10, "before", StringType()),
    NestedField(11, "after", StringType()),
    NestedField(12, "rejected_at", TimestamptzType(), required=True),
)

# One row per `ledgerlake resolve`. The LSN is there because Postgres uses its transaction ids
# again: id and LSN together name one source transaction for ever.
RESOLUTIONS = Schema(
    NestedField(1, "source_tx_id", LongType(), required=True),
    NestedField(2, "end_lsn", LongType(), required=True),
    NestedField(3, "reason", StringType(), required=True),
    NestedField(4, "resolved_at", TimestamptzType(), required=True),
)

# PyIceberg retries a conflicting commit four times by default, on refreshed metadata. For bronze
# that would let a second writer append the same offsets again; for silver it would move a write
# onto metadata the run never looked at; for the run records two runs could write the same `seq`.
# With no retries the late commit fails (SPEC.md, "CDC and bronze layer"; ADR-0001, question 5).
NO_COMMIT_RETRIES = {"commit.retry.num-retries": "0"}


def arrow_table(schema: Schema, rows: list[dict[str, Any]]) -> pa.Table:
    """Rows as an Arrow table with exactly the types and required columns of `schema`."""
    return pa.Table.from_pylist(rows, schema=schema_to_pyarrow(schema, include_field_ids=False))
