"""Bronze row images as silver rows, and every change that silver must refuse."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest

from lake.applier.assembly import ChangeEvent, SourceTransaction, UnsupportedChange, assemble
from lake.applier.silver_rows import SilverRows, silver_rows
from lake.tables import SILVER_ACCOUNTS, SILVER_ENTRIES, SILVER_LINES, arrow_table
from tests.fixtures.recording import bronze_rows

Image = dict[str, Any]

ENTRY_ID = "11111111-1111-4111-8111-111111111111"
ACCOUNT: Image = {
    "id": 1,
    "code": "BANK_CASH",
    "merchant_id": None,
    "currency": "EUR",
    "normal_side": "DEBIT",
    "allow_negative": True,
    "balance_minor": 0,
    "held_minor": 0,
    "version": 0,
    "created_at": "2026-12-28T10:24:23.258728Z",
}
ENTRY: Image = {
    "id": ENTRY_ID,
    "entry_type": "SETTLEMENT",
    "business_key": f"settlement:{ENTRY_ID}",
    "currency": "EUR",
    "reverses_entry_id": None,
    "metadata": "{}",
    "created_at": "2026-12-28T10:25:42.792660Z",
}
LINE: Image = {
    "id": 1,
    "entry_id": ENTRY_ID,
    "line_no": 1,
    "account_id": 1,
    "side": "DEBIT",
    "amount_minor": 500,
}
CHECKPOINT: Image = {
    "id": ENTRY_ID,
    "line_count": 0,
    "totals": "{}",
    "balances": "{}",
    "created_at": "2026-12-28T10:25:42.792660Z",
}
IMAGES = {
    "accounts": ACCOUNT,
    "journal_entries": ENTRY,
    "journal_lines": LINE,
    "source_checkpoints": CHECKPOINT,
}


def event(table: str, op: str, after: Image | None, *, lsn: int = 90, tx: int = 10) -> ChangeEvent:
    return ChangeEvent(table, op, lsn, tx, key=None, before=None, after=after)


def transaction(*events: ChangeEvent, tx: int = 10, end_lsn: int = 100) -> SourceTransaction:
    return SourceTransaction(tx, end_lsn, events)


def test_one_row_per_table() -> None:
    rows = silver_rows(
        [
            transaction(
                event("journal_entries", "c", ENTRY),
                event("journal_lines", "c", LINE),
                event("accounts", "c", ACCOUNT),
            )
        ]
    )
    assert rows == SilverRows(
        accounts=[ACCOUNT | {"created_at": datetime(2026, 12, 28, 10, 24, 23, 258728, tzinfo=UTC)}],
        entries=[ENTRY | {"created_at": datetime(2026, 12, 28, 10, 25, 42, 792660, tzinfo=UTC)}],
        lines=[LINE],
    )


def test_nothing_to_apply_gives_no_rows() -> None:
    assert silver_rows([]) == SilverRows(accounts=[], entries=[], lines=[])


def test_the_recorded_rows_fit_the_silver_schemas_unchanged() -> None:
    rows = silver_rows(assemble(bronze_rows(), cursor=0))
    # 18 accounts, 30 entries and 79 lines were inserted while the stream was recorded.
    for schema, table_rows, count in (
        (SILVER_ACCOUNTS, rows.accounts, 18),
        (SILVER_ENTRIES, rows.entries, 30),
        (SILVER_LINES, rows.lines, 79),
    ):
        assert arrow_table(schema, table_rows).to_pylist() == table_rows
        assert len(table_rows) == count


def test_only_the_newest_image_of_an_account_is_kept() -> None:
    def image(version: int, account_id: int = 1) -> Image:
        return ACCOUNT | {"id": account_id, "version": version, "balance_minor": version * 100}

    rows = silver_rows(
        [
            transaction(
                event("accounts", "c", image(0), lsn=90, tx=12),
                event("accounts", "u", image(1), lsn=91, tx=12),
                event("accounts", "c", image(0, account_id=2), lsn=92, tx=12),
                tx=12,
                end_lsn=100,
            ),
            # A lower transaction id that committed later.
            transaction(event("accounts", "u", image(2), lsn=110, tx=11), tx=11, end_lsn=120),
        ]
    )
    assert {(row["id"], row["version"], row["balance_minor"]) for row in rows.accounts} == {
        (1, 2, 200),
        (2, 0, 0),
    }
    assert len(rows.accounts) == 2


def test_a_checkpoint_gives_no_row() -> None:
    checkpoint = transaction(event("source_checkpoints", "c", CHECKPOINT))
    assert silver_rows([checkpoint]) == SilverRows(accounts=[], entries=[], lines=[])


def test_a_column_that_silver_does_not_have_is_left_out() -> None:
    rows = silver_rows([transaction(event("journal_lines", "c", LINE | {"memo": "new in the source"}))])
    assert rows.lines == [LINE]


@pytest.mark.parametrize(
    ("table", "op"),
    [
        *((table, op) for table in IMAGES for op in ("d", "t", "r")),
        ("journal_entries", "u"),
        ("journal_lines", "u"),
        ("source_checkpoints", "u"),
        ("payments", "c"),
    ],
)
def test_an_unsupported_change_is_refused(table: str, op: str) -> None:
    # The image is a good one, so only the table and the op can be the reason. It stands behind
    # a change that silver can take, in a second transaction: that one must be named.
    good = transaction(event("accounts", "c", ACCOUNT))
    bad = transaction(event(table, op, IMAGES.get(table, LINE), tx=11), tx=11, end_lsn=120)

    with pytest.raises(UnsupportedChange) as refused:
        silver_rows([good, bad])

    assert refused.value.source_tx_id == 11
    assert refused.value.reason == f"op '{op}' on table '{table}'"
    assert str(refused.value) == f"source transaction 11: op '{op}' on table '{table}'"


def test_a_truncate_as_debezium_sends_it_is_refused() -> None:
    with pytest.raises(UnsupportedChange, match="op 't' on table 'journal_lines'"):
        silver_rows([transaction(event("journal_lines", "t", None))])


def test_an_insert_without_a_row_image_is_refused() -> None:
    with pytest.raises(UnsupportedChange, match="no new row image"):
        silver_rows([transaction(event("journal_lines", "c", None))])


@pytest.mark.parametrize("value", [500.0, 1.5, "500", True, None])
@pytest.mark.parametrize(
    ("table", "column"),
    [("journal_lines", "amount_minor"), ("accounts", "balance_minor"), ("accounts", "held_minor")],
)
def test_an_amount_that_is_not_an_integer_is_refused(table: str, column: str, value: object) -> None:
    with pytest.raises(UnsupportedChange, match=f"{column} is .*, not an integer") as refused:
        silver_rows([transaction(event(table, "c", IMAGES[table] | {column: value}))])
    assert refused.value.source_tx_id == 10


@pytest.mark.parametrize("value", ["2026-12-28T10:24:23.258728", "yesterday", 1798453463261])
def test_a_time_that_is_not_an_iso_time_with_a_zone_is_refused(value: object) -> None:
    with pytest.raises(UnsupportedChange, match="does not fit its silver table"):
        silver_rows([transaction(event("journal_entries", "c", ENTRY | {"created_at": value}))])


def test_a_missing_column_is_refused() -> None:
    image = {column: value for column, value in LINE.items() if column != "side"}
    with pytest.raises(UnsupportedChange, match="KeyError\\('side'\\)"):
        silver_rows([transaction(event("journal_lines", "c", image))])
