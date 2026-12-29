"""C4: the only changes the lake may apply are inserts and updates of an account's counters."""

from __future__ import annotations

from typing import Any

import pytest

from lake.applier.assembly import ChangeEvent, assemble
from lake.audit.gate import check_changes
from tests.fixtures.images import ACCOUNT, IMAGES, Image, event, transaction
from tests.fixtures.recording import bronze_rows


def offending(*events: ChangeEvent) -> list[dict[str, Any]]:
    result = check_changes([transaction(*events)])
    assert result.check == "C4"
    return result.offending


def account_update(before: Image | None, after: Image | None) -> ChangeEvent:
    return event("accounts", "u", after, before=before, key='{"id":1}')


def problems(*events: ChangeEvent) -> list[str]:
    return [row["problem"] for row in offending(*events)]


def test_nothing_to_check_passes() -> None:
    assert check_changes([]).passed


def test_the_whole_recording_passes() -> None:
    transactions = assemble(bronze_rows(), cursor=0)
    # Not an empty pass: the recording holds account updates.
    assert any(event.op == "u" for transaction in transactions for event in transaction.events)
    assert check_changes(transactions).passed


@pytest.mark.parametrize("table", IMAGES)
def test_an_insert_passes(table: str) -> None:
    assert offending(event(table, "c", IMAGES[table])) == []


@pytest.mark.parametrize(
    ("table", "op"),
    [
        *((table, op) for table in IMAGES for op in ("d", "t", "r")),
        ("journal_entries", "u"),
        ("journal_lines", "u"),
        ("source_checkpoints", "u"),
    ],
)
def test_any_other_operation_is_named(table: str, op: str) -> None:
    # The images are sound and equal, so only the table and the op can be the reason.
    image = IMAGES[table]
    assert offending(
        event("accounts", "c", ACCOUNT, lsn=80), event(table, op, image, before=image, key="k", lsn=91, tx=11)
    ) == [
        {
            "source_tx_id": 11,
            "source_table": table,
            "op": op,
            "lsn": 91,
            "key": "k",
            "problem": f"op {op} is not allowed on {table}",
        }
    ]


def test_a_delete_and_a_truncate_as_debezium_sends_them() -> None:
    assert problems(
        event("journal_lines", "d", None, before=IMAGES["journal_lines"], key='{"id":1}', lsn=90),
        event("journal_lines", "t", None, lsn=91),
    ) == ["op d is not allowed on journal_lines", "op t is not allowed on journal_lines"]


def test_an_update_of_the_three_counters_passes() -> None:
    changed = ACCOUNT | {"balance_minor": 2**63 - 1, "held_minor": 3, "version": 1}
    assert offending(account_update(ACCOUNT, changed)) == []
    assert offending(account_update(ACCOUNT, ACCOUNT)) == []


@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("id", 2),
        ("code", "SUSPENSE"),
        ("merchant_id", "22222222-2222-4222-8222-222222222222"),  # from NULL to a value
        ("currency", "USD"),
        ("normal_side", "CREDIT"),
        ("allow_negative", False),
        ("created_at", "2026-12-28T10:24:23.258729Z"),
    ],
)
def test_an_update_of_any_other_column_is_named(column: str, value: object) -> None:
    changed = ACCOUNT | {"balance_minor": 5, "version": 1, column: value}
    assert problems(account_update(ACCOUNT, changed)) == [f"changed {column}"]
    assert problems(account_update(changed, ACCOUNT)) == [f"changed {column}"]


def test_every_changed_column_is_named() -> None:
    changed = ACCOUNT | {"currency": "USD", "code": "SUSPENSE", "version": 1}
    assert problems(account_update(ACCOUNT, changed)) == ["changed code, currency"]


# Names that DuckDB's JSON operators would read as a path, and not as a column.
@pytest.mark.parametrize("column", ["memo", "a.b", "/memo", "$memo", 'say "hi"'])
def test_a_column_that_is_new_in_the_source_counts_like_the_others(column: str) -> None:
    old = ACCOUNT | {column: None}
    assert offending(account_update(old, old | {"version": 1})) == []
    assert problems(account_update(old, old | {column: "x"})) == [f"changed {column}"]
    assert problems(account_update(old | {column: "x"}, old)) == [f"changed {column}"]
    assert problems(account_update(old | {column: "x"}, old | {column: "y"})) == [f"changed {column}"]


def test_an_account_update_needs_both_images() -> None:
    assert problems(account_update(None, ACCOUNT)) == ["no before image"]
    assert problems(account_update(ACCOUNT, None)) == ["no after image"]


def test_a_before_image_that_holds_only_the_key_fails() -> None:
    # What a table without REPLICA IDENTITY FULL can send.
    assert problems(account_update({"id": 1}, ACCOUNT)) == [
        "changed allow_negative, code, created_at, currency, normal_side"
    ]


def test_a_column_that_is_missing_from_the_new_image_counts_as_changed() -> None:
    image = {column: value for column, value in ACCOUNT.items() if column != "code"}
    assert problems(account_update(ACCOUNT, image)) == ["changed code"]


def test_the_illegal_changes_of_several_transactions_are_all_named() -> None:
    result = check_changes(
        [
            transaction(event("journal_lines", "d", None, lsn=95, tx=12), tx=12, end_lsn=100),
            transaction(event("accounts", "c", ACCOUNT, lsn=96, tx=13), tx=13, end_lsn=110),
            transaction(event("journal_entries", "d", None, lsn=90, tx=11), tx=11, end_lsn=120),
        ]
    )
    assert [row["source_tx_id"] for row in result.offending] == [11, 12]
