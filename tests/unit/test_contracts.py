"""C1 and C2: what a row image must look like, one broken column at a time."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from lake.applier.contracts import CONTRACTS, ContractBroken, parse, shown
from lake.audit.source_schema import SOURCE_CONTRACT
from tests.fixtures.images import ENTRY_ID, IMAGES

MERCHANT_ID = "22222222-2222-4222-8222-222222222222"
BIGINT_MAX = 2**63 - 1

INTEGERS = [
    ("accounts", "id"),
    ("accounts", "balance_minor"),
    ("accounts", "held_minor"),
    ("accounts", "version"),
    ("journal_lines", "id"),
    ("journal_lines", "line_no"),
    ("journal_lines", "account_id"),
    ("source_checkpoints", "line_count"),
]
TIMES = [("accounts", "created_at"), ("journal_entries", "created_at"), ("source_checkpoints", "created_at")]
UUIDS = [
    ("accounts", "merchant_id"),
    ("journal_entries", "id"),
    ("journal_entries", "reverses_entry_id"),
    ("journal_lines", "entry_id"),
    ("source_checkpoints", "id"),
]
JSON_TEXTS = [
    ("journal_entries", "metadata"),
    ("source_checkpoints", "totals"),
    ("source_checkpoints", "balances"),
]
CHOICES = [("accounts", "code"), ("accounts", "normal_side"), ("journal_entries", "entry_type")]
CURRENCIES = [("accounts", "currency"), ("journal_entries", "currency")]


def broken(table: str, column: str, value: object) -> ContractBroken:
    """What `parse` raises for a sound row with this one value in it."""
    with pytest.raises(ContractBroken) as refused:
        parse(table, IMAGES[table] | {column: value})
    # The reason is for a person: it names the column.
    assert refused.value.reason.startswith(f"{column} is {value!r}: ")
    return refused.value


@pytest.mark.parametrize("table", IMAGES)
def test_a_sound_row_comes_back_with_the_types_of_silver(table: str) -> None:
    # Only the time changes its type. Ids and JSON stay the text that they were.
    expected = dict(IMAGES[table])
    if "created_at" in expected:
        expected["created_at"] = datetime.fromisoformat(expected["created_at"])
    assert parse(table, IMAGES[table]) == expected


def test_the_contracts_name_the_columns_that_c5_expects_of_the_source() -> None:
    assert {table: set(model.model_fields) for table, model in CONTRACTS.items()} == {
        table: set(columns) for table, columns in SOURCE_CONTRACT.items()
    }


@pytest.mark.parametrize("table", IMAGES)
def test_a_column_that_is_new_in_the_source_is_left_out(table: str) -> None:
    assert parse(table, IMAGES[table] | {"memo": None, "note": 1.5}) == parse(table, IMAGES[table])


@pytest.mark.parametrize(
    ("table", "column"), [(table, column) for table in IMAGES for column in IMAGES[table]]
)
def test_a_missing_column_is_c1(table: str, column: str) -> None:
    # Also a missing side, currency or amount: there is no value that C2 could judge.
    image = {name: value for name, value in IMAGES[table].items() if name != column}
    with pytest.raises(ContractBroken) as refused:
        parse(table, image)
    assert (refused.value.check, refused.value.reason) == ("C1", f"{column} is missing")


@pytest.mark.parametrize(
    ("table", "column"),
    [
        (table, column)
        for table, columns in SOURCE_CONTRACT.items()
        for column, definition in columns.items()
        if definition.endswith("NOT NULL")
    ],
)
def test_null_is_refused_where_the_source_promises_a_value(table: str, column: str) -> None:
    broken(table, column, None)


@pytest.mark.parametrize("value", [1.5, 1.0, "500", True])
@pytest.mark.parametrize(("table", "column"), INTEGERS)
def test_an_integer_column_takes_integers_only(table: str, column: str, value: object) -> None:
    assert broken(table, column, value).check == "C1"


@pytest.mark.parametrize(("table", "column"), INTEGERS)
def test_an_integer_must_fit_its_column(table: str, column: str) -> None:
    # PyArrow raises an error for a larger number, and that would end the run without a record.
    largest = 2**31 - 1 if column == "line_no" else BIGINT_MAX
    for fits in (largest, -largest - 1):
        assert parse(table, IMAGES[table] | {column: fits})[column] == fits
    for too_large in (largest + 1, -largest - 2):
        assert broken(table, column, too_large).check == "C1"


@pytest.mark.parametrize(
    "value",
    [
        "2026-12-28T10:24:23.258728",  # no zone
        "2026-12-28",
        "yesterday",
        "infinity",  # Postgres has it
        "1798453463",  # Pydantic's own type reads this text as seconds since 1970
        1798453463261,
        True,
    ],
)
@pytest.mark.parametrize(("table", "column"), TIMES)
def test_a_time_must_be_iso_text_with_a_zone(table: str, column: str, value: object) -> None:
    assert broken(table, column, value).check == "C1"


def test_a_time_keeps_its_microseconds_and_its_offset() -> None:
    row = parse(
        "journal_entries", IMAGES["journal_entries"] | {"created_at": "2026-12-28T12:00:00.000001+02:00"}
    )
    assert row["created_at"] == datetime(2026, 12, 28, 10, 0, 0, 1, tzinfo=UTC)


@pytest.mark.parametrize("value", ["", "not-a-uuid", ENTRY_ID[:-1], 5])
@pytest.mark.parametrize(("table", "column"), UUIDS)
def test_a_uuid_must_be_one(table: str, column: str, value: object) -> None:
    assert broken(table, column, value).check == "C1"


@pytest.mark.parametrize(("table", "column"), UUIDS)
def test_a_uuid_stays_text(table: str, column: str) -> None:
    assert parse(table, IMAGES[table] | {column: MERCHANT_ID})[column] == MERCHANT_ID


@pytest.mark.parametrize("value", ["", "{", {}])
@pytest.mark.parametrize(("table", "column"), JSON_TEXTS)
def test_a_json_column_holds_json_text(table: str, column: str, value: object) -> None:
    assert broken(table, column, value).check == "C1"


@pytest.mark.parametrize(("table", "column"), JSON_TEXTS)
def test_json_text_is_not_rewritten(table: str, column: str) -> None:
    text = '{"b": 1,  "a": [null, 1.50]}'
    assert parse(table, IMAGES[table] | {column: text})[column] == text


@pytest.mark.parametrize("value", ["UNKNOWN", "", "debit", 1])
@pytest.mark.parametrize(("table", "column"), CHOICES)
def test_a_value_that_is_not_in_the_list_is_c1(table: str, column: str, value: object) -> None:
    assert broken(table, column, value).check == "C1"


@pytest.mark.parametrize("value", [0, 1, "true", "f"])
def test_a_boolean_is_a_boolean(value: object) -> None:
    assert broken("accounts", "allow_negative", value).check == "C1"


@pytest.mark.parametrize("value", [0, -1, -500, 1.5, 1.0, "500", True, None, BIGINT_MAX + 1])
def test_an_amount_that_is_not_a_positive_integer_is_c2(value: object) -> None:
    assert broken("journal_lines", "amount_minor", value).check == "C2"


@pytest.mark.parametrize("value", ["debit", "BOTH", "", None, 1])
def test_a_side_that_is_not_debit_or_credit_is_c2(value: object) -> None:
    assert broken("journal_lines", "side", value).check == "C2"


@pytest.mark.parametrize("value", ["GBP", "eur", "", None, 978])
@pytest.mark.parametrize(("table", "column"), CURRENCIES)
def test_an_unknown_currency_is_c2(table: str, column: str, value: object) -> None:
    assert broken(table, column, value).check == "C2"


@pytest.mark.parametrize(
    ("table", "column", "values"),
    [
        (
            "accounts",
            "code",
            ["PROCESSOR_RECEIVABLE", "BANK_CASH", "FEE_REVENUE", "SUSPENSE", "MERCHANT_PAYABLE"],
        ),
        ("accounts", "normal_side", ["DEBIT", "CREDIT"]),
        ("accounts", "currency", ["EUR", "USD", "JPY"]),
        ("journal_entries", "entry_type", ["CAPTURE", "SETTLEMENT", "PAYOUT", "REVERSAL"]),
        ("journal_entries", "currency", ["EUR", "USD", "JPY"]),
        ("journal_lines", "side", ["DEBIT", "CREDIT"]),
    ],
)
def test_every_value_of_the_spec_is_accepted(table: str, column: str, values: list[str]) -> None:
    for value in values:
        assert parse(table, IMAGES[table] | {column: value})[column] == value


def test_every_mistake_of_a_row_is_in_the_reason_and_c1_goes_first() -> None:
    with pytest.raises(ContractBroken) as refused:
        parse("journal_lines", IMAGES["journal_lines"] | {"side": "BOTH", "line_no": "1"})
    assert refused.value.check == "C1"
    assert "side is 'BOTH'" in refused.value.reason
    assert "line_no is '1'" in refused.value.reason


def test_a_value_from_the_source_is_cut_and_cannot_break_a_message() -> None:
    # The writer of a row chooses the text. It must not look like a line of the message itself.
    assert shown("a\nentry fine") == r"'a\nentry fine'"
    long = shown("x" * 5000)
    assert len(long) < 150
    assert long.endswith("... (5002 characters)")
    with pytest.raises(ContractBroken) as broken:
        parse("journal_entries", IMAGES["journal_entries"] | {"entry_type": "x" * 5000})
    assert len(broken.value.reason) < 300
