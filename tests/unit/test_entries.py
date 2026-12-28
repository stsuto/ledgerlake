from __future__ import annotations

import uuid

import pytest

from source.seeder import entries
from source.seeder.entries import Entry, Line, PlatformAccounts
from source.seeder.money import CREDIT, DEBIT

PLATFORM = PlatformAccounts(currency="EUR", processor_receivable=1, bank_cash=2, fee_revenue=3)
MERCHANT_ACCOUNT = 40
ENTRY_ID = uuid.UUID("11111111-1111-4111-8111-111111111111")


def totals(entry: Entry) -> tuple[int, int]:
    debit = sum(line.amount_minor for line in entry.lines if line.side == DEBIT)
    credit = sum(line.amount_minor for line in entry.lines if line.side == CREDIT)
    return debit, credit


def test_capture() -> None:
    entry = entries.capture(ENTRY_ID, PLATFORM, MERCHANT_ACCOUNT, 10_000)
    assert entry.entry_type == "CAPTURE"
    assert entry.business_key == f"capture:{ENTRY_ID}"
    assert entry.lines == (
        Line(1, DEBIT, 10_000),
        Line(MERCHANT_ACCOUNT, CREDIT, 9_710),
        Line(3, CREDIT, 290),
    )
    assert totals(entry) == (10_000, 10_000)


def test_settlement() -> None:
    entry = entries.settlement(ENTRY_ID, PLATFORM, 5_000)
    assert entry.entry_type == "SETTLEMENT"
    assert entry.lines == (Line(2, DEBIT, 5_000), Line(1, CREDIT, 5_000))


def test_payout() -> None:
    entry = entries.payout(ENTRY_ID, PLATFORM, MERCHANT_ACCOUNT, 700)
    assert entry.entry_type == "PAYOUT"
    assert entry.lines == (Line(MERCHANT_ACCOUNT, DEBIT, 700), Line(2, CREDIT, 700))


def test_a_reversal_mirrors_every_line_and_is_keyed_by_the_reversed_entry() -> None:
    original = entries.capture(ENTRY_ID, PLATFORM, MERCHANT_ACCOUNT, 10_000)
    reversal_id = uuid.uuid4()
    entry = entries.reversal(reversal_id, original)
    assert entry.id == reversal_id
    assert entry.entry_type == "REVERSAL"
    assert entry.business_key == f"reversal:{ENTRY_ID}"
    assert entry.reverses_entry_id == ENTRY_ID
    assert entry.currency == "EUR"
    assert entry.lines == (Line(1, CREDIT, 10_000), Line(MERCHANT_ACCOUNT, DEBIT, 9_710), Line(3, DEBIT, 290))


def test_the_seeder_does_not_reverse_a_reversal() -> None:
    first = entries.reversal(uuid.uuid4(), entries.settlement(ENTRY_ID, PLATFORM, 100))
    with pytest.raises(ValueError, match="is itself a reversal"):
        entries.reversal(uuid.uuid4(), first)


def test_the_seeder_never_reverses_an_injected_entry() -> None:
    injected = Entry(
        ENTRY_ID, "CAPTURE", f"fault:unbalanced:{ENTRY_ID}", "EUR", (Line(1, DEBIT, 5), Line(2, CREDIT, 4))
    )
    with pytest.raises(ValueError, match="injected as a fault"):
        entries.reversal(uuid.uuid4(), injected)
