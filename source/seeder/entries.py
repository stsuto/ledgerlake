"""The four entry types of SPEC.md, "Seeder", as plain values. Nothing here touches a database."""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from source.seeder.money import CREDIT, DEBIT, capture_fee_minor

CAPTURE = "CAPTURE"
SETTLEMENT = "SETTLEMENT"
PAYOUT = "PAYOUT"
REVERSAL = "REVERSAL"

# Every entry that fault injection writes has a business key with this prefix, so that the
# seeder can refuse to reverse it.
FAULT_KEY_PREFIX = "fault:"


@dataclass(frozen=True)
class Line:
    account_id: int
    side: str
    amount_minor: int


@dataclass(frozen=True)
class Entry:
    id: uuid.UUID
    entry_type: str
    business_key: str
    currency: str
    lines: tuple[Line, ...]
    reverses_entry_id: uuid.UUID | None = None


@dataclass(frozen=True)
class PlatformAccounts:
    """The ids of the platform's own accounts in one currency that the seeder posts to."""

    currency: str
    processor_receivable: int
    bank_cash: int
    fee_revenue: int


def capture(
    entry_id: uuid.UUID, platform: PlatformAccounts, merchant_account_id: int, amount_minor: int
) -> Entry:
    """A card payment was captured: the processor owes the platform, the platform owes the
    merchant the amount less the fee."""
    fee_minor = capture_fee_minor(amount_minor)
    return Entry(
        id=entry_id,
        entry_type=CAPTURE,
        business_key=f"capture:{entry_id}",
        currency=platform.currency,
        lines=(
            Line(platform.processor_receivable, DEBIT, amount_minor),
            Line(merchant_account_id, CREDIT, amount_minor - fee_minor),
            Line(platform.fee_revenue, CREDIT, fee_minor),
        ),
    )


def settlement(entry_id: uuid.UUID, platform: PlatformAccounts, amount_minor: int) -> Entry:
    """The processor paid the platform: cash in the bank, less owed by the processor."""
    return Entry(
        id=entry_id,
        entry_type=SETTLEMENT,
        business_key=f"settlement:{entry_id}",
        currency=platform.currency,
        lines=(
            Line(platform.bank_cash, DEBIT, amount_minor),
            Line(platform.processor_receivable, CREDIT, amount_minor),
        ),
    )


def payout(
    entry_id: uuid.UUID, platform: PlatformAccounts, merchant_account_id: int, amount_minor: int
) -> Entry:
    """The platform paid the merchant: less owed to the merchant, less cash in the bank."""
    return Entry(
        id=entry_id,
        entry_type=PAYOUT,
        business_key=f"payout:{entry_id}",
        currency=platform.currency,
        lines=(
            Line(merchant_account_id, DEBIT, amount_minor),
            Line(platform.bank_cash, CREDIT, amount_minor),
        ),
    )


def reversal(entry_id: uuid.UUID, original: Entry) -> Entry:
    """The mirror image of an earlier entry: every debit becomes a credit and the reverse.

    The business key is built from the id of the reversed entry, not from this entry's own id.
    Two connections that reverse the same entry therefore meet on the unique key, and the
    second one stops (SPEC.md, "Seeder").
    """
    if original.entry_type == REVERSAL:
        raise ValueError(f"entry {original.id} is itself a reversal; the seeder does not reverse those")
    if original.business_key.startswith(FAULT_KEY_PREFIX):
        raise ValueError(f"entry {original.id} was injected as a fault; the seeder never reverses those")
    return Entry(
        id=entry_id,
        entry_type=REVERSAL,
        business_key=f"reversal:{original.id}",
        currency=original.currency,
        lines=tuple(
            Line(line.account_id, CREDIT if line.side == DEBIT else DEBIT, line.amount_minor)
            for line in original.lines
        ),
        reverses_entry_id=original.id,
    )
