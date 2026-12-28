"""Money math of the seeder. Integers in minor units only."""

from __future__ import annotations

DEBIT = "DEBIT"
CREDIT = "CREDIT"

# The platform keeps 2.9 % of a capture. 10,000 basis points are 100 %.
CAPTURE_FEE_BASIS_POINTS = 290


def capture_fee_minor(amount_minor: int) -> int:
    """The fee on a capture: 2.9 % rounded down, and at least one minor unit.

    A capture credits the merchant with the rest, and a line amount must be positive, so the
    smallest capture is two minor units: one for the fee and one for the merchant.
    """
    if amount_minor < 2:
        raise ValueError(f"a capture needs at least 2 minor units, got {amount_minor}")
    return max(1, amount_minor * CAPTURE_FEE_BASIS_POINTS // 10_000)


def balance_change(normal_side: str, line_side: str, amount_minor: int) -> int:
    """How one line changes the balance of its account.

    A balance is expressed on the account's normal side: a line on that side raises it, a line
    on the other side lowers it.
    """
    return amount_minor if line_side == normal_side else -amount_minor
