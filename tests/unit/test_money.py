from __future__ import annotations

import pytest
from hypothesis import given
from hypothesis import strategies as st

from source.seeder.money import CREDIT, DEBIT, balance_change, capture_fee_minor


@pytest.mark.parametrize(
    ("amount_minor", "fee_minor"),
    [(2, 1), (34, 1), (68, 1), (69, 2), (100, 2), (1_000, 29), (10_000, 290), (9_999, 289), (50_000, 1_450)],
)
def test_the_capture_fee_is_2_9_percent_rounded_down_and_at_least_one(
    amount_minor: int, fee_minor: int
) -> None:
    assert capture_fee_minor(amount_minor) == fee_minor


@pytest.mark.parametrize("amount_minor", [1, 0, -100])
def test_a_capture_too_small_to_split_is_refused(amount_minor: int) -> None:
    with pytest.raises(ValueError, match="at least 2 minor units"):
        capture_fee_minor(amount_minor)


@given(st.integers(min_value=2, max_value=10**15))
def test_fee_and_merchant_share_are_both_positive_integers(amount_minor: int) -> None:
    fee_minor = capture_fee_minor(amount_minor)
    assert type(fee_minor) is int
    assert 1 <= fee_minor < amount_minor


def test_a_line_on_the_normal_side_raises_the_balance_and_the_other_side_lowers_it() -> None:
    assert balance_change(DEBIT, DEBIT, 70) == 70
    assert balance_change(DEBIT, CREDIT, 70) == -70
    assert balance_change(CREDIT, CREDIT, 70) == 70
    assert balance_change(CREDIT, DEBIT, 70) == -70
