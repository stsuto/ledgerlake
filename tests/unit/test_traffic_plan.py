from __future__ import annotations

from source.seeder.traffic import CURRENCIES, Operation, plan_traffic


def flat(plan: list[list[Operation]]) -> list[Operation]:
    return [operation for operations in plan for operation in operations]


def test_the_same_seed_gives_the_same_plan() -> None:
    first = plan_traffic(7, connections=4, operations_per_connection=50, merchants=3)
    again = plan_traffic(7, connections=4, operations_per_connection=50, merchants=3)
    assert first == again


def test_another_seed_gives_another_plan() -> None:
    first = plan_traffic(7, connections=4, operations_per_connection=50, merchants=3)
    other = plan_traffic(8, connections=4, operations_per_connection=50, merchants=3)
    assert first != other


def test_the_plan_has_the_asked_shape_and_all_four_kinds() -> None:
    plan = plan_traffic(1, connections=4, operations_per_connection=100, merchants=3)
    assert [len(operations) for operations in plan] == [100, 100, 100, 100]
    operations = flat(plan)
    assert {operation.kind for operation in operations} == {"CAPTURE", "SETTLEMENT", "PAYOUT", "REVERSAL"}
    assert len({operation.entry_id for operation in operations}) == 400
    assert {operation.currency for operation in operations} == set(CURRENCIES)
    assert len({o.merchant_id for o in operations if o.merchant_id is not None}) == 3


def test_a_reversal_names_a_planned_entry_that_is_not_a_reversal() -> None:
    operations = flat(plan_traffic(3, connections=4, operations_per_connection=100, merchants=3))
    by_id = {operation.entry_id: operation for operation in operations}
    reversals = [operation for operation in operations if operation.kind == "REVERSAL"]
    assert reversals
    for operation in reversals:
        assert operation.reverses_entry_id is not None
        original = by_id[operation.reverses_entry_id]
        assert original.kind != "REVERSAL"
        assert original.currency == operation.currency


def test_some_entries_are_planned_to_be_reversed_twice() -> None:
    # The case the unique business key of a reversal exists for.
    operations = flat(plan_traffic(3, connections=4, operations_per_connection=100, merchants=3))
    targets = [o.reverses_entry_id for o in operations if o.kind == "REVERSAL"]
    assert len(set(targets)) < len(targets)


def test_amounts_are_positive_integers() -> None:
    for operation in flat(plan_traffic(5, connections=2, operations_per_connection=200, merchants=2)):
        if operation.kind != "REVERSAL":
            assert type(operation.amount_minor) is int
            assert operation.amount_minor >= 100
