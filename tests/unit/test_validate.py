"""C1 to C3 on whole source transactions: which are applied, which go to quarantine, and why."""

from __future__ import annotations

from collections.abc import Sequence
from itertools import permutations
from uuid import UUID

import pytest

from lake.applier.assembly import ChangeEvent, SourceTransaction, UnsupportedChange, assemble
from lake.applier.quarantine import Rejected
from lake.applier.validate import validate
from tests.fixtures.images import ACCOUNT, CHECKPOINT, ENTRY, IMAGES, LINE, Image, event, transaction
from tests.fixtures.recording import bronze_rows


def entry_id(number: int) -> str:
    return str(UUID(int=number))


def new_account(account_id: int, **changed: object) -> ChangeEvent:
    return event("accounts", "c", ACCOUNT | {"id": account_id} | changed, key=f'{{"id":{account_id}}}')


def new_entry(number: int, **changed: object) -> ChangeEvent:
    image = ENTRY | {"id": entry_id(number), "business_key": f"key:{number}"} | changed
    return event("journal_entries", "c", image, key=f'{{"id":"{entry_id(number)}"}}')


def new_line(line_id: int, number: int, account_id: int = 1, **changed: object) -> ChangeEvent:
    image = LINE | {"id": line_id, "entry_id": entry_id(number), "account_id": account_id} | changed
    return event("journal_lines", "c", image, key=f'{{"id":{line_id}}}')


def reversal(number: int, of: int | None) -> ChangeEvent:
    names = None if of is None else entry_id(of)
    return new_entry(number, entry_type="REVERSAL", reverses_entry_id=names)


def tx(number: int, *events: ChangeEvent) -> SourceTransaction:
    return transaction(*events, tx=number, end_lsn=number * 100)


def judge(
    transactions: Sequence[SourceTransaction], entries: Sequence[int] = (), accounts: Sequence[int] = (1, 2)
) -> tuple[list[int], dict[int, str]]:
    """The accepted transaction ids in order, and the check that rejected each of the others."""
    accepted, rejected = validate(transactions, {entry_id(n) for n in entries}, set(accounts))
    # Every transaction is in exactly one of the two lists, whole.
    assert sorted([*accepted, *(r.transaction for r in rejected)], key=lambda t: t.end_lsn) == list(
        transactions
    )
    return [t.source_tx_id for t in accepted], {r.transaction.source_tx_id: r.rejected_by for r in rejected}


def only_rejection(broken: SourceTransaction, entries: Sequence[int] = ()) -> Rejected:
    accepted, rejected = validate([broken], {entry_id(n) for n in entries}, {1, 2})
    assert accepted == []
    assert len(rejected) == 1
    assert rejected[0].transaction is broken
    return rejected[0]


def test_nothing_to_validate() -> None:
    assert validate([], set(), set()) == ([], [])


def test_the_whole_recording_is_accepted_in_commit_order() -> None:
    transactions = assemble(bronze_rows(), cursor=0)
    assert transactions
    assert validate(transactions, set(), set()) == (transactions, [])


# --- C1 and C2


def test_one_bad_row_rejects_its_whole_transaction_and_no_other() -> None:
    accepted, rejected = judge(
        [
            tx(1, new_entry(1), new_line(1, 1), new_line(2, 1)),
            tx(2, new_entry(2), new_line(3, 2), new_line(4, 2, amount_minor=0)),
            tx(3, new_entry(3), new_line(5, 3, line_no="1"), new_line(6, 3)),
            tx(4, new_entry(4), new_line(7, 4), new_line(8, 4)),
        ]
    )
    assert accepted == [1, 4]
    assert rejected == {2: "C2", 3: "C1"}


def test_the_reason_names_the_table_the_key_and_the_mistake() -> None:
    rejected = only_rejection(tx(1, new_entry(1), new_line(7, 1, amount_minor=-5)))
    assert rejected.rejected_by == "C2"
    assert rejected.reason == 'journal_lines {"id":7}: amount_minor is -5: Input should be greater than 0'


@pytest.mark.parametrize("table", IMAGES)
def test_an_insert_without_a_new_row_image_is_c1(table: str) -> None:
    rejected = only_rejection(tx(1, event(table, "c", None, key="k")))
    assert (rejected.rejected_by, rejected.reason) == ("C1", f"{table} k: no new row image")


def test_an_update_without_a_new_row_image_is_c1() -> None:
    assert only_rejection(tx(1, event("accounts", "u", None, before=ACCOUNT))).rejected_by == "C1"


@pytest.mark.parametrize(
    ("changed", "check"), [({"balance_minor": 1.5}, "C1"), ({"currency": "GBP"}, "C2")], ids=["C1", "C2"]
)
@pytest.mark.parametrize("side", ["before", "after"])
def test_both_images_of_an_account_update_are_parsed(side: str, changed: Image, check: str) -> None:
    # I7 subtracts the old balance from the new one, so the old image has to be sound too.
    images = {"before": ACCOUNT, "after": ACCOUNT | {"version": 1}}
    images[side] = images[side] | changed
    update = event("accounts", "u", images["after"], before=images["before"], key="k")

    rejected = only_rejection(tx(1, update))

    assert rejected.rejected_by == check
    assert rejected.reason.startswith("accounts k, old row: " if side == "before" else "accounts k: ")


def test_a_malformed_checkpoint_is_rejected_too() -> None:
    assert judge([tx(1, event("source_checkpoints", "c", CHECKPOINT | {"totals": "{"}))]) == ([], {1: "C1"})


def test_a_new_column_in_the_source_changes_nothing() -> None:
    assert judge([tx(1, new_entry(1, memo=None), new_line(1, 1, memo="new"))]) == ([1], {})


# --- C3


def test_a_line_may_use_what_is_published() -> None:
    assert judge([tx(1, new_line(1, 9, account_id=2))], entries=[9]) == ([1], {})


@pytest.mark.parametrize(
    ("broken", "reason"),
    [
        (new_line(1, 9), f"entry {entry_id(9)} does not exist"),
        (new_line(1, 5, account_id=-1), "account -1 does not exist"),
    ],
    ids=["entry", "account"],
)
def test_a_line_on_something_that_does_not_exist_is_c3(broken: ChangeEvent, reason: str) -> None:
    rejected = only_rejection(tx(1, new_line(2, 5), broken), entries=[5])
    assert (rejected.rejected_by, rejected.reason) == ("C3", f'journal_lines {{"id":1}}: {reason}')


def test_a_line_may_use_an_entry_and_an_account_of_an_earlier_transaction() -> None:
    assert judge([tx(1, new_account(7)), tx(2, new_entry(1)), tx(3, new_line(1, 1, account_id=7))]) == (
        [1, 2, 3],
        {},
    )


def test_what_a_later_transaction_creates_does_not_exist_yet() -> None:
    assert judge([tx(1, new_entry(1), new_line(1, 1, account_id=7)), tx(2, new_account(7))]) == (
        [2],
        {1: "C3"},
    )
    assert judge([tx(1, reversal(2, of=1)), tx(2, new_entry(1))]) == ([2], {1: "C3"})


def test_inside_one_transaction_the_order_does_not_matter() -> None:
    events = [new_account(7), new_entry(1), new_line(1, 1, account_id=7), reversal(2, of=1)]
    for order in permutations(events):
        assert judge([tx(1, *order)]) == ([1], {})


def test_the_rows_of_a_rejected_transaction_do_not_exist_for_later_ones() -> None:
    accepted, rejected = judge(
        [
            tx(1, new_account(7), new_entry(1), new_line(1, 1, amount_minor=0)),
            tx(2, new_line(2, 1)),
            tx(3, new_entry(3), new_line(3, 3, account_id=7)),
            tx(4, new_entry(4), new_line(4, 4)),
        ]
    )
    assert accepted == [4]
    assert rejected == {1: "C2", 2: "C3", 3: "C3"}


def test_an_update_does_not_make_an_account_exist() -> None:
    # The insert of account 7 went to quarantine. Its later updates still arrive.
    update = event("accounts", "u", ACCOUNT | {"id": 7, "version": 1}, before=ACCOUNT | {"id": 7})
    transactions = [
        tx(1, new_account(7, code="?")),
        tx(2, new_entry(1), new_line(1, 1, account_id=7), update),
    ]
    assert judge(transactions) == ([], {1: "C1", 2: "C3"})


def test_a_reversal_of_a_known_entry_is_accepted() -> None:
    assert judge([tx(1, reversal(2, of=9))], entries=[9]) == ([1], {})
    assert judge([tx(1, new_entry(1)), tx(2, reversal(2, of=1))]) == ([1, 2], {})


def test_a_reversal_of_a_quarantined_entry_is_quarantined_and_so_on_down_the_chain() -> None:
    accepted, rejected = judge(
        [
            tx(1, new_entry(1), new_line(1, 1, account_id=-1)),
            tx(2, reversal(2, of=1), new_line(2, 2)),
            tx(3, new_entry(5), new_line(3, 5)),
            tx(4, reversal(3, of=2), new_line(4, 3)),
        ]
    )
    assert accepted == [3]
    assert rejected == {1: "C3", 2: "C3", 4: "C3"}


@pytest.mark.parametrize(
    ("broken", "reason"),
    [
        (reversal(2, of=9), f"it reverses entry {entry_id(9)}, which does not exist"),
        (reversal(2, of=None), "it is a REVERSAL and names no entry"),
        (reversal(2, of=2), "it reverses itself"),
        # The rule is about the reference, whatever the type of the entry says.
        (
            new_entry(2, reverses_entry_id=entry_id(9)),
            f"it reverses entry {entry_id(9)}, which does not exist",
        ),
        (new_entry(2, reverses_entry_id=entry_id(2)), "it reverses itself"),
    ],
    ids=["unknown", "names none", "itself", "unknown, by type", "itself, by type"],
)
def test_a_reversal_without_a_real_entry_is_c3(broken: ChangeEvent, reason: str) -> None:
    rejected = only_rejection(tx(1, broken))
    assert rejected.rejected_by == "C3"
    assert rejected.reason == f'journal_entries {{"id":"{entry_id(2)}"}}: {reason}'


def test_the_published_sets_are_not_changed() -> None:
    entries, accounts = {entry_id(9)}, {1}
    validate([tx(1, new_account(7), new_entry(1), new_line(1, 1))], entries, accounts)
    assert (entries, accounts) == ({entry_id(9)}, {1})


@pytest.mark.parametrize(
    ("table", "op"), [("journal_lines", "d"), ("accounts", "t"), ("journal_entries", "u")]
)
def test_an_illegal_change_is_neither_accepted_nor_quarantined(table: str, op: str) -> None:
    # C4 blocks the run before this. If it ever did not, quarantine would hide the change. The bad
    # row in front of it must not get the transaction quarantined first.
    broken = tx(1, new_line(1, 1, amount_minor=0), event(table, op, None, before=IMAGES[table]))
    with pytest.raises(UnsupportedChange, match=f"source transaction 10: op '{op}' on table '{table}'"):
        validate([broken], set(), {1})
