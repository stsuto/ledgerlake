"""The incident report: which source transactions a failure comes from, whether `resolve` can clear
it (the table in SPEC.md, "Blocked runs and quarantine"), and what the two files say."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from lake.applier.assembly import ChangeEvent, SourceTransaction
from lake.applier.quarantine import Rejected
from lake.audit import incident as incident_module
from lake.audit.findings import CanResolve, Finding, explain
from lake.audit.gate import CHANGE_CHECK, CHECKS, CheckResult
from lake.audit.incident import RULES, Incident, write_report
from lake.audit.incident_text import MAX_ROWS
from lake.audit.source_schema import CHECK as SCHEMA_CHECK
from lake.tables import LakeNames

Row = dict[str, Any]
YES, IN_PART, WITH_ANOTHER, NO = (
    CanResolve.YES,
    CanResolve.IN_PART,
    CanResolve.WITH_ANOTHER_CHECK,
    CanResolve.NO,
)


def insert(source_tx_id: int, table: str, **image: Any) -> ChangeEvent:
    key = json.dumps({"id": image["id"]})
    return ChangeEvent(table, "c", source_tx_id, source_tx_id, key, None, image)


def entry(source_tx_id: int, entry_id: str, currency: str = "EUR") -> ChangeEvent:
    return insert(source_tx_id, "journal_entries", id=entry_id, currency=currency)


def line(source_tx_id: int, line_id: int, entry_id: str, account_id: int) -> ChangeEvent:
    return insert(source_tx_id, "journal_lines", id=line_id, entry_id=entry_id, account_id=account_id)


def transaction(*events: ChangeEvent) -> SourceTransaction:
    return SourceTransaction(events[0].source_tx_id, events[0].source_tx_id * 10, events)


def change(
    source_tx_id: int, op: str, table: str = "journal_lines", before: Row | None = None, **after: Any
) -> ChangeEvent:
    """A change that C4 refuses. A truncate has no key and no row images."""
    if op != "t" and before is None:
        before = {"id": 1, "entry_id": "a", "account_id": 1}
    return ChangeEvent(table, op, source_tx_id, source_tx_id, None, before, after or None)


# In commit order, which is not the order of the ids. Transaction 5 adds a line to the entry of 9.
TRANSACTIONS = [
    transaction(entry(9, "a"), line(9, 1, "a", 1), line(9, 2, "a", 2)),
    transaction(line(5, 3, "a", 3)),
    transaction(entry(6, "b", "USD"), line(6, 4, "b", 1)),
    transaction(entry(7, "c"), line(7, 5, "c", 4)),
]


def unbalanced(entry_id: str) -> Row:
    return {"entry_id": entry_id, "debits": 100, "credits": 97, "lines_in_another_currency": 0}


def failed(check: str, *rows: Row) -> CheckResult:
    return CheckResult(check, list(rows) or [{"total": "lines", "silver": 1, "checkpoint": 2}])


def find(
    *checks: CheckResult,
    transactions: list[SourceTransaction] = TRANSACTIONS,
    published_lines: dict[str, set[int]] | None = None,
) -> dict[str, Finding]:
    return {finding.check: finding for finding in explain(checks, transactions, published_lines or {})}


@pytest.mark.parametrize(
    ("check", "row", "source_txs"),
    [
        # Whoever wrote the entry, and whoever wrote a line of it.
        ("I1", unbalanced("a"), [9, 5]),
        ("I2", {"entry_id": "b", "lines": 1}, [6]),
        # The entries themselves. A line that was added to one of them is another matter.
        ("I3", {"business_key": "k", "copies": 2, "entry_ids": ["a", "c"]}, [9, 7]),
        ("I4", {"reversed_entry_id": "a", "reversals": 2, "reversing_entry_ids": ["b", "c"]}, [6, 7]),
        ("I5", {"account_id": 1, "available": -1}, [9, 6]),
        ("I7", {"source_tx_id": 5, "account_id": 3}, [5]),
    ],
)
def test_a_failure_of_the_data_names_its_source_transactions_in_commit_order(
    check: str, row: Row, source_txs: list[int]
) -> None:
    finding = find(failed(check, row))[check]
    assert finding.sources == [source_txs]
    assert finding.to_resolve == source_txs
    assert finding.can_resolve is YES


def test_i6_names_the_transactions_of_the_unbalanced_entries_in_its_currency() -> None:
    i1 = failed("I1", unbalanced("b"), unbalanced("c"))
    findings = find(i1, failed("I6", {"currency": "EUR"}, {"currency": "USD"}))
    assert findings["I6"].sources == [[7], [6]]
    assert findings["I6"].can_resolve is YES


def test_i6_does_not_name_an_entry_that_is_balanced_and_fails_i1_for_another_reason() -> None:
    other_reason = {"entry_id": "c", "debits": 5, "credits": 5, "lines_in_another_currency": 1}
    findings = find(failed("I1", unbalanced("a"), other_reason), failed("I6", {"currency": "EUR"}))
    assert findings["I6"].sources == [[9, 5]]


def test_i6_names_a_line_on_an_entry_whose_currency_the_run_does_not_know() -> None:
    late_line = [transaction(line(8, 6, "old", 1))]
    findings = find(
        failed("I1", unbalanced("old")), failed("I6", {"currency": "JPY"}), transactions=late_line
    )
    assert findings["I6"].sources == [[8]]


@pytest.mark.parametrize(
    ("check", "row"),
    [
        ("I1", unbalanced("old")),
        ("I2", {"entry_id": "old"}),
        ("I3", {"business_key": "k", "entry_ids": ["old", "older"]}),
        ("I4", {"reversed_entry_id": "a", "reversing_entry_ids": ["old", "older"]}),
        ("I5", {"account_id": 99}),
        ("I6", {"currency": "EUR"}),
    ],
)
def test_a_row_that_an_earlier_run_published_cannot_be_resolved(check: str, row: Row) -> None:
    finding = find(failed(check, row))[check]
    assert (finding.can_resolve, finding.sources, finding.to_resolve) == (NO, [[]], [])
    assert "published by an earlier run" in finding.why


def test_a_check_with_rows_of_this_run_and_of_an_earlier_one_can_be_cleared_in_part() -> None:
    finding = find(failed("I1", unbalanced("c"), unbalanced("old")))["I1"]
    assert (finding.can_resolve, finding.sources, finding.to_resolve) == (IN_PART, [[7], []], [7])
    assert "fail again on 1 of its 2 rows" in finding.why


@pytest.mark.parametrize("check", ["I3", "I4"])
def test_one_of_two_entries_that_exclude_each_other_may_stay(check: str) -> None:
    def row(*entry_ids: str) -> Row:
        return {"entry_ids": list(entry_ids), "reversing_entry_ids": list(entry_ids)}

    both_of_this_run = find(failed(check, row("a", "c")))[check]
    assert both_of_this_run.to_resolve == [9, 7]
    assert "Do not resolve all" in both_of_this_run.why

    # The published one stays anyway, so there is nothing to choose.
    one_of_this_run = find(failed(check, row("old", "c")))[check]
    assert (one_of_this_run.can_resolve, one_of_this_run.to_resolve) == (YES, [7])
    assert "Do not resolve all" not in one_of_this_run.why


def test_one_source_transaction_is_enough_to_clear_an_account_from_i5() -> None:
    assert "One source transaction is enough" in find(failed("I5", {"account_id": 1}))["I5"].why


def test_c4_can_be_cleared_unless_it_is_a_truncate() -> None:
    delete, truncate = change(3, "d"), change(4, "t")
    transactions = [transaction(delete), transaction(truncate)]
    of_3, of_4 = {"source_tx_id": 3, "op": "d"}, {"source_tx_id": 4, "op": "t"}

    only_delete = find(failed("C4", of_3), transactions=transactions)["C4"]
    assert (only_delete.can_resolve, only_delete.to_resolve) == (YES, [3])

    only_truncate = find(failed("C4", of_4), transactions=transactions)["C4"]
    assert (only_truncate.can_resolve, only_truncate.sources, only_truncate.to_resolve) == (NO, [[4]], [])
    assert "no row images" in only_truncate.why

    both = find(failed("C4", of_3, of_4), transactions=transactions)["C4"]
    assert (both.can_resolve, both.sources, both.to_resolve) == (IN_PART, [[3], [4]], [3])
    assert "fail again on 1 of its 2 rows" in both.why
    assert "no row images" in both.why


def test_a_delete_in_the_same_source_transaction_as_a_truncate_cannot_be_cleared() -> None:
    mixed = [transaction(change(3, "d"), change(3, "t"))]
    rows = [{"source_tx_id": 3, "op": "d"}, {"source_tx_id": 3, "op": "t"}]
    finding = find(failed("C4", *rows), transactions=mixed)["C4"]
    assert (finding.can_resolve, finding.to_resolve) == (NO, [])


def test_c4_survives_a_row_image_that_no_contract_has_judged() -> None:
    malformed = insert(3, "journal_lines", id=None)
    transactions = [transaction(malformed, change(3, "d"))]
    assert find(failed("C4", {"source_tx_id": 3}), transactions=transactions)["C4"].to_resolve == [3]


ENTRY = {"id": "a", "currency": "EUR", "metadata": "{}"}
ENTRIES = "journal_entries"


@pytest.mark.parametrize(
    ("changes", "can_resolve", "reason"),
    [
        ([change(3, "d", ENTRIES, ENTRY)], NO, "not all of its lines"),
        ([change(3, "d", ENTRIES, ENTRY), change(3, "d", before={"id": 1, "entry_id": "b"})], NO, "not all"),
        ([change(3, "d", ENTRIES, ENTRY), change(3, "d", before={"id": 1, "entry_id": "a"})], YES, ""),
        ([change(3, "u", ENTRIES, ENTRY, **(ENTRY | {"currency": "USD"}))], NO, "changes the currency"),
        ([change(3, "u", ENTRIES, ENTRY, **(ENTRY | {"metadata": "1"}))], YES, ""),
        ([change(3, "u", before={"id": 1, "amount_minor": 5}, id=1, amount_minor=6)], YES, ""),
        ([change(3, "d", "accounts", {"id": 1, "currency": "EUR"})], YES, ""),
        ([change(3, "u", "accounts", {"id": 1, "currency": "EUR"}, id=1, currency="USD")], YES, ""),
    ],
    ids=[
        "entry deleted without its lines",
        "entry deleted with the lines of another",
        "entry deleted with its lines",
        "currency of an entry changed",
        "something else of an entry changed",
        "line changed",
        "account deleted",
        "currency of an account changed",
    ],
)
def test_c4_cannot_be_cleared_if_s1_could_not_account_for_the_change(
    changes: list[ChangeEvent], can_resolve: CanResolve, reason: str
) -> None:
    transactions = [transaction(*changes)]
    finding = find(failed("C4", {"source_tx_id": 3}), transactions=transactions)["C4"]
    assert finding.can_resolve is can_resolve
    assert finding.to_resolve == ([3] if can_resolve is YES else [])
    assert reason in finding.why


def deleted_line(source_tx_id: int, line_id: int) -> ChangeEvent:
    return change(source_tx_id, "d", before={"id": line_id, "entry_id": "a"})


@pytest.mark.parametrize(
    ("transactions", "to_resolve"),
    [
        ([transaction(change(3, "d", ENTRIES, ENTRY), deleted_line(3, 1), deleted_line(3, 2))], []),
        (
            [
                transaction(
                    change(3, "d", ENTRIES, ENTRY),
                    *(deleted_line(3, line_id) for line_id in (1, 2, 5)),
                )
            ],
            [3],
        ),
        # The rest of the lines goes in another transaction. S1 compares after both.
        (
            [
                transaction(change(3, "d", ENTRIES, ENTRY), deleted_line(3, 1), deleted_line(3, 2)),
                transaction(deleted_line(4, 5)),
            ],
            [3, 4],
        ),
        # A line that this run brought to an entry that was published before.
        (
            [
                transaction(line(3, 6, "a", 1)),
                transaction(
                    change(4, "d", ENTRIES, ENTRY),
                    *(deleted_line(4, line_id) for line_id in (1, 2, 5)),
                ),
            ],
            [],
        ),
    ],
    ids=["two of three lines", "all three lines", "in two transactions", "a line added by this run"],
)
def test_a_deleted_entry_can_be_cleared_only_if_no_line_of_it_is_left(
    transactions: list[SourceTransaction], to_resolve: list[int]
) -> None:
    """The verifier's finding: with one of three lines left, S1 blocks every run after `resolve`."""
    illegal = [event for tx in transactions for event in tx.events if event.op == "d"]
    rows = [{"source_tx_id": tx} for tx in dict.fromkeys(event.source_tx_id for event in illegal)]
    finding = find(failed("C4", *rows), transactions=transactions, published_lines={"a": {1, 2, 5}})["C4"]
    assert finding.to_resolve == to_resolve


def test_c5_and_i8_can_never_be_cleared() -> None:
    c5 = find(failed("C5", {"table_name": "accounts", "column_name": "code"}), transactions=[])["C5"]
    assert (c5.can_resolve, c5.to_resolve) == (NO, [])
    assert "contract" in c5.why

    # The report still says who wrote the row, because that is where to start looking.
    i8 = find(failed("I8", {"silver_table": "journal_lines", "id": "5", "copies": 2}))["I8"]
    assert (i8.can_resolve, i8.sources, i8.to_resolve) == (NO, [[7]], [])
    assert "applied a row twice" in i8.why


@pytest.mark.parametrize("check", ["S1", "S2"])
def test_s1_and_s2_can_be_cleared_only_with_a_check_that_can(check: str) -> None:
    source_check = failed(check)
    clearable = failed("I1", unbalanced("c"))
    of_earlier_run = failed("I2", {"entry_id": "old"})

    alone = find(source_check)[check]
    assert (alone.can_resolve, alone.to_resolve) == (NO, [])
    assert "fault in the pipeline" in alone.why

    # In any order: the checks run in the order of the gate, and S1 may stand before the others.
    for checks in ([clearable, source_check], [source_check, clearable, of_earlier_run]):
        with_another = find(*checks)[check]
        assert (with_another.can_resolve, with_another.to_resolve) == (WITH_ANOTHER, [])
        assert "once I1 is cleared" in with_another.why

    without_a_clearable_one = find(of_earlier_run, source_check)[check]
    assert without_a_clearable_one.can_resolve is NO
    assert "together with I2" in without_a_clearable_one.why


def test_nothing_can_be_cleared_when_a_row_was_applied_twice(tmp_path: Path) -> None:
    """The second copy of an entry fails I3, and of a reversal I4. The source is sound."""
    checks = [
        failed("I1", unbalanced("c")),
        failed("I3", {"business_key": "k", "entry_ids": ["c", "c"]}),
        failed("I4", {"reversed_entry_id": "a", "reversing_entry_ids": ["c", "c"]}),
        failed("I8", {"silver_table": "journal_entries", "id": "c", "copies": 2}),
        failed("S1"),
    ]
    findings = find(*checks)
    assert {finding.can_resolve for finding in findings.values()} == {NO}
    assert all(finding.to_resolve == [] for finding in findings.values())
    assert all("applied a row twice" in finding.why for finding in findings.values())
    assert findings["I3"].sources == [[7]]  # still named, because that is where to look

    text, content = write(tmp_path, new_incident(*checks))
    assert "ledgerlake resolve" not in text
    assert "`resolve` cannot clear this. The source enforces its primary keys" in text
    assert "logs --tail 100 debezium bronze-writer" in text
    assert not any(check["resolvable"] for check in content["failed_checks"])


# The report


def new_incident(*checks: CheckResult, **changed: Any) -> Incident:
    names = LakeNames("_x")
    given: dict[str, Any] = {
        "run_id": "run1",
        "names": names,
        "reason": "failed checks: ...",
        "checks": checks,
        "cursor": 77,
        "checkpoint_id": "c-id",
        "checkpoint_lsn": 99,
        "transactions": TRANSACTIONS,
        "targets": dict(zip(names.silver, (11, 12, 13), strict=True)),
    }
    return Incident(**(given | changed))


SCHEMA_ROW = {"table_name": "accounts", "column_name": "code", "expected": "text NOT NULL", "found": None}
SCHEMA_INCIDENT: dict[str, Any] = {
    "checkpoint_id": None,
    "checkpoint_lsn": None,
    "transactions": (),
    "targets": {},
}


def write(directory: Path, incident: Incident) -> tuple[str, dict[str, Any]]:
    path = write_report(incident, directory)
    assert path == directory / f"{incident.run_id}.md"
    content: dict[str, Any] = json.loads(path.with_suffix(".json").read_text(encoding="utf-8"))
    return path.read_text(encoding="utf-8"), content


def test_every_check_that_can_block_a_run_has_a_rule_in_words() -> None:
    assert {*CHECKS, CHANGE_CHECK, SCHEMA_CHECK} <= RULES.keys()


def test_the_json_file_holds_all_that_a_person_needs(tmp_path: Path) -> None:
    rejected = Rejected(TRANSACTIONS[1], "C3", "no account 3")
    _, content = write(
        tmp_path,
        new_incident(
            failed("I1", unbalanced("c")),
            CheckResult("I8", []),
            failed("S1"),
            failed("I2", {"entry_id": "old"}),
            quarantined=[rejected],
            degraded_accounts=[3],
        ),
    )
    assert (content["run_id"], content["checkpoint_id"], content["started_after_lsn"]) == ("run1", "c-id", 77)
    assert content["passed_checks"] == ["I8"]
    assert content["branch"] == "audit_run1"
    assert content["snapshots"] == {
        "silver_x.accounts": 11,
        "silver_x.journal_entries": 12,
        "silver_x.journal_lines": 13,
    }
    assert content["quarantined"] == [{"source_tx_id": 5, "rejected_by": "C3", "reason": "no account 3"}]
    assert content["degraded_accounts"] == [3]
    i1, s1, i2 = content["failed_checks"]
    assert [check["resolvable"] for check in (i1, s1, i2)] == [True, True, False]
    assert [check["source_transactions"] for check in (i1, s1, i2)] == [[7], [], []]
    assert (i1["check"], i1["can_resolve"], i1["rule"]) == ("I1", "yes", RULES["I1"])
    assert i1["offending"] == [{"row": unbalanced("c"), "source_transactions": [7]}]
    assert i1["resolve_commands"] == ['uv run ledgerlake resolve --source-tx 7 --reason "..."']
    assert i1["command"] == f'uv run python -m lake.query "{i1["query"]}"'
    assert (s1["check"], s1["can_resolve"], s1["resolve_commands"]) == ("S1", "only with another check", [])


def test_the_text_starts_with_what_failed_and_what_to_do(tmp_path: Path) -> None:
    text, content = write(tmp_path, new_incident(failed("I1", unbalanced("c")), failed("S1")))
    conclusion, _ = text.split("## Failed checks")
    assert conclusion.startswith("# Run run1 was blocked: I1, S1 failed\n")
    assert "`resolve` can clear this. Look at source transaction 7, which is behind I1." in conclusion
    [command] = content["failed_checks"][0]["resolve_commands"]
    assert f"{command}\nuv run ledgerlake run" in conclusion


@pytest.mark.parametrize(
    ("checks", "conclusion"),
    [
        ([failed("S1")], "`resolve` cannot clear this. No C or I check fails"),
        (
            [failed("I1", unbalanced("c"), unbalanced("old")), failed("I2", {"entry_id": "c"})],
            "`resolve` can clear only a part of this. I1 will still fail",
        ),
        (
            [failed("I3", {"business_key": "k", "entry_ids": ["a", "c"]})],
            "Look at source transactions 9, 7. Each failed check says which of them to clear.",
        ),
    ],
    ids=["nothing to clear", "not everything", "several transactions"],
)
def test_the_conclusion_does_not_promise_too_much(
    tmp_path: Path, checks: list[CheckResult], conclusion: str
) -> None:
    text, _ = write(tmp_path, new_incident(*checks))
    assert conclusion in text.split("## Failed checks")[0]


def test_the_source_transaction_that_most_checks_lead_to_comes_first(tmp_path: Path) -> None:
    """I5 names every transaction with a line on the account, and I1 the one that is unbalanced."""
    incident = new_incident(failed("I1", unbalanced("b")), failed("I5", {"account_id": 1}))
    text, content = write(tmp_path, incident)
    first, second = content["source_transactions_to_look_at"]
    assert (first["source_tx_id"], first["checks"]) == (6, ["I1", "I5"])
    assert (second["source_tx_id"], second["checks"]) == (9, ["I5"])
    conclusion, _ = text.split("## Failed checks")
    assert "Look at source transaction 6, which is behind I1 and I5." in conclusion
    assert "--source-tx 9" not in conclusion


def test_the_text_names_the_branch_the_snapshots_and_the_fate_of_both(tmp_path: Path) -> None:
    text, _ = write(tmp_path, new_incident(failed("I1", unbalanced("c"))))
    assert "`audit_run1`" in text
    assert "| silver_x.journal_lines | 13 |" in text
    assert "The next run drops the branches when it starts. The snapshots stay readable by id" in text


def test_a_failure_of_the_source_alone_says_where_to_look(tmp_path: Path) -> None:
    text, content = write(tmp_path, new_incident(failed("S1"), failed("S2")))
    assert "logs --tail 100 debezium bronze-writer" in text
    assert "pg_replication_slots" in text
    assert "ledgerlake resolve" not in text
    assert content["source_transactions_to_look_at"] == []


def test_the_text_leaves_out_a_part_of_a_long_list_and_says_so(tmp_path: Path) -> None:
    rows = [unbalanced("c") | {"debits": 100_000 + n} for n in range(MAX_ROWS + 5)]
    text, content = write(tmp_path, new_incident(failed("I1", *rows)))
    assert str(100_000 + MAX_ROWS - 1) in text
    assert str(100_000 + MAX_ROWS) not in text
    assert "5 more rows are in the JSON file." in text
    assert [found["row"] for found in content["failed_checks"][0]["offending"]] == rows


def test_a_value_from_the_data_cannot_break_the_table(tmp_path: Path) -> None:
    row = {"business_key": "a|b\nc", "copies": 2, "entry_ids": ["a", "c"], "nothing": None}
    text, content = write(tmp_path, new_incident(failed("I3", row)))
    assert "| a\\|b c | 2 | a, c | NULL | 9, 7 |" in text
    assert content["failed_checks"][0]["offending"][0]["row"] == row


def test_markup_in_a_value_is_shown_and_not_drawn(tmp_path: Path) -> None:
    row = {"business_key": "<b>x</b> `y` [z](http://example.com)", "copies": 2, "entry_ids": ["a"]}
    text, _ = write(tmp_path, new_incident(failed("I3", row)))
    assert r"| &lt;b&gt;x&lt;/b&gt; \`y\` \[z\](http://example.com) |" in text


def test_c5_has_a_query_for_postgres_and_no_branch(tmp_path: Path) -> None:
    text, content = write(tmp_path, new_incident(failed("C5", SCHEMA_ROW), **SCHEMA_INCIDENT))
    [c5] = content["failed_checks"]
    assert c5["command"].startswith("docker compose exec -T source-db psql -U ledger_run -d ledger -c ")
    assert "information_schema.columns" in c5["query"]
    assert (content["branch"], content["snapshots"]) == (None, {})
    assert "no branch and no snapshot" in text
    assert "ledgerlake resolve" not in text


def test_c4_has_no_branch_and_says_what_cannot_be_cleared(tmp_path: Path) -> None:
    transactions = [transaction(change(3, "d")), transaction(change(4, "t"))]
    c4 = failed("C4", {"source_tx_id": 3}, {"source_tx_id": 4})
    text, content = write(tmp_path, new_incident(c4, targets={}, transactions=transactions))
    assert (content["branch"], content["snapshots"]) == (None, {})
    [check] = content["failed_checks"]
    assert (check["resolvable"], check["can_resolve"]) == (False, "in part")
    assert check["source_transactions"] == [3, 4]
    assert check["resolve_commands"] == [incident_module.resolve_command(3)]
    assert "FROM silver" not in check["query"]
    assert "`resolve` can clear only a part of this. C4 will still fail" in text


def test_the_files_are_utf_8_with_lf_in_a_folder_that_is_created(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = tmp_path / "reports" / "incidents"
    # The folder is looked up when a report is written, so a test run never writes into the real one.
    monkeypatch.setattr(incident_module, "INCIDENTS_DIR", folder)
    rejected = Rejected(TRANSACTIONS[1], "C1", "not a name: Žižek")
    path = write_report(new_incident(failed("S1"), quarantined=[rejected]))
    assert path == folder / "run1.md"
    for file in (path, path.with_suffix(".json")):
        assert b"\r" not in file.read_bytes()
        assert "Žižek" in file.read_text(encoding="utf-8")
