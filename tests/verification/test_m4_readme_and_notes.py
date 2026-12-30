"""Milestone 4: "the README has the diagram, a demo GIF, a quickstart that works in PowerShell and the
known limits", and "every component has its ADRs and study note" (SPEC.md, "Milestones").

`tests/unit/test_docs.py` holds the README to what it names: links, tests and commands. With the
diagram, the badges, the first three lines of the quickstart and the whole list of limits taken out,
all 858 tests of `dev test --fast` still passed, and no other test reads the README. These tests
hold the README to what the spec asks of it.

That the quickstart works is not shown here. The verifier follows it by hand, on a clean clone.
"""

from __future__ import annotations

import re

import pytest

from lake.settings import REPO_ROOT

README = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
INDEX = (REPO_ROOT / "docs" / "learning" / "README.md").read_text(encoding="utf-8")


def section(heading: str) -> str:
    """The text under a `## heading` of the README, up to the next one."""
    match = re.search(rf"^## {re.escape(heading)}\n(.*?)(?=^## |\Z)", README, re.MULTILINE | re.DOTALL)
    assert match is not None, f"the README has no section {heading!r}"
    return match.group(1)


def test_the_top_of_the_readme_has_the_diagram_the_gif_and_a_badge_for_each_ci_job() -> None:
    """SPEC.md, "Summary and goals": the reader with 30 seconds sees them before the first heading."""
    top = README.split("\n## ")[0]
    assert "```mermaid" in top
    [gif] = re.findall(r"!\[[^\]]*\]\(([^)]+\.gif)\)", top)
    assert (REPO_ROOT / gif).read_bytes().startswith(b"GIF8")
    ci = (REPO_ROOT / ".github" / "workflows" / "ci.yaml").read_text(encoding="utf-8")
    jobs = re.findall(r"^    name: (.+)$", ci, re.MULTILINE)
    assert len(jobs) == 3
    badges = re.findall(r"^\[!\[([^\]]+)\]", top, re.MULTILINE)
    assert badges == jobs


def test_the_quickstart_is_for_powershell_and_starts_from_a_clone() -> None:
    blocks = re.findall(r"```powershell\n(.*?)```", section("Quickstart"), re.DOTALL)
    assert blocks, "the quickstart has no PowerShell block"
    first = [line.strip() for line in blocks[0].splitlines()]
    assert first[0].startswith("git clone ")
    assert first[0].endswith("/ledgerlake.git")
    assert first[1:] == ["cd ledgerlake", "Copy-Item .env.example .env", "uv run ledgerlake dev demo"]
    # And the way back: the demo leaves the stack running.
    assert "uv run ledgerlake dev down" in "\n".join(blocks)


@pytest.mark.parametrize(
    "words",
    [
        # One entry for each limit in SPEC.md, "Known limits the README states".
        ("three commits", "snapshot ids", "complete"),
        ("empty database", "initial snapshot"),
        ("degraded", "BANK_CASH", "S2"),
        ("rolled back", "time travel"),
        ("rejected after", "first table", "person", "lock"),
    ],
    ids=["three commits", "empty database", "degraded account", "no rollback", "rejected publish"],
)
def test_the_readme_states_each_known_limit_of_the_spec(words: tuple[str, ...]) -> None:
    limits = [line for line in section("Known limits").splitlines() if line.startswith("- ")]
    said = [limit for limit in limits if all(word.lower() in limit.lower() for word in words)]
    assert len(said) == 1, f"no limit, or more than one, says all of {words}"


def test_the_readme_names_the_companion_repository_without_a_link() -> None:
    """SPEC.md 0.12, "Summary and goals": the backend interviewer is served by it. "The README names
    it, without a link as long as that repository is private" (`docs/checkins/M4-answers.md`,
    question 2). Until then this test asked for the link."""
    backend = [line for line in README.splitlines() if "backend" in line.lower()]
    assert any("`payment-ledger-recon`" in line for line in backend), "the backend sentence does not name it"
    # Neither as the target of a Markdown link nor as a bare address.
    assert not re.search(r"\]\([^)]*payment-ledger-recon", README)
    assert not re.search(r"://\S*payment-ledger-recon", README)


def test_every_component_has_a_study_note_and_a_decision_record() -> None:
    rows = [line for line in INDEX.splitlines() if re.match(r"\| [A-Z]", line) and "](" in line]
    assert len(rows) >= 12
    for row in rows:
        component, _code, records, note = [cell.strip() for cell in row.strip("|").split("|")]
        assert re.findall(r"\(\.\./adr/\d{4}-[\w-]+\.md\)", records), f"{component}: no decision record"
        assert re.fullmatch(r"\[\d\d\]\(\d\d-[\w-]+\.md\)", note), f"{component}: no study note"


def test_no_study_note_and_no_decision_record_is_left_out_of_the_index() -> None:
    notes = {path.name for path in (REPO_ROOT / "docs" / "learning").glob("[0-9][0-9]-*.md")}
    records = {path.name for path in (REPO_ROOT / "docs" / "adr").glob("[0-9][0-9][0-9][0-9]-*.md")}
    assert notes
    assert records
    assert notes - set(re.findall(r"\]\((\d\d-[\w-]+\.md)\)", INDEX)) == set()
    assert records - set(re.findall(r"\]\(\.\./adr/(\d{4}-[\w-]+\.md)\)", INDEX)) == set()
