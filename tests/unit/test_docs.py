"""The README and the study notes name files, tests and commands. All of them exist."""

from __future__ import annotations

import re
import shlex
from pathlib import Path

import pytest

from lake.cli import build_parser
from lake.settings import REPO_ROOT

DOCS = [REPO_ROOT / "README.md", *sorted((REPO_ROOT / "docs" / "learning").glob("*.md"))]


def test_there_is_something_to_check() -> None:
    assert all(doc.is_file() for doc in DOCS)
    assert "uv run ledgerlake dev demo" in DOCS[0].read_text(encoding="utf-8")


@pytest.mark.parametrize("doc", DOCS, ids=lambda doc: doc.name)
def test_every_relative_link_leads_somewhere(doc: Path) -> None:
    links = re.findall(r"\]\(([^)#]+)(?:#[^)]*)?\)", doc.read_text(encoding="utf-8"))
    broken = [link for link in links if "://" not in link and not (doc.parent / link).exists()]
    assert broken == []


@pytest.mark.parametrize("doc", DOCS, ids=lambda doc: doc.name)
def test_every_named_test_exists(doc: Path) -> None:
    tests = "\n".join(path.read_text(encoding="utf-8") for path in (REPO_ROOT / "tests").rglob("test_*.py"))
    names = set(re.findall(r"`(test_\w+)`", doc.read_text(encoding="utf-8")))
    known = set(re.findall(r"def (test_\w+)", tests)) | {
        path.stem for path in (REPO_ROOT / "tests").rglob("test_*.py")
    }
    assert names - known == set()


@pytest.mark.parametrize("doc", DOCS, ids=lambda doc: doc.name)
def test_every_command_is_one_that_ledgerlake_knows(doc: Path) -> None:
    blocks = re.findall(r"```(?:powershell|bash|text)\n(.*?)```", doc.read_text(encoding="utf-8"), re.DOTALL)
    commands = [line for block in blocks for line in block.splitlines() if "uv run ledgerlake " in line]
    for command in commands:
        typed = re.sub(r"<[\w ]+>", "1", command.split("uv run ledgerlake ", 1)[1])  # such as <id>
        build_parser().parse_args(shlex.split(typed))  # exits if it does not know one of them
