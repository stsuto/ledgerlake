"""SPEC.md, "Repo layout and conventions": no floats in any money path.

Every module of the two packages can touch money, so the scan covers all of them: the Python
code must not name `float`, and the SQL must not use a floating-point column type.
"""

from __future__ import annotations

import io
import re
import tokenize
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
PACKAGES = ("source", "lake")
PYTHON_FILES = sorted(path for package in PACKAGES for path in (REPO_ROOT / package).rglob("*.py"))
SQL_FILES = sorted(path for package in PACKAGES for path in (REPO_ROOT / package).rglob("*.sql"))

# Postgres's floating-point types, and money, which depends on a locale setting.
FLOAT_SQL_TYPE = re.compile(r"\b(float\d*|real|double\s+precision|money)\b", re.IGNORECASE)


def float_names(python_source: str) -> list[int]:
    """Line numbers where `float` appears as a name. Comments and strings do not count."""
    tokens = tokenize.generate_tokens(io.StringIO(python_source).readline)
    return [token.start[0] for token in tokens if token.type == tokenize.NAME and token.string == "float"]


def float_sql_types(sql_source: str) -> list[str]:
    without_comments = re.sub(r"--[^\n]*", "", sql_source)
    return [match.group(0) for match in FLOAT_SQL_TYPE.finditer(without_comments)]


def test_the_scan_finds_the_files() -> None:
    assert REPO_ROOT.joinpath("pyproject.toml").is_file()
    assert PYTHON_FILES
    assert SQL_FILES


@pytest.mark.parametrize("path", PYTHON_FILES, ids=lambda path: path.relative_to(REPO_ROOT).as_posix())
def test_no_float_in_python(path: Path) -> None:
    assert float_names(path.read_text(encoding="utf-8")) == []


@pytest.mark.parametrize("path", SQL_FILES, ids=lambda path: path.relative_to(REPO_ROOT).as_posix())
def test_no_floating_point_type_in_sql(path: Path) -> None:
    assert float_sql_types(path.read_text(encoding="utf-8")) == []


def test_the_scan_catches_what_it_is_for() -> None:
    assert float_names("amount = float(text)  # float\nnote = 'float'\n") == [1]
    assert float_names("def fee(amount: float) -> int: ...\n") == [1]
    assert float_sql_types("amount double precision, -- real\n rate REAL, x float8") == [
        "double precision",
        "REAL",
        "float8",
    ]
    assert float_sql_types("-- a real source transaction\namount_minor bigint") == []
