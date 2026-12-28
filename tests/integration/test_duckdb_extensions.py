"""Milestone 2: "`ledgerlake init` verifies the DuckDB extension checksums and stops on a
mismatch". Here because the first run downloads about 100 MB; the stack is not needed."""

from __future__ import annotations

import re
import shutil
from pathlib import Path

import duckdb
import pytest

from lake import duckdb_extensions
from lake import setup as lake_setup
from lake.duckdb_extensions import (
    CHECKSUMS_FILE,
    EXTENSION_DIR,
    EXTENSIONS,
    ChecksumMismatch,
    connect_duckdb,
    install_and_verify,
    load,
)
from lake.settings import ENV_EXAMPLE, load_stack_settings


@pytest.fixture(scope="module")
def installed() -> Path:
    install_and_verify()
    return EXTENSION_DIR


@pytest.fixture
def copy(installed: Path, tmp_path: Path) -> Path:
    return Path(shutil.copytree(installed, tmp_path / "extensions"))


def test_the_installed_files_load_without_any_download(installed: Path) -> None:
    with connect_duckdb(installed) as conn:
        load(conn)
        loaded = conn.execute("SELECT extension_name FROM duckdb_extensions() WHERE loaded").fetchall()
    assert {name for (name,) in loaded} >= set(EXTENSIONS)


@pytest.mark.parametrize("name", EXTENSIONS)
def test_a_changed_file_is_refused(copy: Path, name: str) -> None:
    [file] = copy.rglob(f"{name}.duckdb_extension")
    content = bytearray(file.read_bytes())
    content[len(content) // 2] ^= 1  # one bit
    file.write_bytes(content)
    with pytest.raises(ChecksumMismatch, match=f"{name}.duckdb_extension has SHA-256"):
        install_and_verify(copy)


def test_a_platform_without_checksums_is_refused(copy: Path, tmp_path: Path) -> None:
    checksums = tmp_path / "checksums"
    checksums.write_text("# none\n", encoding="utf-8")
    with pytest.raises(ChecksumMismatch, match="no checksum for"):
        install_and_verify(copy, checksums)


def test_init_stops_on_a_mismatch_before_it_touches_the_lake(
    installed: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    wrong = tmp_path / "checksums"
    wrong.write_text(re.sub(r"(?m)^[0-9a-f]{64}", "0" * 64, CHECKSUMS_FILE.read_text("utf-8")), "utf-8")
    monkeypatch.setattr(duckdb_extensions, "CHECKSUMS_FILE", wrong)
    touched: list[str] = []
    monkeypatch.setattr(lake_setup, "create_bucket", lambda _: touched.append("bucket"))

    with pytest.raises(ChecksumMismatch):
        lake_setup.init(load_stack_settings(ENV_EXAMPLE))

    assert touched == []


def test_project_connections_never_fetch_an_extension_by_themselves(tmp_path: Path) -> None:
    with connect_duckdb(tmp_path) as conn, pytest.raises(duckdb.Error):
        conn.execute("ATTACH 'x' AS lake (TYPE iceberg)")
    assert list(tmp_path.rglob("*.duckdb_extension")) == []
