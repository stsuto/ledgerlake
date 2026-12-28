"""DuckDB's three extensions for reading Iceberg tables: installed once, pinned by checksum.

The extension's version is a git hash that cannot be requested, and a new build can appear
under the same address at any time. So the pin is the SHA-256 of each file, committed in
infra/duckdb/extensions.sha256. `ledgerlake init` installs and compares; nothing else in the
project may download an extension (SPEC.md, "Architecture").

Only reading published tables through the catalog needs these. The audit does not.
"""

from __future__ import annotations

import hashlib
from pathlib import Path

import duckdb

from lake.settings import REPO_ROOT

CHECKSUMS_FILE = REPO_ROOT / "infra" / "duckdb" / "extensions.sha256"
# In the project and not in the user's home, so that no other DuckDB project shares or replaces
# the files. Not committed; CI caches the folder.
EXTENSION_DIR = REPO_ROOT / ".data" / "duckdb_extensions"
# In the order in which they must be loaded: iceberg uses the other two.
EXTENSIONS = ("httpfs", "avro", "iceberg")


class ChecksumMismatch(Exception):
    """An extension file is not the one the project was tested with."""


def connect_duckdb(extension_dir: Path = EXTENSION_DIR) -> duckdb.DuckDBPyConnection:
    """An in-memory DuckDB that never downloads or loads an extension by itself. Without this, a
    query could pull a new, unchecked build in the middle of a run."""
    return duckdb.connect(
        config={
            "autoinstall_known_extensions": "false",
            "autoload_known_extensions": "false",
            "extension_directory": str(extension_dir),
        }
    )


def install_and_verify(extension_dir: Path = EXTENSION_DIR, checksums_file: Path | None = None) -> None:
    """Install what is missing, then compare every file with its committed checksum."""
    extension_dir.mkdir(parents=True, exist_ok=True)
    with connect_duckdb(extension_dir) as conn:
        for name in EXTENSIONS:
            conn.execute(f"INSTALL {name}")  # does nothing if the file is there
        platform = _platform(conn)
        files = _installed_files(conn)
    expected = _read_checksums(checksums_file or CHECKSUMS_FILE)
    for name in EXTENSIONS:
        wanted = expected.get(f"{platform}/{name}")
        if wanted is None:
            raise ChecksumMismatch(f"no checksum for {platform}/{name} in {checksums_file or CHECKSUMS_FILE}")
        actual = hashlib.sha256(files[name].read_bytes()).hexdigest()
        if actual != wanted:
            raise ChecksumMismatch(
                f"{files[name]} has SHA-256 {actual}, expected {wanted}. "
                "The file is damaged or DuckDB published a new build. Delete it to install it again; "
                "if the mismatch stays, the new build has to be tested before its checksum is committed."
            )


def load(conn: duckdb.DuckDBPyConnection) -> None:
    """Load the installed files. Fails if `ledgerlake init` has not installed them."""
    files = _installed_files(conn)
    missing = [name for name in EXTENSIONS if name not in files]
    if missing:
        raise RuntimeError(f"DuckDB extensions not installed: {missing}. Run `uv run ledgerlake init`.")
    for name in EXTENSIONS:
        conn.execute(f"LOAD '{files[name].as_posix()}'")


def _platform(conn: duckdb.DuckDBPyConnection) -> str:
    row = conn.execute("PRAGMA platform").fetchone()
    assert row is not None
    return str(row[0])


def _installed_files(conn: duckdb.DuckDBPyConnection) -> dict[str, Path]:
    rows = conn.execute("SELECT extension_name, install_path FROM duckdb_extensions() WHERE installed")
    return {name: Path(path) for name, path in rows.fetchall() if name in EXTENSIONS}


def _read_checksums(path: Path) -> dict[str, str]:
    lines = [line.split() for line in path.read_text(encoding="utf-8").splitlines()]
    return {name: digest for digest, name in (line for line in lines if len(line) == 2)}
