"""How every component connects to the source database.

One settings object names the server, the database and the password of each role. Every
connection is opened for exactly one role, so the code that uses it shows which privileges
it runs with.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

import psycopg

# The four roles of SPEC.md, "Source contract".
OWNER = "ledger_owner"
APP = "ledger_app"
RUN = "ledger_run"
CDC = "ledger_cdc"
LEDGER_ROLES = (OWNER, APP, RUN, CDC)


@dataclass(frozen=True)
class SourceSettings:
    """Where the source database is, and the password of each role that may connect."""

    host: str
    port: int
    database: str
    # The superuser of the cluster. Used for setup and for fault injection only.
    superuser: str
    # Role name to password. Holds the superuser and the four ledger roles.
    passwords: Mapping[str, str]


def connect(settings: SourceSettings, role: str, *, autocommit: bool = False) -> psycopg.Connection:
    """Open a connection as `role`. The caller closes it, usually with `with`."""
    return psycopg.connect(
        host=settings.host,
        port=settings.port,
        dbname=settings.database,
        user=role,
        password=settings.passwords[role],
        autocommit=autocommit,
        # Fail fast when the server is not there, instead of waiting for the OS timeout.
        connect_timeout=10,
    )
