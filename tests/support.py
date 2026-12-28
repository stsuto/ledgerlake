"""A real Postgres for the tests, and a fresh database for every test that writes.

The journal tables reject UPDATE, DELETE and TRUNCATE for every role, so no test can clean
up after itself. One container serves the whole test session, and each test gets its own
database in it, with the schema applied by the same code that `dev up` uses.
"""

from __future__ import annotations

import itertools
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any, cast

from psycopg import sql
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import ExecWaitStrategy

from source.connection import APP, CDC, OWNER, RUN, SourceSettings, connect
from source.schema import setup

# The same pin as ADR-0001.
POSTGRES_IMAGE = "postgres:18.7"
SUPERUSER = "postgres"
# Not secrets: they exist only inside a container that lives for one test session.
PASSWORDS = {
    SUPERUSER: "test-only-superuser",
    OWNER: "test-only-owner",
    APP: "test-only-app",
    RUN: "test-only-run",
    CDC: "test-only-cdc",
}


class SourceDatabases:
    """Creates fresh source databases in the session's Postgres container."""

    def __init__(self, host: str, port: int) -> None:
        self._host = host
        self._port = port
        self._numbers = itertools.count(1)
        setup.create_roles(self._settings("postgres"))

    def _settings(self, database: str) -> SourceSettings:
        return SourceSettings(
            host=self._host, port=self._port, database=database, superuser=SUPERUSER, passwords=PASSWORDS
        )

    def new_empty(self) -> SourceSettings:
        """A new database with nothing in it. The roles exist: they belong to the cluster."""
        name = f"ledger_test_{next(self._numbers)}"
        # CREATE DATABASE cannot run inside a transaction.
        with connect(self._settings("postgres"), SUPERUSER, autocommit=True) as conn:
            conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        return self._settings(name)

    def new(self) -> SourceSettings:
        """A new database with the schema, the publication and the platform accounts."""
        settings = self.new_empty()
        setup.apply_schema(settings)
        setup.create_publication(settings)
        setup.insert_platform_accounts(settings)
        return settings


@contextmanager
def postgres_container() -> Iterator[SourceDatabases]:
    container = (
        DockerContainer(POSTGRES_IMAGE)
        .with_env("POSTGRES_PASSWORD", PASSWORDS[SUPERUSER])
        # As in the real stack: logical decoding on, so CREATE PUBLICATION means the same.
        .with_command("postgres -c wal_level=logical")
        # Over TCP on purpose. While the image initialises the cluster it runs a temporary server
        # that listens on the Unix socket only; a check through the socket would pass too early.
        .waiting_for(ExecWaitStrategy(["pg_isready", "-h", "127.0.0.1", "-U", SUPERUSER]))
    )
    # Publish on loopback only, on a port Docker picks. The library's own methods publish on
    # every interface; Docker's API takes a one-element tuple for "this address, any port".
    cast(dict[str, Any], container.ports)["5432/tcp"] = ("127.0.0.1",)
    with container:
        # 127.0.0.1 and not localhost: on Windows that name resolves to IPv6 first (ADR-0001).
        yield SourceDatabases("127.0.0.1", int(container.get_exposed_port(5432)))
