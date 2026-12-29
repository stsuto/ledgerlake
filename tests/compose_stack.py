"""The real compose stack for the two slowest test layers, apart from the developer's own.

It has its own project name and its own ports, so a test run neither touches the data of a
running `dev up` nor needs its ports. The project name comes from the folder: two worktrees or
clones on one machine do not share a stack either. Two test processes in the same folder would; to
run parts of the slow layers at the same time, give each process its own LEDGERLAKE_TEST_SHARD.
"""

from __future__ import annotations

import hashlib
import os
import socket
from collections.abc import Iterator
from contextlib import contextmanager
from unittest import mock

from lake import stack
from lake.settings import ENV_EXAMPLE, REPO_ROOT, StackSettings, load_stack_settings

PORTS = ("SOURCE_DB_PORT", "KAFKA_PORT", "LAKEKEEPER_PORT", "SILO_PORT")


@contextmanager
def running_stack(name: str = "") -> Iterator[StackSettings]:
    """`dev up` before, `dev down` after. The settings carry the environment that a subprocess
    needs to reach the same stack. A second stack in the same session needs a `name`."""
    folder = hashlib.sha256(str(REPO_ROOT).encode()).hexdigest()[:8]
    shard = os.environ.get("LEDGERLAKE_TEST_SHARD", "")
    project = "-".join(part for part in ("ledgerlake-test", folder, shard, name) if part)
    overrides = {"COMPOSE_PROJECT_NAME": project, **_free_ports()}
    with mock.patch.dict(os.environ, overrides):
        settings = load_stack_settings(ENV_EXAMPLE)
    stack.down(settings)  # what an interrupted test run may have left behind
    try:
        stack.up(settings)
        yield settings
    finally:
        stack.down(settings)


def _free_ports() -> dict[str, str]:
    """Ports nobody listens on now. All sockets stay open until every port is known, so that the
    system does not hand out the same one twice."""
    sockets = [socket.create_server(("127.0.0.1", 0)) for _ in PORTS]
    try:
        return {name: str(s.getsockname()[1]) for name, s in zip(PORTS, sockets, strict=True)}
    finally:
        for s in sockets:
            s.close()
