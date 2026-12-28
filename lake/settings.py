"""Where every component of the stack is, read from `.env` and the environment.

The names are those of `.env.example`. A variable of the process environment wins over the
file, as it does for Docker Compose, so the tests can run a second stack on other ports.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from source.connection import APP, CDC, OWNER, RUN, SourceSettings

REPO_ROOT = Path(__file__).resolve().parent.parent
ENV_FILE = REPO_ROOT / ".env"
ENV_EXAMPLE = REPO_ROOT / ".env.example"

# Host clients use the address and not the name "localhost": on Windows that name resolves to
# IPv6 first, and the ports are published on IPv4 only (ADR-0001).
HOST = "127.0.0.1"
SUPERUSER = "postgres"


@dataclass(frozen=True)
class LakeSettings:
    """All that a lake component needs. The credentials for object storage are not here: the
    catalog hands short-lived ones to each client with the table it loads."""

    kafka_bootstrap: str
    lakekeeper_url: str


@dataclass(frozen=True)
class StackSettings:
    """All that the developer commands need to start the stack and set it up."""

    # The raw values, passed on to Docker Compose.
    env: Mapping[str, str]
    source: SourceSettings
    lake: LakeSettings
    s3_endpoint: str
    s3_user: str
    s3_password: str


def read_env_file(path: Path) -> dict[str, str]:
    """`NAME=value` lines. Blank lines and lines that start with `#` are skipped."""
    lines = [line.strip() for line in path.read_text(encoding="utf-8").splitlines()]
    pairs = [line.partition("=") for line in lines if line and not line.startswith("#")]
    return {name.strip(): value.strip() for name, _, value in pairs}


def load_stack_settings(env_file: Path = ENV_FILE) -> StackSettings:
    # .env.example names every variable, so it is the list of what must be set.
    names = read_env_file(ENV_EXAMPLE).keys()
    from_file = read_env_file(env_file) if env_file.is_file() else {}
    env = {name: os.environ.get(name) or from_file.get(name, "") for name in names}
    missing = sorted(name for name, value in env.items() if not value)
    if missing:
        raise SystemExit(f"not set: {', '.join(missing)}. Copy .env.example to .env in {REPO_ROOT}.")
    return StackSettings(
        env=env,
        source=SourceSettings(
            host=HOST,
            port=int(env["SOURCE_DB_PORT"]),
            database="ledger",
            superuser=SUPERUSER,
            passwords={
                SUPERUSER: env["SOURCE_DB_SUPERUSER_PASSWORD"],
                OWNER: env["SOURCE_DB_OWNER_PASSWORD"],
                APP: env["SOURCE_DB_APP_PASSWORD"],
                RUN: env["SOURCE_DB_RUN_PASSWORD"],
                CDC: env["SOURCE_DB_CDC_PASSWORD"],
            },
        ),
        lake=LakeSettings(
            kafka_bootstrap=f"{HOST}:{env['KAFKA_PORT']}",
            lakekeeper_url=f"http://{HOST}:{env['LAKEKEEPER_PORT']}",
        ),
        # The one address that works from the host and from inside the compose network.
        s3_endpoint=f"http://silo.localhost:{env['SILO_PORT']}",
        s3_user=env["SILO_ROOT_USER"],
        s3_password=env["SILO_ROOT_PASSWORD"],
    )


def load_lake_settings() -> LakeSettings:
    """Inside a container the two addresses are given directly; on the host they follow from
    the ports in `.env`."""
    bootstrap, url = os.environ.get("KAFKA_BOOTSTRAP"), os.environ.get("LAKEKEEPER_URL")
    if bootstrap and url:
        return LakeSettings(kafka_bootstrap=bootstrap, lakekeeper_url=url)
    return load_stack_settings().lake
