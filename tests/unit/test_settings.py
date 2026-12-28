"""Settings come from `.env`, and the process environment wins."""

from __future__ import annotations

from pathlib import Path

import pytest

from lake.settings import ENV_EXAMPLE, load_lake_settings, load_stack_settings, read_env_file


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (*read_env_file(ENV_EXAMPLE), "KAFKA_BOOTSTRAP", "LAKEKEEPER_URL"):
        monkeypatch.delenv(name, raising=False)


def test_the_example_file_is_complete() -> None:
    settings = load_stack_settings(ENV_EXAMPLE)
    assert settings.source.port == 5432
    assert settings.lake.kafka_bootstrap == "127.0.0.1:9092"
    assert settings.lake.lakekeeper_url == "http://127.0.0.1:8181"
    assert settings.s3_endpoint == "http://silo.localhost:9000"


def test_the_environment_wins_over_the_file(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SOURCE_DB_PORT", "15432")
    settings = load_stack_settings(ENV_EXAMPLE)
    assert settings.source.port == 15432
    assert settings.env["SOURCE_DB_PORT"] == "15432"  # Docker Compose gets the same value


def test_a_missing_file_names_what_is_not_set(tmp_path: Path) -> None:
    with pytest.raises(SystemExit, match=r"SILO_PORT.*Copy \.env\.example to \.env"):
        load_stack_settings(tmp_path / ".env")


def test_a_container_is_given_its_two_addresses(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("KAFKA_BOOTSTRAP", "kafka:19092")
    monkeypatch.setenv("LAKEKEEPER_URL", "http://lakekeeper:8181")
    settings = load_lake_settings()
    assert (settings.kafka_bootstrap, settings.lakekeeper_url) == ("kafka:19092", "http://lakekeeper:8181")
