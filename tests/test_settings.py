"""Tests for typed configuration (common/settings.py)."""

from __future__ import annotations

import json
import logging

import pytest
from pydantic import ValidationError

from common.logs import configure_logging
from common.settings import ApiSettings, DaemonSettings, DashboardSettings, StreamerSettings


@pytest.fixture
def clean_env(monkeypatch):
    for var in ("INFLUX_TOKEN", "API_KEY", "INFLUX_URL", "KAFKA_BOOTSTRAP_SERVERS"):
        monkeypatch.delenv(var, raising=False)
    return monkeypatch


def test_env_vars_map_to_fields_case_insensitively(clean_env):
    clean_env.setenv("INFLUX_TOKEN", "tok")
    clean_env.setenv("INFLUX_URL", "http://example:8086")
    clean_env.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker:9092")
    settings = DaemonSettings()
    assert settings.influx_url == "http://example:8086"
    assert settings.kafka_bootstrap_servers == "broker:9092"
    assert settings.influx_token.get_secret_value() == "tok"


def test_missing_influx_token_fails_fast_naming_the_variable(clean_env):
    # Fail closed: no silent fallback to a well-known token.
    with pytest.raises(ValidationError, match="influx_token"):
        DaemonSettings()


@pytest.mark.parametrize("api_key", [None, ""])
def test_missing_or_empty_api_key_is_rejected(clean_env, api_key):
    clean_env.setenv("INFLUX_TOKEN", "tok")
    if api_key is not None:
        clean_env.setenv("API_KEY", api_key)
    with pytest.raises(ValidationError, match="api_key"):
        ApiSettings()


def test_secrets_are_masked_in_repr(clean_env):
    # A settings object that ends up in a log line or traceback must not
    # leak credentials.
    clean_env.setenv("INFLUX_TOKEN", "super-secret-token")
    clean_env.setenv("API_KEY", "super-secret-key")
    text = repr(ApiSettings())
    assert "super-secret" not in text
    assert "**********" in text


def test_streamer_needs_no_secrets(clean_env):
    # Least privilege: the streamer only talks to Kafka.
    settings = StreamerSettings()
    assert not hasattr(settings, "influx_token")
    assert not hasattr(settings, "api_key")


def test_dashboard_is_an_api_client_without_database_credentials(clean_env):
    # Least privilege (ADR-0011): even with INFLUX_TOKEN in its environment,
    # the dashboard's settings have nowhere to put it.
    clean_env.setenv("INFLUX_TOKEN", "tok")
    clean_env.setenv("API_KEY", "key")
    settings = DashboardSettings()
    assert not any(name.startswith("influx") for name in DashboardSettings.model_fields)
    assert settings.api_url == "http://api:8000"
    assert settings.api_key.get_secret_value() == "key"


def test_dashboard_requires_an_api_key(clean_env):
    with pytest.raises(ValidationError, match="api_key"):
        DashboardSettings()


def test_adopted_framework_loggers_emit_json(capsys):
    # uvicorn gives "uvicorn.access" its own plain-text handler; adopting it
    # routes request logs through the JSON root handler.
    access = logging.getLogger("uvicorn.access")
    access.addHandler(logging.StreamHandler())
    access.propagate = False
    # Logger levels are process-global, and api/main.py (imported by
    # conftest) quiets this logger; reset it so the test owns its setup.
    access.setLevel(logging.NOTSET)
    configure_logging("api", adopt=("uvicorn.access",))
    access.info('%s - "%s" %d', "127.0.0.1:5000", "GET /api/v1/health HTTP/1.1", 200)
    line = capsys.readouterr().out.strip().splitlines()[-1]
    parsed = json.loads(line)
    assert parsed["logger"] == "uvicorn.access"
    assert parsed["message"] == '127.0.0.1:5000 - "GET /api/v1/health HTTP/1.1" 200'
