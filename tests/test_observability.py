"""Shared observability plumbing: log context, structured extras, healthcheck."""

from __future__ import annotations

import json
import logging
import time

import pytest
from prometheus_client import CollectorRegistry, Gauge, start_http_server

from common.healthcheck import gauge_value, is_fresh
from common.healthcheck import main as healthcheck_main
from common.logs import JsonLogFormatter, log_context


def _format(message: str = "hello", **extra: object) -> dict[str, object]:
    record = logging.LogRecord("svc", logging.INFO, __file__, 1, message, None, None)
    for key, value in extra.items():
        setattr(record, key, value)
    parsed: dict[str, object] = json.loads(JsonLogFormatter().format(record))
    return parsed


# --------------------------------------------------------------------------
# Logging
# --------------------------------------------------------------------------
def test_log_context_fields_appear_on_every_line_inside_the_block():
    with log_context(request_id="abc123"):
        assert _format()["request_id"] == "abc123"
    assert "request_id" not in _format()


def test_nested_log_context_merges_and_restores():
    with log_context(request_id="outer", tenant="t1"):
        with log_context(request_id="inner"):
            line = _format()
            assert (line["request_id"], line["tenant"]) == ("inner", "t1")
        assert _format()["request_id"] == "outer"


def test_extra_fields_become_json_keys_not_message_text():
    line = _format("request completed", status=200, duration_ms=1.5)
    assert line["message"] == "request completed"
    assert (line["status"], line["duration_ms"]) == (200, 1.5)


def test_standard_record_attributes_are_not_leaked_as_fields():
    line = _format()
    assert set(line) == {"ts", "level", "logger", "message"}


def test_non_json_extras_are_stringified_instead_of_crashing():
    assert _format(obj=object())["obj"].startswith("<object object")  # type: ignore[union-attr]


# --------------------------------------------------------------------------
# Healthcheck
# --------------------------------------------------------------------------
EXPOSITION = """\
# HELP aegis_daemon_last_tick_timestamp_seconds Unix time ...
# TYPE aegis_daemon_last_tick_timestamp_seconds gauge
aegis_daemon_last_tick_timestamp_seconds 1.7e+09
aegis_daemon_readings_total{service="order-api"} 42.0
"""


def test_gauge_value_parses_unlabelled_gauges_only():
    assert gauge_value(EXPOSITION, "aegis_daemon_last_tick_timestamp_seconds") == 1.7e9
    assert gauge_value(EXPOSITION, "aegis_daemon_readings_total") is None
    assert gauge_value(EXPOSITION, "missing") is None


@pytest.mark.parametrize(
    ("now", "expected"),
    [(1.7e9 + 10, True), (1.7e9 + 31, False)],
)
def test_is_fresh_compares_age_with_max_age(now, expected):
    metric = "aegis_daemon_last_tick_timestamp_seconds"
    assert is_fresh(EXPOSITION, metric, now=now, max_age_s=30) is expected


def test_never_set_gauge_is_unhealthy():
    # A Gauge starts at 0: the loop hasn't completed a single tick yet.
    assert not is_fresh("x 0.0\n", "x", now=time.time(), max_age_s=30)


def test_healthcheck_against_a_live_metrics_endpoint():
    registry = CollectorRegistry()
    stamp = Gauge("svc_last_tick_timestamp_seconds", "test", registry=registry)
    server, thread = start_http_server(0, addr="127.0.0.1", registry=registry)
    try:
        port = str(server.server_port)
        args = ["--metric", "svc_last_tick_timestamp_seconds", "--port", port]
        assert healthcheck_main(args) == 1  # never ticked
        stamp.set_to_current_time()
        assert healthcheck_main(args) == 0
        stamp.set(time.time() - 120)
        assert healthcheck_main(args) == 1  # stalled
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_healthcheck_fails_when_endpoint_is_down():
    assert healthcheck_main(["--metric", "x", "--port", "1"]) == 1
