"""Tests for the shared ``common`` package."""

from __future__ import annotations

import asyncio
import json
import logging

import pytest

from common.constants import SCALING_EVENT_STATUSES, SERVICES
from common.influx import ensure_bucket
from common.logs import JsonLogFormatter
from common.retry import retry_with_backoff

LOGGER = logging.getLogger("test-common")


class _Flaky:
    """Fails ``failures`` times with ``exc``, then returns "connected"."""

    def __init__(self, failures: int, exc: BaseException | None = None) -> None:
        self.failures, self.calls = failures, 0
        self.exc = exc if exc is not None else ConnectionError("down")

    async def __call__(self) -> str:
        self.calls += 1
        if self.calls <= self.failures:
            raise self.exc
        return "connected"


def _retry(attempt: _Flaky, **kwargs) -> str:
    return asyncio.run(
        retry_with_backoff(attempt, target="thing", logger=LOGGER, delays_s=(0.0,), **kwargs)
    )


def test_retry_returns_once_an_attempt_succeeds():
    attempt = _Flaky(failures=3)
    assert _retry(attempt) == "connected"
    assert attempt.calls == 4


def test_retry_gives_up_with_system_exit_after_max_attempts():
    attempt = _Flaky(failures=99)
    with pytest.raises(SystemExit, match="could not reach thing after 5 attempts"):
        _retry(attempt)
    assert attempt.calls == 5


def test_retry_does_not_swallow_unexpected_errors():
    # Only listed exception types mean "not ready yet"; a bug should surface.
    attempt = _Flaky(failures=1, exc=TypeError("bug"))
    with pytest.raises(TypeError):
        _retry(attempt, retry_on=(ConnectionError,))
    assert attempt.calls == 1


def test_retry_sleeps_the_backoff_schedule(monkeypatch):
    slept: list[float] = []

    async def fake_sleep(delay: float) -> None:
        slept.append(delay)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    with pytest.raises(SystemExit):
        asyncio.run(retry_with_backoff(_Flaky(failures=99), target="thing", logger=LOGGER))
    assert slept == [1.0, 2.0, 4.0, 8.0]


def test_json_log_formatter_escapes_quotes_and_newlines():
    record = logging.LogRecord(
        "svc", logging.WARNING, __file__, 1, 'bad token "}"\nnext line', None, None
    )
    parsed = json.loads(JsonLogFormatter().format(record))
    assert parsed["message"] == 'bad token "}"\nnext line'
    assert parsed["level"] == "WARNING"
    assert parsed["logger"] == "svc"


def test_shared_constants_are_wired_into_every_service():
    # The point of common/: one source of truth, not four copies.
    from aegis_api.schemas import EventStatus, ServiceName

    import predictor
    import streamer_main

    assert predictor.SERVICES == SERVICES
    assert tuple(p.name for p in streamer_main.SERVICES) == SERVICES
    # The API's query-param enums are generated from the same constants.
    assert tuple(s.value for s in ServiceName) == SERVICES
    assert tuple(s.value for s in EventStatus) == SCALING_EVENT_STATUSES


# --------------------------------------------------------------------------
# ensure_bucket: both the API and the daemon create the events bucket
# --------------------------------------------------------------------------
class _FakeBuckets:
    def __init__(self, existing: set[str]) -> None:
        self.existing, self.created = existing, []

    def find_bucket_by_name(self, name):
        return object() if name in self.existing else None

    def create_bucket(self, *, bucket_name, org_id):
        self.created.append((bucket_name, org_id))
        self.existing.add(bucket_name)


class _FakeInflux:
    def __init__(self, existing: set[str]) -> None:
        self.buckets = _FakeBuckets(existing)

    def buckets_api(self):
        return self.buckets

    def organizations_api(self):
        class Orgs:
            def find_organizations(self, org):
                class Org:
                    id = f"id-of-{org}"

                return [Org()]

        return Orgs()


def test_ensure_bucket_creates_a_missing_bucket_once():
    client = _FakeInflux(existing=set())
    for _ in range(2):  # idempotent: the API and the daemon both call it
        asyncio.run(ensure_bucket(client, org="aegis", name="autoscaling_events", logger=LOGGER))
    assert client.buckets.created == [("autoscaling_events", "id-of-aegis")]


def test_ensure_bucket_leaves_an_existing_bucket_alone():
    client = _FakeInflux(existing={"autoscaling_events"})
    asyncio.run(ensure_bucket(client, org="aegis", name="autoscaling_events", logger=LOGGER))
    assert client.buckets.created == []
