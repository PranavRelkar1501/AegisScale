"""Actuation: the Kubernetes adapter against a fake API server over real HTTP,
and the engine's handling of applied and refused replica changes."""

from __future__ import annotations

import asyncio
import json
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from autoscaler.adapters.kubernetes import KubernetesActuator, in_cluster_api_url
from autoscaler.ports import ActuationError
from autoscaler.registry import ReplicaLimits, ReplicaRegistry
from autoscaler.service import EngineConfig, PredictorDaemon
from common.constants import (
    SERVICES,
    STATUS_ACTUATION_FAILED,
    STATUS_EXECUTED,
    STATUS_PENDING_SCALE_OUT,
)
from tests.test_daemon import MemoryStore, SilentSource, rps_breach

SCALE_PATH = "/apis/apps/v1/namespaces/aegis-workloads/deployments/{}/scale"


class FakeApiServer:
    """Just enough of the Kubernetes API: GET and merge-PATCH on deployments/scale."""

    def __init__(self) -> None:
        self.replicas = {"order-api": 2, "auth-service": 4}
        self.requests: list[dict[str, Any]] = []
        self.refuse_with: int | None = None
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args: Any) -> None:  # keep test output clean
                pass

            def _reply(self, status: int, body: dict[str, Any]) -> None:
                data = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def _handle(self, method: str) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length)) if length else None
                fake.requests.append(
                    {
                        "method": method,
                        "path": self.path,
                        "auth": self.headers.get("Authorization"),
                        "content_type": self.headers.get("Content-Type"),
                        "body": body,
                    }
                )
                name = self.path.split("/")[-2]
                if fake.refuse_with:
                    self._reply(fake.refuse_with, {"kind": "Status", "message": "denied by RBAC"})
                elif self.path != SCALE_PATH.format(name) or name not in fake.replicas:
                    self._reply(404, {"kind": "Status", "message": f'"{name}" not found'})
                else:
                    if method == "PATCH":
                        fake.replicas[name] = body["spec"]["replicas"]
                    self._reply(200, {"kind": "Scale", "spec": {"replicas": fake.replicas[name]}})

            def do_GET(self) -> None:
                self._handle("GET")

            def do_PATCH(self) -> None:
                self._handle("PATCH")

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def __enter__(self) -> FakeApiServer:
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        return self

    def __exit__(self, *_: Any) -> None:
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def api() -> Iterator[FakeApiServer]:
    with FakeApiServer() as server:
        yield server


@pytest.fixture
def token(tmp_path: Path) -> Path:
    path = tmp_path / "token"
    path.write_text("token-one\n")
    return path


def actuator(api: FakeApiServer, token: Path) -> KubernetesActuator:
    return KubernetesActuator("aegis-workloads", api_url=api.url, token_path=token, ca_path=None)


# --------------------------------------------------------------------------
# Kubernetes adapter
# --------------------------------------------------------------------------
def test_set_replicas_sends_a_merge_patch_to_the_scale_subresource(api, token):
    asyncio.run(actuator(api, token).set_replicas("order-api", 5))
    [req] = api.requests
    assert req["method"] == "PATCH"
    assert req["path"] == SCALE_PATH.format("order-api")
    # Merge patch on /scale: only the replica count changes, nothing else in the Deployment.
    assert req["content_type"] == "application/merge-patch+json"
    assert req["body"] == {"spec": {"replicas": 5}}
    assert req["auth"] == "Bearer token-one"
    assert api.replicas["order-api"] == 5


def test_token_is_reread_on_every_call_because_kubernetes_rotates_it(api, token):
    k8s = actuator(api, token)
    asyncio.run(k8s.set_replicas("order-api", 3))
    token.write_text("token-two")  # what the kubelet does about every hour
    asyncio.run(k8s.set_replicas("order-api", 4))
    assert [r["auth"] for r in api.requests] == ["Bearer token-one", "Bearer token-two"]


def test_refusals_and_outages_raise_actuation_error_with_the_reason(api, token):
    api.refuse_with = 403
    with pytest.raises(ActuationError, match="HTTP 403: denied by RBAC"):
        asyncio.run(actuator(api, token).set_replicas("order-api", 5))

    dead = KubernetesActuator(
        "aegis-workloads", api_url="http://127.0.0.1:1", token_path=token, ca_path=None
    )
    with pytest.raises(ActuationError):
        asyncio.run(dead.set_replicas("order-api", 5))


def test_current_replicas_reads_each_deployment_and_skips_missing_ones(api, token):
    counts = asyncio.run(actuator(api, token).current_replicas(SERVICES))
    assert counts == {"order-api": 2, "auth-service": 4}  # payment-gateway: 404, skipped
    assert {r["method"] for r in api.requests} == {"GET"}


def test_in_cluster_url_comes_from_the_service_env(monkeypatch):
    monkeypatch.setenv("KUBERNETES_SERVICE_HOST", "10.96.0.1")
    monkeypatch.setenv("KUBERNETES_SERVICE_PORT", "443")
    assert in_cluster_api_url() == "https://10.96.0.1:443"
    monkeypatch.setenv("KUBERNETES_SERVICE_HOST", "fd00::1")
    assert in_cluster_api_url() == "https://[fd00::1]:443"
    monkeypatch.delenv("KUBERNETES_SERVICE_HOST")
    with pytest.raises(RuntimeError, match="not in a pod"):
        in_cluster_api_url()


# --------------------------------------------------------------------------
# Engine + actuator
# --------------------------------------------------------------------------
class ScriptedActuator:
    def __init__(self, fail: bool = False, actual: dict[str, int] | None = None) -> None:
        self.fail = fail
        self.actual = actual or {}
        self.calls: list[tuple[str, int]] = []

    async def current_replicas(self, services):
        return dict(self.actual)

    async def set_replicas(self, service: str, replicas: int) -> None:
        self.calls.append((service, replicas))
        if self.fail:
            raise ActuationError("HTTP 403: denied by RBAC")


def daemon_with(act: ScriptedActuator, store: MemoryStore, **config: Any) -> PredictorDaemon:
    return PredictorDaemon(
        SilentSource(), store, services=SERVICES, config=EngineConfig(**config), actuator=act
    )


def test_executed_is_recorded_only_after_the_actuator_applied_it():
    store, act = MemoryStore(), ScriptedActuator()

    async def scenario() -> None:
        daemon = daemon_with(act, store)
        await daemon.handle_breach("order-api", rps_breach())
        await daemon._drain_background()

    asyncio.run(scenario())
    assert act.calls == [("order-api", 5)]  # 2 + scale_out_step 3
    assert store.statuses() == [STATUS_PENDING_SCALE_OUT, STATUS_EXECUTED]


def test_a_refused_scale_out_is_recorded_and_rolled_back():
    store, act = MemoryStore(), ScriptedActuator(fail=True)

    async def scenario() -> PredictorDaemon:
        daemon = daemon_with(act, store)
        await daemon.handle_breach("order-api", rps_breach())
        await daemon._drain_background()
        return daemon

    daemon = asyncio.run(scenario())
    assert store.statuses() == [STATUS_PENDING_SCALE_OUT, STATUS_ACTUATION_FAILED]
    # The registry must not claim 5 replicas that were never created.
    assert asyncio.run(daemon.registry.count("order-api")) == 2


def test_rollback_never_overwrites_a_newer_decision():
    registry = ReplicaRegistry(SERVICES)

    async def scenario() -> tuple[bool, int]:
        await registry.scale_out("order-api")  # 2 -> 5, this one will fail
        await registry.scale_out("order-api")  # 5 -> 8, a later decision
        undone = await registry.restore("order-api", expected=5, count=2)
        return undone, await registry.count("order-api")

    assert asyncio.run(scenario()) == (False, 8)


def test_startup_reconciles_from_what_is_actually_running():
    limits = ReplicaLimits(min_replicas=2, max_replicas=10)
    act = ScriptedActuator(actual={"order-api": 7, "auth-service": 50, "unknown": 3})

    async def scenario() -> dict[str, int]:
        daemon = daemon_with(act, MemoryStore(), replicas=limits)
        await daemon.reconcile()
        return await daemon.registry.snapshot()

    # Adopted, clamped to max, unknown services ignored, missing ones keep the floor.
    assert asyncio.run(scenario()) == {"auth-service": 10, "payment-gateway": 2, "order-api": 7}


def test_a_refused_scale_in_keeps_the_registry_at_the_real_count():
    clock = [0.0]
    act = ScriptedActuator()
    limits = ReplicaLimits(scale_in_idle_s=10.0)

    async def scenario() -> int:
        daemon = PredictorDaemon(
            SilentSource(),
            MemoryStore(),
            services=SERVICES,
            config=EngineConfig(replicas=limits),
            clock=lambda: clock[0],
            actuator=act,
        )
        await daemon.registry.scale_out("order-api")  # 2 -> 5
        clock[0] = 100.0
        act.fail = True
        before, after = await daemon.registry.maybe_scale_in("order-api")  # type: ignore[misc]
        await daemon._apply_scale_in("order-api", before, after)
        return await daemon.registry.count("order-api")

    assert asyncio.run(scenario()) == 5
    assert act.calls == [("order-api", 4)]
