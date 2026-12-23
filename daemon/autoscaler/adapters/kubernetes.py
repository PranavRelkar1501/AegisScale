"""The ``Actuator`` on Kubernetes: one Deployment per service, scaled through
the API server's ``/scale`` subresource.

In a pod, everything needed is already there: the API server address in
``KUBERNETES_SERVICE_HOST``/``_PORT``, and the pod's service-account token
and CA certificate under ``/var/run/secrets/kubernetes.io/serviceaccount``.
The token is read on every call, because Kubernetes rotates it (bound tokens
expire after about an hour and the kubelet rewrites the file); caching it
would start failing with 401 an hour after startup.

Uses urllib3, already installed with the InfluxDB client, in a worker
thread: two endpoints don't justify the official client (~30 MB of
generated code). RBAC needs exactly ``get`` and ``patch`` on
``deployments/scale`` in one namespace (see the Helm chart).
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import urllib3

from ..ports import ActuationError

logger = logging.getLogger(__name__)

SA_DIR = Path("/var/run/secrets/kubernetes.io/serviceaccount")


def in_cluster_api_url() -> str:
    host = os.environ.get("KUBERNETES_SERVICE_HOST")
    port = os.environ.get("KUBERNETES_SERVICE_PORT", "443")
    if not host:
        raise RuntimeError(
            "ACTUATOR=kubernetes but KUBERNETES_SERVICE_HOST is not set: not in a pod?"
        )
    if ":" in host:  # IPv6 literal
        host = f"[{host}]"
    return f"https://{host}:{port}"


class KubernetesActuator:
    def __init__(
        self,
        namespace: str,
        *,
        api_url: str | None = None,
        token_path: Path = SA_DIR / "token",
        ca_path: Path | None = SA_DIR / "ca.crt",
        timeout_s: float = 5.0,
    ) -> None:
        self.namespace = namespace
        self._api_url = (api_url or in_cluster_api_url()).rstrip("/")
        self._token_path = token_path
        self._http = urllib3.PoolManager(
            ca_certs=str(ca_path) if ca_path else None,
            timeout=urllib3.Timeout(total=timeout_s),
            retries=False,  # the engine decides what a failure means; no hidden retries
        )

    def _url(self, service: str) -> str:
        return (
            f"{self._api_url}/apis/apps/v1/namespaces/{self.namespace}/deployments/{service}/scale"
        )

    def _request(
        self, method: str, service: str, body: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        headers = {
            "Authorization": f"Bearer {self._token_path.read_text().strip()}",
            "Accept": "application/json",
        }
        if body is not None:
            # A merge patch touches only spec.replicas: whatever else the
            # Deployment says (image, resources, labels) is left alone.
            headers["Content-Type"] = "application/merge-patch+json"
        try:
            response = self._http.request(
                method,
                self._url(service),
                body=json.dumps(body).encode() if body is not None else None,
                headers=headers,
            )
        except urllib3.exceptions.HTTPError as err:
            raise ActuationError(f"{method} {service}/scale: {err}") from err
        if response.status >= 300:
            reason = _status_message(response.data)
            raise ActuationError(f"{method} {service}/scale: HTTP {response.status}: {reason}")
        data: dict[str, Any] = json.loads(response.data)
        return data

    async def current_replicas(self, services: Sequence[str]) -> dict[str, int]:
        counts: dict[str, int] = {}
        for service in services:
            try:
                scale = await asyncio.to_thread(self._request, "GET", service)
            except ActuationError as err:
                # A missing Deployment shouldn't stop forecasting for the others.
                logger.warning("Can't read replicas: %s", err)
                continue
            counts[service] = int(scale.get("spec", {}).get("replicas", 0))
        return counts

    async def set_replicas(self, service: str, replicas: int) -> None:
        await asyncio.to_thread(self._request, "PATCH", service, {"spec": {"replicas": replicas}})


def _status_message(raw: bytes) -> str:
    """The API server explains refusals in a Status object; show its message."""
    try:
        return str(json.loads(raw).get("message", ""))[:300]
    except (ValueError, AttributeError):
        return raw[:300].decode(errors="replace")
