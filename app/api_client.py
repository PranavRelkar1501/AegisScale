"""The dashboard's client for the AegisScale REST API.

The dashboard reads and writes everything through the API (see
docs/adr/0011-dashboard-reads-through-the-api.md), so it holds an API key
and no database credentials, and its traffic goes through the API's
validation, auth, metrics and request logging like any other client's.

Every method returns ``None`` when the API can't be reached or answers
with an error (logged here, once), so a panel can tell "no data yet" (an
empty frame) from "can't get data" (``None``) and say which, instead of
crashing or silently showing nothing.

The HTTP session is injectable: production uses ``requests.Session``; the
tests pass FastAPI's ``TestClient``, so the client is exercised against
the real API routes and schemas, not a hand-written imitation of them.
"""

from __future__ import annotations

import logging
from typing import Any, Final, Protocol

import pandas as pd
import requests

API_PREFIX: Final[str] = "/api/v1"
USER_AGENT: Final[str] = "aegis-dashboard"

logger = logging.getLogger("dashboard")


class HttpResponse(Protocol):
    def raise_for_status(self) -> Any: ...

    def json(self) -> Any: ...


class HttpSession(Protocol):
    """The subset of ``requests.Session`` (and ``httpx.Client``) used here."""

    def get(
        self,
        url: str,
        *,
        headers: dict[str, str],
        timeout: float,
        params: dict[str, Any] | None = ...,
    ) -> HttpResponse: ...

    def patch(
        self, url: str, *, headers: dict[str, str], timeout: float, json: Any = ...
    ) -> HttpResponse: ...


def _frame(body: Any) -> pd.DataFrame | None:
    """A list of JSON objects as a DataFrame, with ``time`` parsed to UTC."""
    if not isinstance(body, list):
        return None
    frame = pd.DataFrame(body)
    if "time" in frame.columns:
        frame["time"] = pd.to_datetime(frame["time"], utc=True, format="ISO8601")
    return frame


def _controls(body: Any) -> tuple[float, bool] | None:
    try:
        return float(body["alpha"]), bool(body["auto_scaling"])
    except (TypeError, KeyError, ValueError):
        return None


class ApiClient:
    def __init__(
        self,
        base_url: str,
        api_key: str,
        *,
        timeout_s: float = 5.0,
        session: HttpSession | None = None,
    ) -> None:
        self._base = base_url.rstrip("/")
        self._headers = {
            "X-API-Key": api_key,
            "User-Agent": USER_AGENT,
            "Accept": "application/json",
        }
        self._timeout = timeout_s
        self._session: HttpSession = session if session is not None else requests.Session()

    def _request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json: Any = None,
    ) -> Any:
        url = f"{self._base}{API_PREFIX}{path}"
        try:
            if method == "PATCH":
                response = self._session.patch(
                    url, headers=self._headers, timeout=self._timeout, json=json
                )
            else:
                response = self._session.get(
                    url, headers=self._headers, timeout=self._timeout, params=params
                )
            response.raise_for_status()
            return response.json()
        except Exception as exc:  # noqa: BLE001  a panel must degrade, never crash
            logger.warning(
                "API request failed",
                extra={"method": method, "path": path, "error": f"{type(exc).__name__}: {exc}"},
            )
            return None

    # ---- reads -----------------------------------------------------------
    def telemetry(self, *, window_minutes: int = 5) -> pd.DataFrame | None:
        return _frame(self._request("GET", "/telemetry", params={"window_minutes": window_minutes}))

    def forecasts(self) -> pd.DataFrame | None:
        """The latest forecast per service."""
        return _frame(self._request("GET", "/forecasts"))

    def replicas(self) -> pd.DataFrame | None:
        """The latest replica count per service."""
        return _frame(self._request("GET", "/replicas"))

    def events(
        self, *, window_minutes: int, limit: int = 50, status: str | None = None
    ) -> pd.DataFrame | None:
        """Scaling event records, newest first."""
        params: dict[str, Any] = {"window_minutes": window_minutes, "limit": limit}
        if status is not None:
            params["status"] = status
        return _frame(self._request("GET", "/events", params=params))

    def controls(self) -> tuple[float, bool] | None:
        """(alpha, auto_scaling) currently in effect."""
        return _controls(self._request("GET", "/controls"))

    # ---- writes ----------------------------------------------------------
    def update_controls(
        self, *, alpha: float | None = None, auto_scaling: bool | None = None
    ) -> tuple[float, bool] | None:
        """Change only the knob(s) given (PATCH), returning the controls now in effect.

        Sending both on every change let a stale tab revert a value that was
        changed elsewhere (e.g. moving alpha also re-wrote an old auto_scaling).
        """
        body: dict[str, Any] = {}
        if alpha is not None:
            body["alpha"] = float(alpha)
        if auto_scaling is not None:
            body["auto_scaling"] = bool(auto_scaling)
        if not body:
            return self.controls()
        return _controls(self._request("PATCH", "/controls", json=body))
