"""API-key authentication as an injectable dependency (no module globals)."""

from __future__ import annotations

import secrets
from collections.abc import Awaitable, Callable

from fastapi import HTTPException, Security, status
from fastapi.security import APIKeyHeader

API_KEY_HEADER = "X-API-Key"

_header = APIKeyHeader(name=API_KEY_HEADER, auto_error=False)


def keys_match(presented: str, expected: str) -> bool:
    """Constant-time comparison that never raises.

    Compare bytes: compare_digest raises TypeError on non-ASCII str, which
    turned a malformed header into a 500 instead of a 401. It still runs in
    constant time, so response timing doesn't leak how much of a guess matched.
    """
    return secrets.compare_digest(
        presented.encode("utf-8", "surrogateescape"), expected.encode("utf-8")
    )


def api_key_guard(expected: str) -> Callable[[str | None], Awaitable[None]]:
    """A FastAPI dependency that admits only requests carrying ``expected``."""

    async def require_api_key(key: str | None = Security(_header)) -> None:
        if not expected:
            # Defence in depth: the app already refuses to start without a key.
            raise HTTPException(
                status.HTTP_503_SERVICE_UNAVAILABLE, "API key auth is not configured"
            )
        if key is None or not keys_match(key, expected):
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Invalid or missing API key")

    return require_api_key
