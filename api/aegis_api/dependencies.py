"""Request-scoped dependencies. Override these in tests via dependency_overrides."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Annotated, cast

from fastapi import Depends, Request

from .repository import Repository


def get_repository(request: Request) -> Repository:
    return cast(Repository, request.app.state.repository)


def get_now() -> datetime:
    """The request's clock; injectable so timestamps are deterministic in tests."""
    return datetime.now(timezone.utc)


RepositoryDep = Annotated[Repository, Depends(get_repository)]
NowDep = Annotated[datetime, Depends(get_now)]
