"""Exponential-backoff retry for connecting to infrastructure at boot."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import Final, TypeVar

T = TypeVar("T")

RETRY_DELAYS_S: Final[tuple[float, ...]] = (1.0, 2.0, 4.0, 8.0)
MAX_ATTEMPTS: Final[int] = 5


async def retry_with_backoff(
    attempt: Callable[[], Awaitable[T]],
    *,
    target: str,
    logger: logging.Logger,
    retry_on: tuple[type[BaseException], ...] = (Exception,),
    delays_s: tuple[float, ...] = RETRY_DELAYS_S,
    max_attempts: int = MAX_ATTEMPTS,
) -> T:
    """Call ``attempt`` until it succeeds, sleeping 1s, 2s, 4s, 8s in between.

    ``attempt`` must clean up after itself when it fails (e.g. close the
    client it created). After ``max_attempts`` failures this raises
    SystemExit: the container exits non-zero and Docker's restart policy
    takes over, which self-heals once the dependency is up.
    """
    last_error: BaseException | None = None
    for number in range(1, max_attempts + 1):
        try:
            result = await attempt()
        except retry_on as exc:
            last_error = exc
            if number == max_attempts:
                break
            delay = delays_s[min(number - 1, len(delays_s) - 1)]
            logger.warning(
                "%s unavailable (attempt %d/%d): %s — retrying in %.0fs",
                target,
                number,
                max_attempts,
                exc,
                delay,
            )
            await asyncio.sleep(delay)
        else:
            logger.info("Connected to %s (attempt %d)", target, number)
            return result
    raise SystemExit(f"FATAL: could not reach {target} after {max_attempts} attempts: {last_error}")
