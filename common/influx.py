"""InfluxDB connection bootstrap shared by the daemon and the API."""

from __future__ import annotations

import asyncio
import logging

from influxdb_client import InfluxDBClient

from common.retry import retry_with_backoff


async def connect_influx(
    *, url: str, token: str, org: str, logger: logging.Logger
) -> InfluxDBClient:
    """Return a client whose ping succeeded, retrying with backoff."""

    async def attempt() -> InfluxDBClient:
        client = InfluxDBClient(url=url, token=token, org=org, timeout=10_000)
        try:
            if not await asyncio.to_thread(client.ping):
                raise ConnectionError("InfluxDB ping returned unhealthy")
        except BaseException:
            client.close()
            raise
        return client

    # Any failure here (DNS, refused connection, HTTP error, bad token) means
    # "not ready yet" at boot, so retry on all of them.
    return await retry_with_backoff(attempt, target=f"InfluxDB at {url}", logger=logger)
