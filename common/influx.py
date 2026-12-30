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


async def ensure_bucket(
    client: InfluxDBClient, *, org: str, name: str, logger: logging.Logger
) -> None:
    """Create the bucket if it doesn't exist yet (idempotent).

    Both the daemon and the API call this at startup, so neither depends on
    the other having started first: the API used to answer 500 on
    /controls and /events until the daemon had created the events bucket.
    """

    def _ensure() -> None:
        buckets_api = client.buckets_api()
        if buckets_api.find_bucket_by_name(name) is None:
            org_id = client.organizations_api().find_organizations(org=org)[0].id
            buckets_api.create_bucket(bucket_name=name, org_id=org_id)
            logger.info("Created InfluxDB bucket '%s'", name)

    await asyncio.to_thread(_ensure)
