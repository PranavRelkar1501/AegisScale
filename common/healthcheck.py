"""Container healthcheck: is a service's main loop still making progress?

A process can be alive but stuck (a blocked event loop, a wedged
connection). Services that have no HTTP API publish a "last progress"
timestamp gauge on their Prometheus endpoint; this check scrapes it and
fails when it is missing or older than ``--max-age`` seconds.

    python -m common.healthcheck --metric aegis_daemon_last_tick_timestamp_seconds

Exit code 0 = healthy, 1 = unhealthy (Docker's healthcheck contract).
"""

from __future__ import annotations

import argparse
import sys
import time
import urllib.request


def gauge_value(exposition: str, metric: str) -> float | None:
    """The value of an unlabelled gauge in Prometheus text format."""
    for line in exposition.splitlines():
        name, _, value = line.partition(" ")
        if name == metric:
            try:
                return float(value)
            except ValueError:
                return None
    return None


def is_fresh(exposition: str, metric: str, *, now: float, max_age_s: float) -> bool:
    stamp = gauge_value(exposition, metric)
    return stamp is not None and stamp > 0 and now - stamp <= max_age_s


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--metric", required=True, help="timestamp gauge to check")
    parser.add_argument("--port", type=int, default=9100)
    parser.add_argument("--max-age", type=float, default=30.0, help="seconds")
    args = parser.parse_args(argv)
    try:
        url = f"http://127.0.0.1:{args.port}/metrics"
        with urllib.request.urlopen(url, timeout=3) as response:
            text = response.read().decode()
    except OSError as exc:
        print(f"unhealthy: metrics endpoint unreachable: {exc}", file=sys.stderr)
        return 1
    if not is_fresh(text, args.metric, now=time.time(), max_age_s=args.max_age):
        print(f"unhealthy: {args.metric} missing or older than {args.max_age}s", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
