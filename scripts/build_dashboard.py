"""Generate the Grafana dashboard JSON from this file: dashboards as code.

    python scripts/build_dashboard.py          # write ops/grafana/dashboards/aegisscale.json
    python scripts/build_dashboard.py --check  # CI: fail if the JSON is out of date

Hand-edited dashboard JSON is ~1,000 lines nobody reviews. Here each panel is
one line of intent (title, query, unit), so a pull request shows exactly
which signal changed. Standard library only, so CI needs nothing installed.
"""

import json
import sys
from pathlib import Path
from typing import Any

OUT = Path(__file__).resolve().parent.parent / "ops" / "grafana" / "dashboards" / "aegisscale.json"
DS = {"type": "prometheus", "uid": "prometheus"}
WIDTH = 24

_ids = iter(range(1, 1000))


def target(expr: str, legend: str = "", ref: str = "A") -> dict[str, Any]:
    return {"datasource": DS, "expr": expr, "legendFormat": legend or "__auto", "refId": ref}


def thresholds(*steps: tuple[float | None, str]) -> dict[str, Any]:
    return {"mode": "absolute", "steps": [{"value": v, "color": c} for v, c in steps]}


def stat(
    title: str,
    expr: str,
    unit: str,
    steps: tuple[tuple[float | None, str], ...],
    description: str,
) -> dict[str, Any]:
    return {
        "type": "stat",
        "title": title,
        "description": description,
        "datasource": DS,
        "targets": [target(expr)],
        "fieldConfig": {
            "defaults": {"unit": unit, "thresholds": thresholds(*steps), "decimals": 1},
            "overrides": [],
        },
        "options": {
            "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
            "colorMode": "background",
            "graphMode": "none",
            "textMode": "value",
        },
    }


def series(
    title: str,
    targets: list[dict[str, Any]],
    unit: str,
    description: str,
    *,
    stepped: bool = False,
    bars: bool = False,
    stack: bool = False,
    max_: float | None = None,
) -> dict[str, Any]:
    custom: dict[str, Any] = {
        "drawStyle": "bars" if bars else "line",
        "lineInterpolation": "stepAfter" if stepped else "smooth",
        "fillOpacity": 60 if bars else 10,
        "showPoints": "never",
        "stacking": {"mode": "normal" if stack else "none", "group": "A"},
    }
    defaults: dict[str, Any] = {"unit": unit, "custom": custom}
    if max_ is not None:
        defaults["max"] = max_
    return {
        "type": "timeseries",
        "title": title,
        "description": description,
        "datasource": DS,
        "targets": targets,
        "fieldConfig": {"defaults": defaults, "overrides": []},
        "options": {
            "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
            "tooltip": {"mode": "multi", "sort": "desc"},
        },
    }


def quantiles(metric: str, by: str = "") -> list[dict[str, Any]]:
    group = f"sum by (le{', ' + by if by else ''})"
    return [
        target(
            f"histogram_quantile({q}, {group} (rate({metric}_bucket[$__rate_interval])))",
            f"p{int(q * 100)}",
            ref,
        )
        for q, ref in ((0.5, "A"), (0.95, "B"), (0.99, "C"))
    ]


GREEN, ORANGE, RED = "green", "orange", "red"

ROWS: list[tuple[str, int, list[dict[str, Any]]]] = [
    (
        "Health at a glance",
        4,
        [
            stat(
                "Targets up",
                "sum(up) / count(up)",
                "percentunit",
                ((None, RED), (0.99, GREEN)),
                "Share of scrape targets (api, daemon, streamer) answering. Below 100%: something is down.",
            ),
            stat(
                "Since last prediction tick",
                "time() - aegis_daemon_last_tick_timestamp_seconds",
                "s",
                ((None, GREEN), (15, ORANGE), (30, RED)),
                "The daemon ticks every 5 s. A growing number means its loop is stuck even if the process is up.",
            ),
            stat(
                "Since last telemetry",
                "time() - aegis_streamer_last_publish_timestamp_seconds",
                "s",
                ((None, GREEN), (15, ORANGE), (30, RED)),
                "Time since the streamer last published. Stale input means stale forecasts.",
            ),
            stat(
                "Alerts firing",
                'count(ALERTS{alertstate="firing"}) or vector(0)',
                "none",
                ((None, GREEN), (1, RED)),
                "Prometheus alerts from ops/prometheus-rules.yml. Details: http://localhost:9090/alerts",
            ),
            stat(
                "API 5xx ratio (5m)",
                'sum(rate(aegis_http_requests_total{status=~"5.."}[5m]))'
                " / sum(rate(aegis_http_requests_total[5m])) or vector(0)",
                "percentunit",
                ((None, GREEN), (0.01, ORANGE), (0.05, RED)),
                "Share of API requests failing on the server side.",
            ),
            stat(
                "API p95 latency (5m)",
                "histogram_quantile(0.95, sum by (le)"
                " (rate(aegis_http_request_duration_seconds_bucket[5m])))",
                "s",
                ((None, GREEN), (0.25, ORANGE), (0.5, RED)),
                "95% of API requests finish faster than this.",
            ),
        ],
    ),
    (
        "Autoscaler decisions",
        8,
        [
            series(
                "CPU forecast, 15 min ahead",
                [target('aegis_daemon_forecast_value{metric="cpu"}', "{{service}}")],
                "percent",
                "What the daemon expects CPU to be: at T+15 min (linear), or at the predicted breach moment (Holt-Winters). Scale-out triggers above the policy threshold.",
                max_=100,
            ),
            series(
                "Forecast confidence",
                [target("aegis_daemon_forecast_confidence", "{{service}} {{metric}}")],
                "percentunit",
                "Holt-Winters: probability of a breach. Linear: R², how well a line explains the last 60 s. Both are compared with the same gate (0.80 by default).",
                max_=1,
            ),
            series(
                "Forecasting model in use",
                [
                    target(
                        "sum by (service, model) (rate(aegis_daemon_forecasts_total[1m]))",
                        "{{service}} {{model}}",
                    )
                ],
                "short",
                "Forecasts per second by model. Linear at start-up; Holt-Winters takes over once it has seen two cycles of the load (about 10-14 min).",
            ),
            series(
                "Replicas",
                [target("aegis_daemon_replicas", "{{service}}")],
                "none",
                "Replica count per service, as the daemon tracks it (real Deployments with ACTUATOR=kubernetes). Steps up on scale-out.",
                stepped=True,
            ),
            series(
                "Scaling events (per 5 min)",
                [
                    target(
                        "sum by (service, action) (increase(aegis_daemon_scaling_events_total[5m]))",
                        "{{service}} {{action}}",
                    )
                ],
                "none",
                "SCALE_OUT adds capacity; ALERT_MEMORY_PRESSURE flags a likely leak (restart, don't scale).",
                bars=True,
                stack=True,
            ),
        ],
    ),
    (
        "Telemetry pipeline",
        8,
        [
            series(
                "Throughput: published vs ingested",
                [
                    target(
                        "sum by (service) (rate(aegis_streamer_published_total[$__rate_interval]))",
                        "published {{service}}",
                        "A",
                    ),
                    target(
                        "sum by (service) (rate(aegis_daemon_readings_total[$__rate_interval]))",
                        "ingested {{service}}",
                        "B",
                    ),
                ],
                "reqps",
                "Messages per second leaving the streamer and reaching the daemon. A persistent gap means lag or loss.",
            ),
            series(
                "Prediction tick duration",
                quantiles("aegis_daemon_prediction_tick_seconds"),
                "s",
                "Time to fit and forecast all services. Must stay well under the 5 s tick.",
            ),
            series(
                "Failures (per 5 min)",
                [
                    target(
                        "increase(aegis_daemon_readings_dropped_total[5m])", "dropped readings", "A"
                    ),
                    target(
                        "sum by (operation) (increase(aegis_daemon_store_write_failures_total[5m]))",
                        "store write failed: {{operation}}",
                        "B",
                    ),
                    target(
                        "increase(aegis_streamer_publish_failures_total[5m])", "publish failed", "C"
                    ),
                ],
                "none",
                "Should be flat at zero. Each line has an alert.",
                bars=True,
            ),
        ],
    ),
    (
        "REST API",
        8,
        [
            series(
                "Requests per second",
                [
                    target(
                        "sum by (route, status) (rate(aegis_http_requests_total[$__rate_interval]))",
                        "{{route}} {{status}}",
                    )
                ],
                "reqps",
                "Traffic by route and status code (the dashboard app is the main client).",
                stack=True,
            ),
            series(
                "Latency",
                quantiles("aegis_http_request_duration_seconds"),
                "s",
                "p50 is the typical request, p99 the worst 1%: tail latency is what users notice.",
            ),
        ],
    ),
]


def build() -> dict[str, Any]:
    panels: list[dict[str, Any]] = []
    y = 0
    for row_title, height, row_panels in ROWS:
        panels.append(
            {
                "type": "row",
                "title": row_title,
                "id": next(_ids),
                "collapsed": False,
                "gridPos": {"h": 1, "w": WIDTH, "x": 0, "y": y},
                "panels": [],
            }
        )
        y += 1
        width = WIDTH // len(row_panels)
        for i, panel in enumerate(row_panels):
            panel["id"] = next(_ids)
            panel["gridPos"] = {"h": height, "w": width, "x": i * width, "y": y}
            panels.append(panel)
        y += height
    return {
        "uid": "aegisscale-overview",
        "title": "AegisScale overview",
        "description": "Health, scaling decisions, telemetry pipeline and API. Generated by scripts/build_dashboard.py.",
        "tags": ["aegisscale"],
        "timezone": "browser",
        "editable": False,
        "graphTooltip": 1,  # shared crosshair: line up a spike across panels
        "refresh": "10s",
        "time": {"from": "now-30m", "to": "now"},
        "schemaVersion": 39,
        "panels": panels,
    }


def main() -> int:
    text = json.dumps(build(), indent=2) + "\n"
    if "--check" in sys.argv:
        if not OUT.exists() or OUT.read_text() != text:
            print(f"{OUT} is out of date: run python scripts/build_dashboard.py")
            return 1
        return 0
    OUT.write_text(text)
    print(f"wrote {OUT}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
