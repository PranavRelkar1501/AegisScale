"""Full-stack interactive monitoring dashboard.

Streamlit + Plotly front-end over InfluxDB:
  * View 1 — real-time analytical panel: trailing 5 minutes of metrics per
    service with a dashed 15-minute AI forecast vector.
  * View 2 — cluster topology matrix: live replica cards that flash yellow
    while a PENDING_MOCK_SCALE_OUT event is in flight.
  * View 3 — root-cause summary panel: historical anomaly feed with a mock
    automated post-mortem narrative.

Panels are Streamlit fragments with independent ``run_every`` cadences so
data refreshes stream in the background without full-page reruns.
"""

from __future__ import annotations

import json
import logging
import os
import sys
from datetime import datetime, timezone
from typing import Any, Final

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------
INFLUX_URL: Final[str] = os.getenv("INFLUX_URL", "http://influxdb:8086")
INFLUX_TOKEN: Final[str] = os.getenv("INFLUX_TOKEN", "local-dev-super-secret-token")
INFLUX_ORG: Final[str] = os.getenv("INFLUX_ORG", "autoscaler-org")
RAW_BUCKET: Final[str] = os.getenv("RAW_BUCKET", "telemetry_raw")
EVENTS_BUCKET: Final[str] = os.getenv("EVENTS_BUCKET", "autoscaling_events")

SERVICES: Final[tuple[str, ...]] = ("auth-service", "payment-gateway", "order-api")

# Validated dark-surface categorical palette (fixed slot order, never cycled)
# plus the reserved status yellow for scale-out flashes.
SERIES_COLORS: Final[dict[str, str]] = {
    "auth-service": "#3987e5",     # blue  — slot 1
    "payment-gateway": "#199e70",  # aqua  — slot 2
    "order-api": "#c98500",        # yellow — slot 3
}
FLASH_WARNING: Final[str] = "#fab219"

METRIC_FIELDS: Final[dict[str, tuple[str, str, str]]] = {
    # label -> (telemetry field, forecast field, y-axis title)
    "CPU %": ("cpu_percentage", "cpu_forecast", "CPU utilization (%)"),
    "Requests / second": ("requests_per_second", "rps_forecast", "Requests per second"),
    "RAM %": ("ram_percentage", "ram_forecast", "RAM utilization (%)"),
}

# Mirrors daemon/predictor.py's OperatorControls defaults, used until an
# operator has written a value.
DEFAULT_ALPHA: Final[float] = 0.30
DEFAULT_AUTO_SCALING: Final[bool] = True

FLASH_WINDOW_S: Final[float] = 20.0
FORECAST_HORIZON_MIN: Final[int] = 15

class JsonLogFormatter(logging.Formatter):
    """Structured single-line JSON log records, same shape as the other services.

    Built with json.dumps: the previous %-style template produced invalid
    JSON whenever a message or traceback contained a quote or newline.
    """

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload)


logger = logging.getLogger("dashboard")
# Streamlit re-executes this whole script on every interaction; without the
# guard each rerun would attach another handler and duplicate every line.
if not logger.handlers:
    _handler = logging.StreamHandler(sys.stdout)
    _handler.setFormatter(JsonLogFormatter())
    logger.addHandler(_handler)
    logger.setLevel(logging.INFO)
    logger.propagate = False  # keep Streamlit's own root config out of it


# --------------------------------------------------------------------------
# Influx access layer
# --------------------------------------------------------------------------
@st.cache_resource(show_spinner=False)
def influx_client() -> InfluxDBClient:
    return InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG, timeout=10_000)


def query_frame(flux: str) -> pd.DataFrame:
    """Run a Flux query and normalize the result into one DataFrame."""
    try:
        result = influx_client().query_api().query_data_frame(flux)
    except Exception:  # noqa: BLE001
        logger.exception("Flux query failed")
        return pd.DataFrame()
    if isinstance(result, list):
        result = pd.concat(result, ignore_index=True) if result else pd.DataFrame()
    return result


def telemetry_last_5m() -> pd.DataFrame:
    return query_frame(f'''
        from(bucket: "{RAW_BUCKET}")
          |> range(start: -5m)
          |> filter(fn: (r) => r._measurement == "telemetry")
          |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
          |> keep(columns: ["_time", "service_name", "cpu_percentage",
                            "ram_percentage", "requests_per_second"])
    ''')


def latest_forecasts() -> pd.DataFrame:
    df = query_frame(f'''
        from(bucket: "{RAW_BUCKET}")
          |> range(start: -2m)
          |> filter(fn: (r) => r._measurement == "forecast")
          |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
    ''')
    if df.empty:
        return df
    return df.sort_values("_time").groupby("service_name", as_index=False).last()


def replica_state() -> pd.DataFrame:
    df = query_frame(f'''
        from(bucket: "{EVENTS_BUCKET}")
          |> range(start: -15m)
          |> filter(fn: (r) => r._measurement == "replica_state")
          |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
    ''')
    if df.empty:
        return df
    return df.sort_values("_time").groupby("service_name", as_index=False).last()


def scaling_events(window: str = "-2h") -> pd.DataFrame:
    df = query_frame(f'''
        from(bucket: "{EVENTS_BUCKET}")
          |> range(start: {window})
          |> filter(fn: (r) => r._measurement == "scaling_event")
          |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
    ''')
    if df.empty:
        return df
    return df.sort_values("_time", ascending=False)


def read_operator_controls() -> tuple[float, bool]:
    """Latest operator controls, from whoever wrote them (this UI or the API).

    Same query and 24h lookback the daemon uses, so the sidebar shows what
    the daemon is actually acting on. Falls back to the daemon's defaults.
    """
    df = query_frame(f'''
        from(bucket: "{EVENTS_BUCKET}")
          |> range(start: -24h)
          |> filter(fn: (r) => r._measurement == "operator_controls")
          |> last()
          |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
    ''')
    alpha, auto_scaling = DEFAULT_ALPHA, DEFAULT_AUTO_SCALING
    if df.empty:
        return alpha, auto_scaling
    # Fields are written independently, so last() can return them at
    # different timestamps, i.e. on different pivoted rows. Take each
    # field's latest non-null value rather than just the newest row.
    df = df.sort_values("_time")
    if "alpha" in df.columns and not (values := df["alpha"].dropna()).empty:
        alpha = min(1.0, max(0.01, float(values.iloc[-1])))
    if "auto_scaling" in df.columns and not (values := df["auto_scaling"].dropna()).empty:
        auto_scaling = bool(values.iloc[-1])
    return alpha, auto_scaling


def write_operator_controls(
    *, alpha: float | None = None, auto_scaling: bool | None = None
) -> None:
    """Write only the knob(s) given.

    Writing both on every change let a stale tab revert a value that was
    changed elsewhere (e.g. moving alpha also re-wrote an old auto_scaling).
    """
    point = Point("operator_controls").time(datetime.now(timezone.utc), WritePrecision.MS)
    if alpha is not None:
        point = point.field("alpha", float(alpha))
    if auto_scaling is not None:
        point = point.field("auto_scaling", bool(auto_scaling))
    try:
        influx_client().write_api(write_options=SYNCHRONOUS).write(
            bucket=EVENTS_BUCKET, record=point
        )
        logger.info("Operator controls updated: alpha=%s auto_scaling=%s", alpha, auto_scaling)
    except Exception:  # noqa: BLE001
        logger.exception("Failed writing operator controls")


# --------------------------------------------------------------------------
# Narrative generation (mock automated post-mortem)
# --------------------------------------------------------------------------
def build_postmortem(row: pd.Series) -> str:
    service = str(row.get("target_service", "unknown"))
    context = str(row.get("metric_context", ""))
    before = row.get("replicas_before", "?")
    after = row.get("replicas_after", "?")
    added = (
        int(after) - int(before)
        if pd.notna(before) and pd.notna(after)
        else 0
    )
    if "RPS" in context:
        return (
            f"Identified cyclical spike profile on **{service}** matching historical "
            f"DDoS or Flash-Sale signature; pre-emptively provisioned {max(added, 0)} "
            f"additional node(s) to absorb target load before saturation."
        )
    if "RAM" in context:
        return (
            f"Detected monotonic memory-growth signature on **{service}** consistent "
            f"with an unbounded allocation leak; historical pattern indicates an "
            f"automated hard-restart cycle will reclaim heap before OOM."
        )
    if "CPU" in context:
        return (
            f"CPU trajectory on **{service}** projected to saturate compute headroom; "
            f"linear burn-rate matches prior flash-traffic incidents. Provisioned "
            f"{max(added, 0)} additional node(s) to restore scheduling headroom."
        )
    return f"Anomalous trend detected on **{service}**; automated classifier deferred to operator review."


STATUS_BADGES: Final[dict[str, str]] = {
    "PENDING_MOCK_SCALE_OUT": "🟡 PENDING_MOCK_SCALE_OUT",
    "EXECUTED_SUCCESSFULLY": "🟢 EXECUTED_SUCCESSFULLY",
    "PENDING_MANUAL_APPROVAL": "🟠 PENDING_MANUAL_APPROVAL",
    "ANOMALY_LOGGED": "🔵 ANOMALY_LOGGED",
}


# --------------------------------------------------------------------------
# Page setup + sidebar knobs
# --------------------------------------------------------------------------
st.set_page_config(
    page_title="Predictive System Autoscaler",
    page_icon="📡",
    layout="wide",
)

st.markdown(
    """
    <style>
    .svc-card {
        border: 1px solid rgba(255,255,255,0.10);
        border-radius: 12px;
        padding: 1rem 1.2rem;
        margin-bottom: 0.5rem;
        background: rgba(255,255,255,0.02);
    }
    .svc-card h4 { margin: 0 0 0.4rem 0; }
    .svc-card .replicas { font-size: 1.6rem; letter-spacing: 2px; }
    .svc-card.flash { animation: flashY 1.2s ease-in-out 4; }
    @keyframes flashY {
        0%, 100% { background: rgba(255,255,255,0.02); }
        50%      { background: rgba(250,178,25,0.45); border-color: #fab219; }
    }
    </style>
    """,
    unsafe_allow_html=True,
)

st.title("📡 Predictive System Autoscaler")
st.caption(
    "Live telemetry via Redpanda → AI forecasting daemon → InfluxDB → this console. "
    f"Forecast horizon: T+{FORECAST_HORIZON_MIN} minutes."
)

def _on_alpha_change() -> None:
    """Persist alpha, only ever in response to an operator moving the slider."""
    write_operator_controls(alpha=st.session_state["alpha"])


def _on_auto_scaling_change() -> None:
    """Persist the scaling mode, only ever in response to an operator flipping it."""
    write_operator_controls(auto_scaling=st.session_state["auto_scaling"])


# Seed the widgets from the stored controls once per browser session.
# Writing on page load instead would reset any value set through
# PUT /api/v1/controls (or by another open dashboard) back to the widget
# defaults every time someone opened the page.
if "alpha" not in st.session_state:
    st.session_state["alpha"], st.session_state["auto_scaling"] = read_operator_controls()

with st.sidebar:
    st.header("⚙️ System Knobs")
    alpha = st.slider(
        "Model Anomaly Sensitivity Alpha",
        min_value=0.01, max_value=1.0, step=0.01,
        key="alpha",
        on_change=_on_alpha_change,
        help="Higher alpha lowers the model-confidence gate the daemon requires "
             "before raising a predictive scaling alert.",
    )
    auto_scaling = st.toggle(
        "Automated AI Scaling",
        key="auto_scaling",
        on_change=_on_auto_scaling_change,
        help="Off = Manual Intervention Override Mode: alerts are logged as "
             "PENDING_MANUAL_APPROVAL and no replicas are mutated.",
    )
    mode_label = "🤖 Automated AI Scaling" if auto_scaling else "🧑‍🔧 Manual Intervention Override"
    st.info(f"Active mode: **{mode_label}**")


# --------------------------------------------------------------------------
# View 1 — Real-Time Analytical Panel
# --------------------------------------------------------------------------
@st.fragment(run_every=2.0)
def realtime_panel() -> None:
    st.subheader("View 1 · Real-Time Analytical Panel")
    metric_label = st.radio(
        "Metric", list(METRIC_FIELDS), horizontal=True, label_visibility="collapsed"
    )
    field, forecast_field, y_title = METRIC_FIELDS[metric_label]

    telemetry = telemetry_last_5m()
    forecasts = latest_forecasts()

    if telemetry.empty:
        st.info("Waiting for telemetry to arrive…")
        return

    fig = go.Figure()
    for service in SERVICES:
        history = telemetry[telemetry["service_name"] == service].sort_values("_time")
        if history.empty or field not in history:
            continue
        color = SERIES_COLORS[service]
        fig.add_trace(
            go.Scatter(
                x=history["_time"], y=history[field],
                mode="lines", name=service,
                line=dict(color=color, width=2),
                hovertemplate=f"{service}<br>%{{x|%H:%M:%S}} — %{{y:.1f}}<extra></extra>",
            )
        )
        # Dashed predictive vector: last observed point → T+15m forecast.
        if not forecasts.empty and forecast_field in forecasts.columns:
            row = forecasts[forecasts["service_name"] == service]
            if not row.empty and pd.notna(row.iloc[0].get(forecast_field)):
                last_t = history["_time"].iloc[-1]
                last_v = float(history[field].iloc[-1])
                horizon_t = last_t + pd.Timedelta(minutes=FORECAST_HORIZON_MIN)
                fig.add_trace(
                    go.Scatter(
                        x=[last_t, horizon_t],
                        y=[last_v, float(row.iloc[0][forecast_field])],
                        mode="lines",
                        name=f"{service} · AI forecast",
                        line=dict(color=color, width=2, dash="dash"),
                        opacity=0.75,
                        hovertemplate=f"{service} forecast<br>%{{y:.1f}} @ T+15m<extra></extra>",
                    )
                )

    fig.update_layout(
        template="plotly_dark",
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        height=420,
        margin=dict(l=10, r=10, t=30, b=10),
        yaxis_title=y_title,
        xaxis_title=None,
        legend=dict(orientation="h", yanchor="bottom", y=1.02),
        hovermode="x unified",
    )
    fig.update_xaxes(gridcolor="#2c2c2a", zeroline=False)
    fig.update_yaxes(gridcolor="#2c2c2a", zeroline=False)
    st.plotly_chart(fig, use_container_width=True)


# --------------------------------------------------------------------------
# View 2 — Cluster Topology Matrix
# --------------------------------------------------------------------------
@st.fragment(run_every=3.0)
def topology_panel() -> None:
    st.subheader("View 2 · Cluster Topology Matrix")
    replicas = replica_state()
    recent_events = scaling_events(window="-1m")

    flashing: set[str] = set()
    if not recent_events.empty and "system_status" in recent_events.columns:
        now = pd.Timestamp.now(tz="UTC")
        pending = recent_events[
            (recent_events["system_status"] == "PENDING_MOCK_SCALE_OUT")
            & ((now - recent_events["_time"]).dt.total_seconds() < FLASH_WINDOW_S)
        ]
        flashing = set(pending["target_service"].astype(str))

    columns = st.columns(len(SERVICES))
    for column, service in zip(columns, SERVICES):
        count = 2
        if not replicas.empty:
            row = replicas[replicas["service_name"] == service]
            if not row.empty and pd.notna(row.iloc[0].get("active_replica_count")):
                count = int(row.iloc[0]["active_replica_count"])
        boxes = "🟩" * count
        flash_class = " flash" if service in flashing else ""
        state_line = (
            "⚡ scale-out in progress" if service in flashing else f"{count} active replica(s)"
        )
        column.markdown(
            f"""
            <div class="svc-card{flash_class}">
                <h4>{service}</h4>
                <div class="replicas">{boxes}</div>
                <div>{state_line}</div>
            </div>
            """,
            unsafe_allow_html=True,
        )


# --------------------------------------------------------------------------
# View 3 — Root-Cause Summary Panel
# --------------------------------------------------------------------------
@st.fragment(run_every=5.0)
def rootcause_panel() -> None:
    st.subheader("View 3 · Root-Cause Summary Panel")
    events = scaling_events(window="-2h")
    if events.empty:
        st.info("No anomalies recorded yet — the first flash-sale window lands ~5 minutes after boot.")
        return

    # Show the terminal record per event id (EXECUTED supersedes PENDING).
    if "event_id" in events.columns:
        events = events.drop_duplicates(subset=["event_id"], keep="first")

    for _, row in events.head(12).iterrows():
        ts = pd.Timestamp(row["_time"]).strftime("%H:%M:%S UTC")
        status = str(row.get("system_status", "UNKNOWN"))
        badge = STATUS_BADGES.get(status, status)
        with st.container(border=True):
            left, right = st.columns([3, 1])
            left.markdown(
                f"**{row.get('event_id', 'evt_?')}** · `{row.get('target_service', '?')}` · {ts}\n\n"
                f"{row.get('metric_context', '')}\n\n"
                f"> 🧠 *Automated post-mortem:* {build_postmortem(row)}"
            )
            right.markdown(
                f"{badge}\n\n"
                f"Replicas: **{row.get('replicas_before', '?')} → {row.get('replicas_after', '?')}**"
            )


realtime_panel()
st.divider()
topology_panel()
st.divider()
rootcause_panel()
