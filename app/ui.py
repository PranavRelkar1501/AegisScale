"""Full-stack interactive monitoring dashboard.

Streamlit + Plotly front-end over the AegisScale REST API (api_client.py);
it holds an API key and no database credentials:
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

import logging
from typing import Final

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from api_client import ApiClient
from common.constants import (
    ALPHA_MAX,
    ALPHA_MIN,
    DEFAULT_ALPHA,
    DEFAULT_AUTO_SCALING,
    SERVICES,
    STATUS_ACTUATION_FAILED,
    STATUS_ANOMALY_LOGGED,
    STATUS_EXECUTED,
    STATUS_PENDING_MANUAL,
    STATUS_PENDING_SCALE_OUT,
)
from common.logs import json_stream_handler
from common.settings import DashboardSettings

# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------
settings = DashboardSettings()

# Validated dark-surface categorical palette (fixed slot order, never cycled)
# plus the reserved status yellow for scale-out flashes.
SERIES_COLORS: Final[dict[str, str]] = {
    "auth-service": "#3987e5",  # blue  — slot 1
    "payment-gateway": "#199e70",  # aqua  — slot 2
    "order-api": "#c98500",  # yellow — slot 3
}
FLASH_WARNING: Final[str] = "#fab219"

METRIC_FIELDS: Final[dict[str, tuple[str, str, str]]] = {
    # label -> (telemetry field, forecast field, y-axis title)
    "CPU %": ("cpu_percentage", "cpu_forecast", "CPU utilization (%)"),
    "Requests / second": ("requests_per_second", "rps_forecast", "Requests per second"),
    "RAM %": ("ram_percentage", "ram_forecast", "RAM utilization (%)"),
}

FLASH_WINDOW_S: Final[float] = 20.0
FORECAST_HORIZON_MIN: Final[int] = 15
# Enough newest records to fill the root-cause feed after de-duplicating
# (an event has up to two records: PENDING, then EXECUTED).
FEED_EVENTS: Final[int] = 12
FEED_RECORDS: Final[int] = 100

logger = logging.getLogger("dashboard")
# Streamlit re-executes this whole script on every interaction; without the
# guard each rerun would attach another handler and duplicate every line.
if not logger.handlers:
    logger.addHandler(json_stream_handler())
    logger.setLevel(logging.INFO)
    logger.propagate = False  # keep Streamlit's own root config out of it


# --------------------------------------------------------------------------
# API access
# --------------------------------------------------------------------------
@st.cache_resource(show_spinner=False)
def api() -> ApiClient:
    return ApiClient(
        settings.api_url,
        settings.api_key.get_secret_value(),
        timeout_s=settings.api_timeout_s,
    )


def api_unavailable() -> None:
    st.warning(f"Can't reach the AegisScale API at {settings.api_url}; retrying…", icon="⚠️")


# --------------------------------------------------------------------------
# Narrative generation (mock automated post-mortem)
# --------------------------------------------------------------------------
def build_postmortem(row: pd.Series) -> str:
    service = str(row.get("target_service", "unknown"))
    context = str(row.get("metric_context", ""))
    before = row.get("replicas_before", "?")
    after = row.get("replicas_after", "?")
    added = int(after) - int(before) if pd.notna(before) and pd.notna(after) else 0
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
    STATUS_PENDING_SCALE_OUT: f"🟡 {STATUS_PENDING_SCALE_OUT}",
    STATUS_EXECUTED: f"🟢 {STATUS_EXECUTED}",
    STATUS_PENDING_MANUAL: f"🟠 {STATUS_PENDING_MANUAL}",
    STATUS_ANOMALY_LOGGED: f"🔵 {STATUS_ANOMALY_LOGGED}",
    STATUS_ACTUATION_FAILED: f"🔴 {STATUS_ACTUATION_FAILED}",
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
    "Live telemetry via Redpanda → AI forecasting daemon → InfluxDB → REST API → this console. "
    f"Forecast horizon: T+{FORECAST_HORIZON_MIN} minutes."
)


def _save_controls(*, alpha: float | None = None, auto_scaling: bool | None = None) -> None:
    """Persist only the knob that moved (PATCH), and say so if that failed."""
    if api().update_controls(alpha=alpha, auto_scaling=auto_scaling) is None:
        st.toast("Couldn't reach the API: the change was not saved.", icon="⚠️")
        st.session_state.pop("controls_seeded", None)  # re-sync once it's back
    else:
        logger.info("Operator controls updated: alpha=%s auto_scaling=%s", alpha, auto_scaling)


def _on_alpha_change() -> None:
    """Persist alpha, only ever in response to an operator moving the slider."""
    _save_controls(alpha=st.session_state["alpha"])


def _on_auto_scaling_change() -> None:
    """Persist the scaling mode, only ever in response to an operator flipping it."""
    _save_controls(auto_scaling=st.session_state["auto_scaling"])


# Seed the widgets from the stored controls once per browser session.
# Writing on page load instead would reset any value set through the API
# (or by another open dashboard) back to the widget defaults every time
# someone opened the page. If the API is unreachable, show the defaults
# for now and seed on a later rerun, rather than keeping them for good.
if "controls_seeded" not in st.session_state:
    stored = api().controls()
    if stored is not None:
        st.session_state["alpha"] = min(ALPHA_MAX, max(ALPHA_MIN, stored[0]))
        st.session_state["auto_scaling"] = stored[1]
        st.session_state["controls_seeded"] = True
    else:
        st.session_state.setdefault("alpha", DEFAULT_ALPHA)
        st.session_state.setdefault("auto_scaling", DEFAULT_AUTO_SCALING)

with st.sidebar:
    st.header("⚙️ System Knobs")
    alpha = st.slider(
        "Model Anomaly Sensitivity Alpha",
        min_value=ALPHA_MIN,
        max_value=ALPHA_MAX,
        step=0.01,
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
    if "controls_seeded" not in st.session_state:
        st.caption("⚠️ Showing default knobs: the API could not be reached to load the stored ones.")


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

    telemetry = api().telemetry(window_minutes=5)
    forecasts = api().forecasts()

    if telemetry is None:
        api_unavailable()
        return
    if telemetry.empty:
        st.info("Waiting for telemetry to arrive…")
        return

    fig = go.Figure()
    for service in SERVICES:
        history = telemetry[telemetry["service_name"] == service].sort_values("time")
        if history.empty or field not in history:
            continue
        color = SERIES_COLORS[service]
        fig.add_trace(
            go.Scatter(
                x=history["time"],
                y=history[field],
                mode="lines",
                name=service,
                line={"color": color, "width": 2},
                hovertemplate=f"{service}<br>%{{x|%H:%M:%S}} — %{{y:.1f}}<extra></extra>",
            )
        )
        # Dashed predictive vector: last observed point → T+15m forecast.
        if forecasts is not None and forecast_field in forecasts.columns:
            row = forecasts[forecasts["service_name"] == service]
            if not row.empty and pd.notna(row.iloc[0].get(forecast_field)):
                last_t = history["time"].iloc[-1]
                last_v = float(history[field].iloc[-1])
                horizon_t = last_t + pd.Timedelta(minutes=FORECAST_HORIZON_MIN)
                fig.add_trace(
                    go.Scatter(
                        x=[last_t, horizon_t],
                        y=[last_v, float(row.iloc[0][forecast_field])],
                        mode="lines",
                        name=f"{service} · AI forecast",
                        line={"color": color, "width": 2, "dash": "dash"},
                        opacity=0.75,
                        hovertemplate=f"{service} forecast<br>%{{y:.1f}} @ T+15m<extra></extra>",
                    )
                )

    fig.update_layout(
        template="plotly_dark",
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        height=420,
        margin={"l": 10, "r": 10, "t": 30, "b": 10},
        yaxis_title=y_title,
        xaxis_title=None,
        legend={"orientation": "h", "yanchor": "bottom", "y": 1.02},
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
    replicas = api().replicas()
    pending = api().events(window_minutes=1, status=STATUS_PENDING_SCALE_OUT)
    if replicas is None:
        api_unavailable()

    flashing: set[str] = set()
    if pending is not None and not pending.empty:
        now = pd.Timestamp.now(tz="UTC")
        recent = pending[(now - pending["time"]).dt.total_seconds() < FLASH_WINDOW_S]
        flashing = set(recent["target_service"].astype(str))

    columns = st.columns(len(SERVICES))
    for column, service in zip(columns, SERVICES, strict=True):
        count = 2
        if replicas is not None and not replicas.empty:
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
    events = api().events(window_minutes=120, limit=FEED_RECORDS)
    if events is None:
        api_unavailable()
        return
    if events.empty:
        st.info(
            "No anomalies recorded yet — the first scaling events usually appear within a minute of the streamer starting."
        )
        return

    # Records arrive newest first, so keeping the first per event id shows
    # its terminal state (EXECUTED supersedes PENDING).
    events = events.drop_duplicates(subset=["event_id"], keep="first")

    for _, row in events.head(FEED_EVENTS).iterrows():
        ts = pd.Timestamp(row["time"]).strftime("%H:%M:%S UTC")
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
