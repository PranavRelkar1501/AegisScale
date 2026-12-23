"""Domain constants that every service must agree on."""

from __future__ import annotations

from typing import Final

# The simulated microservices. The streamer emits telemetry for exactly
# these; the daemon, API and dashboard key their state off the same tuple.
SERVICES: Final[tuple[str, ...]] = ("auth-service", "payment-gateway", "order-api")

# Operator-control defaults, used until an operator has written a value.
# alpha 0.30 maps to the specified 0.80 confidence gate (see
# daemon/autoscaler/forecasting.py: confidence_gate).
DEFAULT_ALPHA: Final[float] = 0.30
DEFAULT_AUTO_SCALING: Final[bool] = True
ALPHA_MIN: Final[float] = 0.01
ALPHA_MAX: Final[float] = 1.0

# system_status values of a scaling_event record. Use these names rather
# than string literals, so a typo is an ImportError, not a silent mismatch.
STATUS_PENDING_SCALE_OUT: Final[str] = "PENDING_MOCK_SCALE_OUT"
STATUS_EXECUTED: Final[str] = "EXECUTED_SUCCESSFULLY"
STATUS_PENDING_MANUAL: Final[str] = "PENDING_MANUAL_APPROVAL"
STATUS_ANOMALY_LOGGED: Final[str] = "ANOMALY_LOGGED"
# The actuator (e.g. the Kubernetes API) refused or didn't answer: the
# replicas were NOT changed, and the registry was rolled back to match.
STATUS_ACTUATION_FAILED: Final[str] = "ACTUATION_FAILED"
SCALING_EVENT_STATUSES: Final[tuple[str, ...]] = (
    STATUS_PENDING_SCALE_OUT,
    STATUS_EXECUTED,
    STATUS_PENDING_MANUAL,
    STATUS_ANOMALY_LOGGED,
    STATUS_ACTUATION_FAILED,
)
