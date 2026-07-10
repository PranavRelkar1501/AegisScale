"""Unit tests for the simulated telemetry/anomaly generation in streamer/main.py."""

from __future__ import annotations

import random

import streamer_main as sm


def test_clamp_bounds_values():
    assert sm._clamp(150.0, 0.0, 100.0) == 100.0
    assert sm._clamp(-10.0, 0.0, 100.0) == 0.0
    assert sm._clamp(50.0, 0.0, 100.0) == 50.0


def test_sample_metrics_baseline_service_stays_near_profile_mean():
    random.seed(1234)
    profile = sm.ServiceProfile(name="payment-gateway")
    metrics = sm.sample_metrics(profile, elapsed_s=0.0)
    assert 0.0 <= metrics["cpu_percentage"] <= 100.0
    assert 0.0 <= metrics["ram_percentage"] <= 100.0
    assert metrics["requests_per_second"] >= 0


def test_flash_sale_ramps_order_api_rps_toward_peak():
    random.seed(1234)
    profile = next(p for p in sm.SERVICES if p.name == "order-api")
    early = sm.sample_metrics(profile, elapsed_s=0.0)
    late = sm.sample_metrics(profile, elapsed_s=sm.FLASH_SALE_DURATION_S - 1.0)
    assert late["requests_per_second"] > early["requests_per_second"]
    assert late["cpu_percentage"] > early["cpu_percentage"]


def test_flash_sale_window_resets_outside_the_spike_duration():
    random.seed(1234)
    profile = next(p for p in sm.SERVICES if p.name == "order-api")
    # Just after the flash-sale window closes, RPS should have fallen back
    # toward baseline rather than staying pinned near the peak.
    quiet = sm.sample_metrics(profile, elapsed_s=sm.FLASH_SALE_DURATION_S + 30.0)
    assert quiet["requests_per_second"] < sm.FLASH_SALE_PEAK_RPS * 0.5


def test_memory_leak_ramps_auth_service_ram_monotonically():
    random.seed(1234)
    profile = next(p for p in sm.SERVICES if p.name == "auth-service")
    early = sm.sample_metrics(profile, elapsed_s=0.0)
    mid = sm.sample_metrics(profile, elapsed_s=150.0)
    assert mid["ram_percentage"] > early["ram_percentage"]
    assert mid["ram_percentage"] <= sm.MEMORY_LEAK_CEILING


def test_memory_leak_resets_once_ceiling_is_crossed():
    random.seed(1234)
    profile = next(p for p in sm.SERVICES if p.name == "auth-service")
    # The deterministic ramp climbs to MEMORY_LEAK_CEILING and then the
    # service is treated as crashed/restarted: RAM falls back to the noisy
    # baseline for the remainder of the period.
    ceiling_phase_s = (sm.MEMORY_LEAK_CEILING - profile.ram_mean) / sm.MEMORY_LEAK_RATE_PCT_S
    just_before_ceiling = sm.sample_metrics(profile, elapsed_s=ceiling_phase_s - 1.0)
    just_after_ceiling = sm.sample_metrics(profile, elapsed_s=ceiling_phase_s + 1.0)
    assert just_before_ceiling["ram_percentage"] > 90.0
    assert just_after_ceiling["ram_percentage"] < just_before_ceiling["ram_percentage"]


def test_build_payload_shape():
    random.seed(1234)
    profile = sm.SERVICES[0]
    payload = sm.build_payload(profile, elapsed_s=10.0)
    assert payload["service_name"] == profile.name
    assert payload["current_replicas"] == profile.replicas
    assert set(payload["metrics"]) == {"cpu_percentage", "ram_percentage", "requests_per_second"}
    assert payload["timestamp"].endswith("Z")
