"""Predictive autoscaling engine, in layers (dependencies point inward).

    domain       value objects: Sample, Forecast, ScalingEvent, controls
    forecasting  the model: sliding window, linear fit, confidence gate
    policy       decisions: which forecast breaches, and what to do about it
    registry     replica bookkeeping (mock actuation)
    ports        Protocols the engine needs from the outside world
    service      orchestration: ingest/predict loops, lifecycle
    adapters/    Kafka and InfluxDB implementations of the ports

Everything except ``adapters`` is free of I/O libraries, so the decision
logic is unit-tested with plain values and the loops with in-memory fakes.
``predictor.py`` (next to this package) is the composition root: the only
place that reads settings and wires real adapters into the service.
"""
