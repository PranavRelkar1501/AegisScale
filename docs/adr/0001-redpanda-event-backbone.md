# 0001. Redpanda (Kafka API) as the event backbone

**Status:** Accepted

## Context

Telemetry is produced continuously (three services at 1 Hz, more in any
real cluster) and consumed by a daemon that may be restarting, slow, or
not yet up. Producer and consumer must be decoupled in time and failure:
the streamer must not block or lose its schedule because the daemon is
down, and the daemon must not care who produces telemetry. The project
also has to run on a laptop with `docker compose up`, with no cloud
services.

## Decision

Use a Kafka-compatible log, run as **Redpanda** (single binary, `dev-container`
mode), with one topic `system-telemetry`. Messages are JSON, keyed by
`service_name`, so every service's readings stay ordered within a
partition. Services use the standard Kafka client (`aiokafka`), so nothing
is tied to Redpanda specifically.

## Consequences

- Producer and consumer fail independently; the integration suite shows
  the streamer going unhealthy and recovering when the broker restarts,
  without the daemon noticing beyond a gap.
- Keying by service is what makes horizontal scaling of the daemon
  straightforward later: partition by service and run N consumers in the
  same group, each owning its services' windows (see ARCHITECTURE.md §9).
- The Kafka API is the industry default, so the same code would run against
  Apache Kafka, Confluent or MSK.
- One more stateful service to operate, and JSON has no enforced schema:
  the contract lives in tests (a schema registry is the scale-up path).

## Alternatives considered

- **Apache Kafka:** the same API, but a JVM and (historically) ZooKeeper
  or KRaft quorum to run locally; heavier for a laptop demo with no
  functional gain here.
- **RabbitMQ / Redis Streams:** fine for work queues, but no Kafka
  ecosystem compatibility, and replay and partitioned consumer groups are
  either missing or less natural.
- **Direct HTTP from streamer to daemon:** couples their uptime and
  backpressure; a daemon restart would drop data or stall the producer.
