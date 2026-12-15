"""Prometheus metrics (DESIGN §1, §9). Wall-clock numbers only: detectors never see these (P1).

One process-wide registry. Services update plain Python counters in their hot loop (the
``Stats`` dataclasses) and call :func:`record_*` once per batch, so a metric costs a few
increments per batch, not per message. Workers expose the registry on ``metrics_port``
(:func:`serve_metrics`); the API serves it on ``/metrics``.

Labels are low-cardinality on purpose: event type, outcome. Never an MMSI.
"""

import time
from collections.abc import Iterable

from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
    start_http_server,
)
from prometheus_client.core import GaugeMetricFamily, Metric
from prometheus_client.registry import Collector

REGISTRY = CollectorRegistry(auto_describe=True)

# 1 ms .. 30 s, roughly x1.6 per step: percentiles read off a histogram are only as fine as
# its buckets, and a latency benchmark needs finer ones than the Prometheus defaults.
LATENCY_BUCKETS = (
    0.001,
    0.0016,
    0.0025,
    0.004,
    0.0063,
    0.01,
    0.016,
    0.025,
    0.04,
    0.063,
    0.1,
    0.16,
    0.25,
    0.4,
    0.63,
    1.0,
    1.6,
    2.5,
    4.0,
    6.3,
    10.0,
    16.0,
    30.0,
)
BATCH_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0)

ENTRIES = Counter(
    "darkwake_entries_processed_total",
    "Stream entries applied by this worker (positions and watermarks).",
    registry=REGISTRY,
)
BATCHES = Counter("darkwake_batches_total", "Batches committed.", registry=REGISTRY)
BATCH_SECONDS = Histogram(
    "darkwake_batch_seconds",
    "Wall time of one batch: process, write, publish, checkpoint+ack.",
    buckets=BATCH_BUCKETS,
    registry=REGISTRY,
)
ROWS_SENT = Counter(
    "darkwake_position_rows_sent_total", "Position rows sent to Postgres.", registry=REGISTRY
)
EVENTS = Counter(
    "darkwake_events_total",
    "Anomaly events emitted by the detectors (before idempotency).",
    ["type", "status"],
    registry=REGISTRY,
)
DEADLETTERED = Counter(
    "darkwake_deadlettered_total", "Entries moved to the deadletter stream.", registry=REGISTRY
)
CHECKPOINTS = Counter("darkwake_checkpoints_total", "Checkpoints committed.", registry=REGISTRY)
CHECKPOINT_BYTES = Counter(
    "darkwake_checkpoint_bytes_total", "Checkpoint payload bytes written.", registry=REGISTRY
)
CHECKPOINT_SECONDS = Histogram(
    "darkwake_checkpoint_seconds",
    "Wall time of the checkpoint+ack script (one shard).",
    buckets=BATCH_BUCKETS,
    registry=REGISTRY,
)
SHARDS_OWNED = Gauge("darkwake_shards_owned", "Shards this tracker holds.", registry=REGISTRY)
LEASE_EVENTS = Counter(
    "darkwake_lease_events_total",
    "Lease transitions on this worker.",
    ["outcome"],  # acquired | released | lost
    registry=REGISTRY,
)
INGEST_TO_COMMIT = Histogram(
    "darkwake_ingest_to_commit_seconds",
    "Wall time from the ingestor stamping a fix to its row being committed (includes the "
    "reorder buffer's wait for the watermark).",
    buckets=LATENCY_BUCKETS,
    registry=REGISTRY,
)
RENDEZVOUS_TICK_SECONDS = Histogram(
    "darkwake_rendezvous_batch_seconds",
    "Wall time of one rendezvous batch.",
    buckets=BATCH_BUCKETS,
    registry=REGISTRY,
)
RENDEZVOUS_ENTRIES = Counter(
    "darkwake_rendezvous_entries_total", "positions.slow entries applied.", registry=REGISTRY
)
API_REQUESTS = Counter(
    "darkwake_api_requests_total",
    "HTTP requests served.",
    ["route", "status"],
    registry=REGISTRY,
)
API_SECONDS = Histogram(
    "darkwake_api_request_seconds",
    "HTTP request latency by route template.",
    ["route"],
    buckets=LATENCY_BUCKETS,
    registry=REGISTRY,
)
WS_CLIENTS = Gauge("darkwake_ws_clients", "Connected /ws/events clients.", registry=REGISTRY)
WS_DROPPED = Counter(
    "darkwake_ws_dropped_total", "Slow WebSocket clients disconnected.", registry=REGISTRY
)


class _ProcessCpu(Collector):
    """CPU seconds of this process, portable (``process_cpu_seconds_total`` is Linux-only)."""

    def collect(self) -> Iterable[Metric]:
        gauge = GaugeMetricFamily(
            "darkwake_process_cpu_seconds",
            "User+system CPU time of this process.",
        )
        gauge.add_metric([], time.process_time())
        yield gauge


REGISTRY.register(_ProcessCpu())


def render() -> bytes:
    """The text exposition format, for ``/metrics``."""
    return generate_latest(REGISTRY)


def serve_metrics(port: int, host: str = "0.0.0.0") -> None:
    """Expose the registry on ``port`` in a daemon thread (workers have no web server).

    Binds every interface by default: inside a container the scraper is another container.
    Compose publishes no worker metrics port to the host.
    """
    start_http_server(port, addr=host, registry=REGISTRY)
