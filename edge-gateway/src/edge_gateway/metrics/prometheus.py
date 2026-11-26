"""Prometheus metrics definitions and collection for Edge Gateway.

Complies with Section 7 of the Edge Gateway technical specification:
- gw_reads_total{source, result}
- gw_read_duration_seconds
- gw_overruns_total
- gw_reconnects_total{target}
- gw_outbox_depth
- gw_outbox_oldest_age_seconds
- gw_publish_total{result}
- gw_publish_lag_seconds
- gw_dropped_total
"""

from __future__ import annotations

from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)


class GatewayMetrics:
    """Encapsulates all Prometheus metrics required by Section 7 of the technical specification."""

    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = registry or CollectorRegistry()

        # 1. Driver Read Metrics
        self.reads_total = Counter(
            "gw_reads_total",
            "Total number of polling read operations",
            ["source", "result"],
            registry=self.registry,
        )
        self.read_duration_seconds = Histogram(
            "gw_read_duration_seconds",
            "Duration of driver read operations in seconds",
            buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
            registry=self.registry,
        )
        self.overruns_total = Counter(
            "gw_overruns_total",
            "Total number of skipped polling ticks due to slow reads",
            registry=self.registry,
        )
        self.reconnects_total = Counter(
            "gw_reconnects_total",
            "Total number of reconnection attempts",
            ["target"],
            registry=self.registry,
        )

        # 2. Outbox Metrics
        self.outbox_depth = Gauge(
            "gw_outbox_depth",
            "Current number of pending rows stored in the outbox",
            registry=self.registry,
        )
        self.outbox_oldest_age_seconds = Gauge(
            "gw_outbox_oldest_age_seconds",
            "Age of the oldest pending row in the outbox in seconds",
            registry=self.registry,
        )
        self.dropped_total = Counter(
            "gw_dropped_total",
            "Total count of samples dropped due to outbox capacity overflow",
            registry=self.registry,
        )

        # 3. Publish Metrics
        self.publish_total = Counter(
            "gw_publish_total",
            "Total number of MQTT publish operations",
            ["result"],
            registry=self.registry,
        )
        self.publish_lag_seconds = Histogram(
            "gw_publish_lag_seconds",
            "Time elapsed from sample generation timestamp to broker PUBACK in seconds",
            buckets=(0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 30.0, 60.0),
            registry=self.registry,
        )

    def record_read(self, source: str, duration: float, success: bool) -> None:
        result = "success" if success else "failure"
        self.reads_total.labels(source=source, result=result).inc()
        self.read_duration_seconds.observe(duration)

    def record_overrun(self, count: int = 1) -> None:
        self.overruns_total.inc(count)

    def record_reconnect(self, target: str) -> None:
        self.reconnects_total.labels(target=target).inc()

    def record_publish(self, success: bool, lag_seconds: float | None = None) -> None:
        result = "success" if success else "failure"
        self.publish_total.labels(result=result).inc()
        if lag_seconds is not None and lag_seconds >= 0:
            self.publish_lag_seconds.observe(lag_seconds)

    def update_outbox_gauges(self, depth: int, oldest_age: float, dropped_delta: int = 0) -> None:
        self.outbox_depth.set(depth)
        self.outbox_oldest_age_seconds.set(oldest_age)
        if dropped_delta > 0:
            self.dropped_total.inc(dropped_delta)

    def render(self) -> bytes:
        """Render Prometheus exposition format as bytes."""
        return generate_latest(self.registry)


# Global default metrics instance
metrics = GatewayMetrics()
