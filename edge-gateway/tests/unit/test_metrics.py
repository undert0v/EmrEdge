"""Unit tests for Prometheus metrics, health status check, and JSON logging.

Complies with Section 7 of the Edge Gateway technical specification.
"""

from __future__ import annotations

import json
import logging
from unittest.mock import MagicMock

from prometheus_client import CollectorRegistry

from edge_gateway.metrics.health import JsonFormatter, get_health_status
from edge_gateway.metrics.prometheus import GatewayMetrics

# ===========================================================================
# Prometheus Metrics Tests (Section 7 Names)
# ===========================================================================


def test_prometheus_metric_names_match_spec() -> None:
    """Verify all 9 metric names defined in Section 7 exist with expected types."""
    registry = CollectorRegistry()
    m = GatewayMetrics(registry=registry)

    # Record values on all metrics
    m.record_read(source="line1_plc", duration=0.012, success=True)
    m.record_read(source="line1_plc", duration=0.050, success=False)
    m.record_overrun(count=2)
    m.record_reconnect(target="line1_plc")
    m.record_reconnect(target="broker")
    m.update_outbox_gauges(depth=42, oldest_age=12.5, dropped_delta=3)
    m.record_publish(success=True, lag_seconds=0.085)
    m.record_publish(success=False)

    rendered = m.render().decode("utf-8")

    # Check each metric name exists in the rendered Prometheus output
    assert "gw_reads_total" in rendered
    assert "gw_read_duration_seconds" in rendered
    assert "gw_overruns_total" in rendered
    assert "gw_reconnects_total" in rendered
    assert "gw_outbox_depth" in rendered
    assert "gw_outbox_oldest_age_seconds" in rendered
    assert "gw_publish_total" in rendered
    assert "gw_publish_lag_seconds" in rendered
    assert "gw_dropped_total" in rendered


def test_metrics_values_accumulate() -> None:
    registry = CollectorRegistry()
    m = GatewayMetrics(registry=registry)

    m.record_overrun(5)
    m.update_outbox_gauges(depth=100, oldest_age=5.0)

    rendered = m.render().decode("utf-8")
    assert "gw_overruns_total 5.0" in rendered
    assert "gw_outbox_depth 100.0" in rendered


# ===========================================================================
# Health Evaluation Tests
# ===========================================================================


def test_get_health_status_healthy() -> None:
    """Healthy: all sources connected and broker connected."""
    mock_src = MagicMock(source_id="line1_plc", connected=True)
    mock_pub = MagicMock(connected=True)
    mock_outbox = MagicMock()
    mock_outbox.count.return_value = 0
    mock_outbox.oldest_age_seconds.return_value = 0.0
    mock_outbox.dropped_total = 0

    report = get_health_status([mock_src], mock_pub, mock_outbox)

    assert report["status"] == "healthy"
    assert report["sources"]["line1_plc"]["connected"] is True
    assert report["broker"]["connected"] is True
    assert report["outbox"]["depth"] == 0
    assert report["outbox"]["dropped_total"] == 0


def test_get_health_status_degraded_when_broker_down() -> None:
    """Degraded: source connected but broker down (outbox is buffering)."""
    mock_src = MagicMock(source_id="line1_plc", connected=True)
    mock_pub = MagicMock(connected=False)
    mock_outbox = MagicMock()
    mock_outbox.count.return_value = 15
    mock_outbox.oldest_age_seconds.return_value = 3.2
    mock_outbox.dropped_total = 0

    report = get_health_status([mock_src], mock_pub, mock_outbox)

    assert report["status"] == "degraded"
    assert report["broker"]["connected"] is False
    assert report["outbox"]["depth"] == 15


def test_get_health_status_unhealthy_when_all_down() -> None:
    """Unhealthy: both source and broker are disconnected."""
    mock_src = MagicMock(source_id="line1_plc", connected=False)
    mock_pub = MagicMock(connected=False)
    mock_outbox = MagicMock()
    mock_outbox.count.return_value = 100
    mock_outbox.oldest_age_seconds.return_value = 60.0
    mock_outbox.dropped_total = 5

    report = get_health_status([mock_src], mock_pub, mock_outbox)

    assert report["status"] == "unhealthy"


# ===========================================================================
# Structured JSON Logging Tests
# ===========================================================================


def test_json_formatter_produces_valid_json() -> None:
    formatter = JsonFormatter()
    record = logging.LogRecord(
        name="edge_gateway.drivers",
        level=logging.INFO,
        pathname="test.py",
        lineno=10,
        msg="Driver %s connected in %.2fs",
        args=("line1_plc", 0.05),
        exc_info=None,
    )

    formatted = formatter.format(record)
    parsed = json.loads(formatted)

    assert parsed["level"] == "INFO"
    assert parsed["logger"] == "edge_gateway.drivers"
    assert "line1_plc connected in 0.05s" in parsed["msg"]
    assert "ts" in parsed
