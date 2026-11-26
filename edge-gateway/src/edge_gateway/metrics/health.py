"""Health status evaluation, lightweight HTTP health/metrics server, and JSON logging.

Complies with Section 7 of the Edge Gateway technical specification:
- Health endpoint: source connection statuses, broker connection, outbox depth.
- Structured JSON logging.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

from edge_gateway.metrics.prometheus import GatewayMetrics
from edge_gateway.metrics.prometheus import metrics as default_metrics

# ---------------------------------------------------------------------------
# Structured JSON Logging
# ---------------------------------------------------------------------------


class JsonFormatter(logging.Formatter):
    """Formats log records as structured JSON lines."""

    def format(self, record: logging.LogRecord) -> str:
        log_entry: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, tz=UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        if record.exc_info:
            log_entry["exc"] = self.formatException(record.exc_info)
        return json.dumps(log_entry, separators=(",", ":"))


# ---------------------------------------------------------------------------
# Health Evaluation
# ---------------------------------------------------------------------------


def get_health_status(
    sources: Sequence[Any],
    publisher: Any,
    outbox: Any,
) -> dict[str, Any]:
    """Inspect sources, broker, and outbox to build health status report."""
    source_statuses: dict[str, dict[str, bool]] = {}
    sources_up = 0
    total_sources = len(sources)

    for src in sources:
        src_id = getattr(src, "source_id", "unknown")
        is_conn = bool(getattr(src, "connected", False))
        source_statuses[src_id] = {"connected": is_conn}
        if is_conn:
            sources_up += 1

    broker_connected = bool(getattr(publisher, "connected", False))

    outbox_depth = outbox.count() if hasattr(outbox, "count") else 0
    oldest_age = outbox.oldest_age_seconds() if hasattr(outbox, "oldest_age_seconds") else 0.0
    dropped = getattr(outbox, "dropped_total", 0)

    # Health status determination
    if sources_up == total_sources and broker_connected:
        status = "healthy"
    elif sources_up > 0 or broker_connected:
        status = "degraded"
    else:
        status = "unhealthy"

    return {
        "status": status,
        "sources": source_statuses,
        "broker": {"connected": broker_connected},
        "outbox": {
            "depth": outbox_depth,
            "oldest_age_seconds": round(oldest_age, 3),
            "dropped_total": dropped,
        },
    }


# ---------------------------------------------------------------------------
# Lightweight Async HTTP Health / Metrics Server
# ---------------------------------------------------------------------------


class HealthServer:
    """Async HTTP server responding to GET /health and GET /metrics without external frameworks."""

    def __init__(
        self,
        sources: Sequence[Any],
        publisher: Any,
        outbox: Any,
        host: str = "127.0.0.1",
        port: int = 8080,
        metrics_collector: GatewayMetrics | None = None,
    ) -> None:
        self.sources = sources
        self.publisher = publisher
        self.outbox = outbox
        self.host = host
        self.port = port
        self.metrics = metrics_collector or default_metrics

        self._server: asyncio.Server | None = None

    async def start(self) -> None:
        """Start listening for HTTP requests."""
        if self._server is None:
            self._server = await asyncio.start_server(
                self._handle_client,
                host=self.host,
                port=self.port,
            )

    async def stop(self) -> None:
        """Stop HTTP server."""
        if self._server is not None:
            self._server.close()
            with contextlib.suppress(Exception):
                await self._server.wait_closed()
            self._server = None

    async def _handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        try:
            line = await asyncio.wait_for(reader.readline(), timeout=2)
            if not line:
                return

            request_line = line.decode("utf-8", errors="replace").strip()
            parts = request_line.split()
            path = parts[1] if len(parts) >= 2 else "/"

            if path == "/health":
                health = get_health_status(self.sources, self.publisher, self.outbox)
                body = json.dumps(health, indent=2).encode("utf-8")
                is_unhealthy = health["status"] == "unhealthy"
                status_code = "503 Service Unavailable" if is_unhealthy else "200 OK"
                headers = (
                    f"HTTP/1.1 {status_code}\r\n"
                    "Content-Type: application/json\r\n"
                    f"Content-Length: {len(body)}\r\n"
                    "Connection: close\r\n\r\n"
                )
                writer.write(headers.encode("utf-8") + body)
            elif path == "/metrics":
                # Update outbox metrics before rendering
                depth = self.outbox.count() if hasattr(self.outbox, "count") else 0
                age = (
                    self.outbox.oldest_age_seconds()
                    if hasattr(self.outbox, "oldest_age_seconds")
                    else 0.0
                )
                self.metrics.update_outbox_gauges(depth=depth, oldest_age=age)
                body = self.metrics.render()
                headers = (
                    "HTTP/1.1 200 OK\r\n"
                    "Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n"
                    f"Content-Length: {len(body)}\r\n"
                    "Connection: close\r\n\r\n"
                )
                writer.write(headers.encode("utf-8") + body)
            else:
                body = b"Not Found"
                headers = (
                    "HTTP/1.1 404 Not Found\r\n"
                    f"Content-Length: {len(body)}\r\n"
                    "Connection: close\r\n\r\n"
                )
                writer.write(headers.encode("utf-8") + body)

            await writer.drain()
        except Exception:
            pass
        finally:
            with contextlib.suppress(Exception):
                writer.close()
                await writer.wait_closed()
