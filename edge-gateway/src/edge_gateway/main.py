"""Runtime entry point for the Modbus/OPC UA to MQTT gateway."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import signal
import sys
from collections import defaultdict

from yaml import YAMLError  # type: ignore[import-untyped]

from edge_gateway.buffer.outbox import Outbox, OutboxRelay
from edge_gateway.config import GatewayConfig, Settings, SourceConfig, load_gateway_config
from edge_gateway.drivers.base import Driver, Quality, RawSample, TagSpec
from edge_gateway.drivers.modbus import ModbusTcpDriver
from edge_gateway.drivers.opcua import OpcUaDriver
from edge_gateway.drivers.scheduler import SourceSupervisor
from edge_gateway.metrics.health import HealthServer, JsonFormatter
from edge_gateway.metrics.prometheus import GatewayMetrics
from edge_gateway.pipeline.normalizer import Normalizer, format_payload
from edge_gateway.publish.publisher import MqttPublisher

log = logging.getLogger(__name__)


def _make_driver(source: SourceConfig, settings: Settings) -> Driver:
    if source.type == "opcua":
        return OpcUaDriver(source.id, source.endpoint or settings.opcua_endpoint)
    return ModbusTcpDriver(
        source.id,
        host=source.host or settings.modbus_host,
        port=source.port or settings.modbus_port,
        unit_id=settings.modbus_unit_id if source.unit_id is None else source.unit_id,
        max_gap=source.max_gap,
        word_order=source.word_order,
    )


async def run_gateway(settings: Settings, config: GatewayConfig, stop: asyncio.Event) -> None:
    """Run the configured sources, durable relay, and HTTP endpoints until stopped."""
    metrics = GatewayMetrics()
    normalizer = Normalizer(gw=settings.mqtt_client_id, topic_prefix=settings.mqtt_topic_prefix)
    source_configs = {source.id: source for source in config.sources or []}
    tags: dict[str, list[TagSpec]] = defaultdict(list)
    event_tags = {tag.name for tag in config.tags if tag.event}
    last_quality: dict[str, Quality] = {}

    for tag in config.tags:
        # Existing tags-only configurations use the default Modbus endpoint.
        if tag.source not in source_configs:
            source_configs[tag.source] = SourceConfig(id=tag.source, type="modbus_tcp")
        specs = tags[tag.source]
        address = {"node_id": tag.address} if isinstance(tag.address, str) else tag.address
        specs.append(
            TagSpec(
                tag.name,
                tag.source,
                address,
                tag.dtype,
                tag.poll_ms or settings.modbus_default_poll_ms,
            )
        )
        normalizer.register_rule(
            tag.name, scale=tag.scale, unit=tag.unit, deadband=tag.deadband, emit=tag.emit
        )

    drivers = {source: _make_driver(source_configs[source], settings) for source in tags}
    publisher = MqttPublisher(
        host=settings.mqtt_host,
        port=settings.mqtt_port,
        gw=settings.mqtt_client_id,
        topic_prefix=settings.mqtt_topic_prefix,
        username=settings.mqtt_username,
        password=settings.mqtt_password,
        client_id=settings.mqtt_client_id,
    )
    outbox = Outbox(
        settings.outbox_db_path,
        synchronous=settings.outbox_synchronous,
        max_rows=settings.outbox_max_rows,
        max_bytes=settings.outbox_max_bytes,
        max_age_seconds=settings.outbox_max_age_seconds,
        batch_commit_ms=settings.outbox_commit_ms,
        metrics=metrics,
    )
    relay = OutboxRelay(
        outbox,
        publisher,
        batch_size=settings.outbox_batch_size,
        include_sequence=True,
        metrics=metrics,
    )

    async def store(samples: list[RawSample]) -> None:
        for raw in samples:
            previous = last_quality.get(raw.tag, Quality.GOOD)
            last_quality[raw.tag] = raw.quality
            sample = normalizer.normalize(raw)
            if sample is not None:
                priority = int(raw.tag in event_tags or previous != raw.quality)
                await outbox.enqueue(
                    sample.topic, format_payload(sample), priority, created_ts=sample.ts.timestamp()
                )

    supervisors = [
        SourceSupervisor(driver, tags[source], sink=store, metrics=metrics)
        for source, driver in drivers.items()
    ]
    servers = [
        HealthServer(list(drivers.values()), publisher, outbox, settings.http_host, port, metrics)
        for port in sorted({settings.health_port, settings.metrics_port} - {0})
    ]
    stop_task = asyncio.create_task(stop.wait())
    source_tasks: list[asyncio.Task[None]] = []
    broker_task: asyncio.Task[None] | None = None
    relay_task: asyncio.Task[None] | None = None
    try:
        for server in servers:
            await server.start()
        flusher = await outbox.start()
        broker_task = asyncio.create_task(publisher.maintain_connection(metrics))
        relay_task = asyncio.create_task(relay.run())
        source_tasks = [asyncio.create_task(supervisor.run_loop()) for supervisor in supervisors]
        done, _ = await asyncio.wait(
            [stop_task, flusher, broker_task, relay_task, *source_tasks],
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in done - {stop_task}:
            task.result()
            raise RuntimeError("A gateway worker exited unexpectedly")
    finally:
        try:
            stop_task.cancel()
            for task in source_tasks:
                task.cancel()
            await asyncio.gather(stop_task, *source_tasks, return_exceptions=True)
            await asyncio.gather(*(supervisor.stop() for supervisor in supervisors))
            await relay.stop()
            if relay_task is not None:
                _, pending = await asyncio.wait([relay_task], timeout=5)
                for task in pending:
                    task.cancel()
                await asyncio.gather(relay_task, return_exceptions=True)
            await outbox.stop()
        finally:
            if broker_task is not None:
                broker_task.cancel()
                await asyncio.gather(broker_task, return_exceptions=True)
            await asyncio.gather(*(server.stop() for server in servers))
            outbox.close()


async def _serve(settings: Settings, config: GatewayConfig) -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    with contextlib.suppress(NotImplementedError):
        loop.add_signal_handler(signal.SIGTERM, stop.set)
    await run_gateway(settings, config, stop)


def main() -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler])
    try:
        settings = Settings()
        logging.getLogger().setLevel(settings.log_level)
        config = load_gateway_config(settings.tags_file)
        # aiomqtt registers socket readers and therefore needs a selector on Windows.
        with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
            runner.run(_serve(settings, config))
    except (OSError, ValueError, YAMLError) as exc:
        log.error("%s", exc)
        raise SystemExit(1) from exc
    except KeyboardInterrupt:
        log.info("Gateway stopped")


if __name__ == "__main__":
    main()
