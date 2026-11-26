"""Real-broker acceptance coverage, with an isolated Mosquitto process per test."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import pytest
from aiomqtt import Client
from pymodbus.server import ModbusTcpServer
from pymodbus.simulator import DataType, SimData, SimDevice

from edge_gateway.buffer.outbox import Outbox, OutboxRelay
from edge_gateway.config import GatewayConfig, Settings
from edge_gateway.main import run_gateway
from edge_gateway.metrics.prometheus import GatewayMetrics
from edge_gateway.publish.publisher import MqttPublisher

pytestmark = pytest.mark.integration


async def wait_until(predicate) -> None:
    async with asyncio.timeout(15):
        while not predicate():  # noqa: ASYNC110 - external processes cannot signal an asyncio event
            await asyncio.sleep(0.02)


class LocalBroker:
    def __init__(self, directory: Path, port: int) -> None:
        self.executable = os.getenv("MOSQUITTO_EXE") or shutil.which("mosquitto")
        if not self.executable:
            pytest.skip("Mosquitto executable required")
        self.port = port
        self.process: subprocess.Popen | None = None
        self.config = directory / "broker.conf"
        self.log = directory / "broker.log"
        self.persistence = directory / "mosquitto.db"
        self.config.write_text(
            f"listener {port} 127.0.0.1\nallow_anonymous true\n"
            f"persistence true\npersistence_location {directory.as_posix()}/\n"
            "autosave_interval 1\n",
            encoding="utf-8",
        )

    async def start(self) -> None:
        with self.log.open("ab") as output:
            self.process = await asyncio.to_thread(
                subprocess.Popen,
                [self.executable, "-c", str(self.config)],
                stdout=output,
                stderr=subprocess.STDOUT,
            )
        async with asyncio.timeout(10):
            while True:
                if self.process.poll() is not None:
                    pytest.fail(self.log.read_text(encoding="utf-8"))
                try:
                    _, writer = await asyncio.open_connection("127.0.0.1", self.port)
                except OSError:
                    await asyncio.sleep(0.02)
                    continue
                writer.close()
                await writer.wait_closed()
                return

    def stop(self) -> None:
        if self.process is not None:
            if self.process.poll() is None:
                self.process.kill()
                self.process.wait(timeout=5)
            self.process = None


@pytest.mark.chaos
def test_k1_mosquitto_down_60_seconds(tmp_path: Path, unused_tcp_port: int) -> None:
    broker = LocalBroker(tmp_path, unused_tcp_port)

    async def scenario() -> None:
        topic = "plant/line1/filler/counter"
        await broker.start()
        async with Client(
            "127.0.0.1", port=broker.port, identifier="k1-observer", clean_session=False
        ) as reader:
            await reader.subscribe(topic, qos=1)
        await wait_until(
            lambda: (
                broker.persistence.exists() and b"k1-observer" in broker.persistence.read_bytes()
            )
        )

        metrics = GatewayMetrics()
        outbox = Outbox(tmp_path / "outbox.db", metrics=metrics)
        publisher = MqttPublisher(port=broker.port)
        relay = OutboxRelay(outbox, publisher, include_sequence=True, metrics=metrics)
        await outbox.start()
        broker_task = asyncio.create_task(publisher.maintain_connection(metrics))
        relay_task = asyncio.create_task(relay.run())
        try:
            await wait_until(lambda: publisher.connected)
            broker.stop()
            down = time.monotonic()
            await wait_until(lambda: not publisher.connected)
            for value in range(60):
                await outbox.enqueue(topic, json.dumps({"v": value}))
                await asyncio.sleep(max(0, down + value + 1 - time.monotonic()))
            await wait_until(lambda: outbox.count() == 60)
            assert time.monotonic() - down >= 60
            assert not publisher.connected

            await broker.start()
            restarted = time.monotonic()
            received = []
            async with Client(
                "127.0.0.1", port=broker.port, identifier="k1-observer", clean_session=False
            ) as reader:
                async with asyncio.timeout(40):
                    async for message in reader.messages:
                        received.append(json.loads(message.payload))
                        if len(received) == 60:
                            break
            await wait_until(lambda: outbox.count() == 0)
            assert received == [{"v": n, "seq": n + 1} for n in range(60)]
            print(
                "K1 outage_seconds>=60 messages=60 lost=0 reordered=0 "
                f"drain_seconds={time.monotonic() - restarted:.3f}"
            )
        finally:
            await relay.stop()
            relay_task.cancel()
            broker_task.cancel()
            await asyncio.gather(relay_task, broker_task, return_exceptions=True)
            await outbox.stop()
            outbox.close()

    try:
        with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
            runner.run(scenario())
    finally:
        broker.stop()


def test_gateway_reads_modbus_and_opcua_and_publishes_to_mosquitto(
    tmp_path: Path, unused_tcp_port_factory
) -> None:
    broker = LocalBroker(tmp_path, unused_tcp_port_factory())
    modbus_port = unused_tcp_port_factory()
    opcua_port = unused_tcp_port_factory()
    http_port = unused_tcp_port_factory()
    topic = "plant/line1/filler/temperature"
    opcua_topic = "plant/line1/boiler/cycle_count"

    async def request(path: str) -> str:
        reader, writer = await asyncio.open_connection("127.0.0.1", http_port)
        try:
            writer.write(f"GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n".encode())
            await writer.drain()
            return (await reader.read()).decode()
        finally:
            writer.close()
            await writer.wait_closed()

    async def scenario() -> None:
        device = SimDevice(1, SimData(10, values=245, datatype=DataType.INT16))
        server = ModbusTcpServer(device, address=("127.0.0.1", modbus_port))
        await server.serve_forever(background=True)
        await broker.start()
        stop = asyncio.Event()
        settings = Settings(
            _env_file=None,
            modbus_port=modbus_port,
            opcua_endpoint=f"opc.tcp://127.0.0.1:{opcua_port}/emredge/server/",
            mqtt_port=broker.port,
            outbox_db_path=tmp_path / "gateway.db",
            health_port=http_port,
            metrics_port=http_port,
        )
        config = GatewayConfig.model_validate(
            {
                "sources": [{"id": "plc", "type": "modbus_tcp"}, {"id": "ua", "type": "opcua"}],
                "tags": [
                    {
                        "name": "filler.temperature",
                        "source": "plc",
                        "address": {"type": "holding", "offset": 10},
                        "dtype": "int16",
                        "scale": 0.1,
                    },
                    {
                        "name": "boiler.cycle_count",
                        "source": "ua",
                        "address": "ns=2;s=Plant.Boiler.CycleCount",
                        "dtype": "uint32",
                    },
                ],
            }
        )
        task = None
        try:
            async with Client("127.0.0.1", port=broker.port) as reader:
                await reader.subscribe(topic, qos=1)
                await reader.subscribe(opcua_topic, qos=1)
                task = asyncio.create_task(run_gateway(settings, config, stop))
                samples = {}
                async with asyncio.timeout(20):
                    async for message in reader.messages:
                        payload = json.loads(message.payload)
                        if payload["q"] == "GOOD":
                            samples[str(message.topic)] = payload
                        if len(samples) == 2:
                            break
                assert samples[topic]["v"] == 24.5
                assert isinstance(samples[opcua_topic]["v"], int)
                assert all(payload["seq"] > 0 for payload in samples.values())
                health = await request("/health")
                assert json.loads(health.split("\r\n\r\n")[1])["status"] == "healthy"
                metrics = await request("/metrics")
                assert 'gw_reads_total{result="success",source="plc"}' in metrics
                assert 'gw_publish_total{result="success"}' in metrics
                assert (await request("/missing")).startswith("HTTP/1.1 404")
        finally:
            stop.set()
            if task is not None:
                with contextlib.suppress(asyncio.CancelledError):
                    await asyncio.wait_for(task, timeout=10)
            await server.shutdown()

    simulator = Path(__file__).resolve().parents[2] / "simulators" / "opcua_sim.py"
    with (tmp_path / "opcua.log").open("wb") as output:
        process = subprocess.Popen(
            [sys.executable, str(simulator), "--host", "127.0.0.1", "--port", str(opcua_port)],
            stdout=output,
            stderr=subprocess.STDOUT,
        )
        try:
            with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
                runner.run(scenario())
        finally:
            broker.stop()
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=10)


@pytest.mark.chaos
def test_k3_gateway_process_replays_committed_rows(tmp_path: Path, unused_tcp_port_factory) -> None:
    broker = LocalBroker(tmp_path, unused_tcp_port_factory())
    modbus_port = unused_tcp_port_factory()
    db = tmp_path / "gateway.db"
    tags = tmp_path / "tags.yml"
    tags.write_text(
        """
tags:
  - name: filler.temperature
    source: plc
    address: {type: holding, offset: 10}
    dtype: int16
    poll_ms: 100
    emit: every_1s
""",
        encoding="utf-8",
    )
    env = dict(
        os.environ,
        PYTHONPATH=str(Path(__file__).resolve().parents[2] / "src"),
        MQTT_HOST="127.0.0.1",
        MQTT_PORT=str(broker.port),
        MQTT_USERNAME="",
        MQTT_PASSWORD="",
        HEALTH_PORT="0",
        METRICS_PORT="0",
        MODBUS_HOST="127.0.0.1",
        MODBUS_PORT=str(modbus_port),
        TAGS_FILE=str(tags),
        OUTBOX_DB_PATH=str(db),
    )

    def committed() -> list[int]:
        if not db.exists():
            return []
        with contextlib.closing(sqlite3.connect(db)) as connection:
            if (
                connection.execute("SELECT 1 FROM sqlite_master WHERE name='outbox'").fetchone()
                is None
            ):
                return []
            return [row[0] for row in connection.execute("SELECT seq FROM outbox ORDER BY seq")]

    async def scenario() -> None:
        device = SimDevice(1, SimData(10, values=245, datatype=DataType.INT16))
        server = ModbusTcpServer(device, address=("127.0.0.1", modbus_port))
        await server.serve_forever(background=True)
        process = None
        try:
            with (tmp_path / "gateway.log").open("wb") as log_file:
                args = [sys.executable, "-m", "edge_gateway"]
                process = await asyncio.to_thread(
                    subprocess.Popen, args, env=env, stdout=log_file, stderr=subprocess.STDOUT
                )
                await wait_until(lambda: len(committed()) >= 3 or process.poll() is not None)
                assert process.poll() is None
                before = committed()
                process.kill()
                await asyncio.to_thread(process.wait, timeout=5)
                after = committed()
                assert after[: len(before)] == before

                await broker.start()
                async with Client("127.0.0.1", port=broker.port) as reader:
                    await reader.subscribe("plant/line1/filler/temperature", qos=1)
                    restarted = time.monotonic()
                    process = await asyncio.to_thread(
                        subprocess.Popen, args, env=env, stdout=log_file, stderr=subprocess.STDOUT
                    )
                    async with asyncio.timeout(10):
                        actual = [
                            json.loads((await anext(reader.messages)).payload)["seq"] for _ in after
                        ]
                    assert actual == after
                    await wait_until(lambda: not set(after).intersection(committed()))
                    print(
                        f"K3 gateway_replayed={len(after)} lost=0 "
                        f"recovery_seconds={time.monotonic() - restarted:.3f}"
                    )
        finally:
            if process is not None and process.poll() is None:
                process.terminate()
                try:
                    await asyncio.to_thread(process.wait, timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    await asyncio.to_thread(process.wait, timeout=5)
            await server.shutdown()

    try:
        with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
            runner.run(scenario())
    finally:
        broker.stop()
