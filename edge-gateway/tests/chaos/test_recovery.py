"""K2–K4 recovery and retention tests using real TCP, process and SQLite faults."""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest
from pymodbus.server import ModbusTcpServer
from pymodbus.simulator import DataType, SimData, SimDevice

from edge_gateway.buffer.outbox import Outbox
from edge_gateway.drivers.base import Quality, RawSample, TagSpec
from edge_gateway.drivers.modbus import ModbusTcpDriver
from edge_gateway.drivers.scheduler import SourceSupervisor
from edge_gateway.metrics.prometheus import GatewayMetrics

pytestmark = pytest.mark.chaos


@pytest.mark.asyncio
async def test_k2_modbus_disconnect_and_restart(unused_tcp_port: int) -> None:
    address = ("127.0.0.1", unused_tcp_port)

    def make_server() -> ModbusTcpServer:
        device = SimDevice(1, SimData(10, values=245, datatype=DataType.INT16))
        return ModbusTcpServer(device, address=address)

    server = make_server()
    await server.serve_forever(background=True)
    samples: asyncio.Queue[RawSample] = asyncio.Queue()

    async def collect(batch: list[RawSample]) -> None:
        for sample in batch:
            samples.put_nowait(sample)

    async def expect(quality: Quality) -> RawSample:
        async with asyncio.timeout(5):
            while True:
                sample = await samples.get()
                if sample.quality == quality:
                    return sample

    driver = ModbusTcpDriver("plc", *address)
    tag = TagSpec("filler.temperature", "plc", {"type": "holding", "offset": 10}, "int16", 25)
    supervisor = SourceSupervisor(driver, [tag], sink=collect, base_backoff=0.02, max_backoff=0.1)
    task = asyncio.create_task(supervisor.run_loop())
    try:
        assert (await expect(Quality.GOOD)).value == 245
        await server.shutdown()
        assert (await expect(Quality.BAD)).value is None
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(samples.get(), timeout=0.15)
        restarted = time.monotonic()
        server = make_server()
        await server.serve_forever(background=True)
        assert (await expect(Quality.GOOD)).value == 245
        print(f"K2 recovery_seconds={time.monotonic() - restarted:.3f}")
    finally:
        await supervisor.stop()
        await task
        await server.shutdown()


def test_k3_committed_batches_survive_forced_process_exit(tmp_path: Path) -> None:
    db = tmp_path / "crash.db"
    script = """
import asyncio, os, signal, sys, time
from edge_gateway.buffer.outbox import Outbox

async def write():
    outbox = Outbox(sys.argv[1], batch_commit_ms=100)
    await outbox.start()
    for i in range(10):
        await outbox.enqueue("plant/test", str(i))
    await outbox.flush_pending()
    began = time.monotonic()
    await outbox.enqueue("plant/test", "pending")
    print(f"{(time.monotonic() - began) * 1000:.3f}", flush=True)
    os.kill(os.getpid(), signal.SIGTERM if os.name == "nt" else signal.SIGKILL)

asyncio.run(write())
"""
    env = dict(os.environ, PYTHONPATH=str(Path(__file__).resolve().parents[2] / "src"))
    result = subprocess.run(
        [sys.executable, "-c", script, str(db)], env=env, capture_output=True, text=True, timeout=10
    )
    assert result.returncode != 0, result.stderr
    loss_age_ms = float(result.stdout)
    assert loss_age_ms <= 100

    recovered = Outbox(db)
    try:
        assert [(item.seq, item.payload) for item in recovered.fetch_batch()] == [
            (i + 1, str(i)) for i in range(10)
        ]
        assert recovered.insert_sync("plant/test", "after-restart") == 11
    finally:
        recovered.close()
    print(f"K3 committed_lost=0 buffered_lost=1 buffered_age_at_exit_ms={loss_age_ms:.3f}")


def test_k4_live_sqlite_byte_budget_preserves_events(tmp_path: Path) -> None:
    metrics = GatewayMetrics()
    outbox = Outbox(tmp_path / "capacity.db", max_bytes=1_048_576, metrics=metrics)
    try:
        event = outbox.insert_sync("alarm", "fault", priority=1)
        oldest = outbox.insert_sync("telemetry", "a" * 500_000)
        middle = outbox.insert_sync("telemetry", "b" * 500_000)
        newest = outbox.insert_sync("telemetry", "c" * 500_000)
        assert [row.seq for row in outbox.fetch_batch()] == [event, middle, newest]
        assert not outbox.contains(oldest)
        assert outbox.dropped_total == 1
        assert b"gw_dropped_total 1.0" in metrics.render()
        print("K4 telemetry_dropped=1 events_lost=0")
    finally:
        outbox.close()


@pytest.mark.asyncio
async def test_k4_outbox_expiration_and_failed_transaction(tmp_path: Path, monkeypatch) -> None:
    outbox = Outbox(tmp_path / "expiration.db", max_age_seconds=10)
    prune = outbox._enforce_capacity
    try:
        await outbox.enqueue("telemetry", "expired", created_ts=time.time() - 20)
        await outbox.enqueue("telemetry", "current")

        def fail(_):
            raise RuntimeError("transaction fault")

        monkeypatch.setattr(outbox, "_enforce_capacity", fail)
        with pytest.raises(RuntimeError, match="transaction fault"):
            await outbox.flush_pending()
        assert outbox.count() == 0

        monkeypatch.setattr(outbox, "_enforce_capacity", prune)
        assert await outbox.flush_pending() == 2
        assert [row.payload for row in outbox.fetch_batch()] == ["current"]
        assert outbox.dropped_total == 1
    finally:
        outbox.close()
