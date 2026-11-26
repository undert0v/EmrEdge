"""Chaos Test K1: Broker down scenario (zero message loss, zero sequence reordering).

Complies with Section 1, Section 5, and Section 8 of the Edge Gateway technical specification:
- K1: Broker down -> zero message loss, zero reordering, outbox recovers seamlessly.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from edge_gateway.buffer.outbox import Outbox, OutboxRelay


class ChaosMockPublisher:
    """Mock publisher that simulates broker outages and records published messages."""

    def __init__(self) -> None:
        self.connected = False
        self.published_messages: list[tuple[str, str]] = []

    async def publish(self, topic: str, payload: str, qos: int = 1) -> None:
        if not self.connected:
            raise ConnectionError("Broker connection down")
        self.published_messages.append((topic, payload))


@pytest.mark.chaos
@pytest.mark.asyncio
async def test_k1_broker_down_zero_loss_and_order_preserved(tmp_path: Path) -> None:
    """Verify zero message loss and strictly preserved order upon broker recovery."""
    db_path = tmp_path / "chaos_k1.db"
    outbox = Outbox(db_path=db_path)
    publisher = ChaosMockPublisher()
    relay = OutboxRelay(outbox, publisher, batch_size=20, poll_interval=0.02)

    relay_task = asyncio.create_task(relay.run())

    # 1. Broker is DOWN initially
    publisher.connected = False

    # 2. Gateway generates 50 telemetry samples while broker is unreachable
    total_messages = 50
    for i in range(1, total_messages + 1):
        payload = f'{{"v":{i},"seq":{i}}}'
        outbox.insert_sync(topic="plant/line1/filler/counter", payload=payload, priority=0)

    # Allow relay loop to attempt deliveries while disconnected
    await asyncio.sleep(0.10)

    # Verification: Zero messages lost while broker was down
    assert outbox.count() == total_messages
    assert len(publisher.published_messages) == 0

    # 3. Broker RECOVERS (reconnection succeeds)
    publisher.connected = True

    # 4. Wait for relay to drain all accumulated messages
    for _ in range(50):
        if outbox.count() == 0 and len(publisher.published_messages) == total_messages:
            break
        await asyncio.sleep(0.05)

    await relay.stop()
    await relay_task

    # Final assertions:
    # A) All messages delivered (0 loss)
    assert len(publisher.published_messages) == total_messages
    assert outbox.count() == 0

    # B) Strict sequence order preserved without inversion or gaps
    received_values = [
        int(payload.split('"v":')[1].split(",")[0]) for _, payload in publisher.published_messages
    ]
    expected_values = list(range(1, total_messages + 1))
    assert received_values == expected_values, "Sequence order was violated or corrupted"
    outbox.close()
