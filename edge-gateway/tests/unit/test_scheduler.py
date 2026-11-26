"""Unit tests for the polling scheduler (SourceSupervisor) - Scenarios U3 to U6.

Follows Section 3.2 and Section 8 of the Edge Gateway technical specification:
- U3: Backoff limits (full jitter between 0 and min(cap, base * 2^n))
- U4: Groups polled at their own interval (fast group polled significantly more than slow)
- U5: Slow read overruns (missed ticks skipped, overruns counter increments)
- U6: Connection lost and recovery (single edge-triggered BAD sample, driver closed, reconnects)
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from datetime import UTC, datetime

import pytest

from edge_gateway.drivers.base import (
    ConnectionLost,
    Driver,
    Quality,
    RawSample,
    TagSpec,
)
from edge_gateway.drivers.scheduler import (
    SourceSupervisor,
    backoff_delays,
    group_by_interval,
)


def make_tag(name: str, poll_ms: int = 500) -> TagSpec:
    return TagSpec(
        name=name,
        source="sim_source",
        address={"type": "holding", "offset": 0},
        dtype="int16",
        poll_ms=poll_ms,
    )


class MockDriver(Driver):
    """Controllable driver used to test polling, backoff, and failure recovery."""

    def __init__(self, source_id: str = "sim_source") -> None:
        super().__init__(source_id)
        self._connected = False
        self.connect_count = 0
        self.close_count = 0
        self.read_calls: list[list[TagSpec]] = []
        self.read_delay: float = 0.0
        self.raise_on_read: Exception | None = None

    @property
    def connected(self) -> bool:
        return self._connected

    async def connect(self) -> None:
        self.connect_count += 1
        self._connected = True

    async def close(self) -> None:
        self.close_count += 1
        self._connected = False

    async def read(self, tags: Sequence[TagSpec]) -> list[RawSample]:
        if self.raise_on_read is not None:
            raise self.raise_on_read

        if self.read_delay > 0:
            await asyncio.sleep(self.read_delay)

        self.read_calls.append(list(tags))
        now = datetime.now(UTC)
        return [RawSample(tag=t.name, value=100, quality=Quality.GOOD, ts=now) for t in tags]


# ---------------------------------------------------------------------------
# Helper test: group_by_interval
# ---------------------------------------------------------------------------


def test_group_by_interval() -> None:
    t1 = make_tag("tag1", poll_ms=100)
    t2 = make_tag("tag2", poll_ms=200)
    t3 = make_tag("tag3", poll_ms=100)

    groups = group_by_interval([t1, t2, t3])
    assert set(groups.keys()) == {100, 200}
    assert groups[100] == [t1, t3]
    assert groups[200] == [t2]


# ---------------------------------------------------------------------------
# Scenario U3: Backoff limits
# ---------------------------------------------------------------------------


def test_u3_backoff_delays_within_bounds() -> None:
    """Each delay must lie within [0, min(cap, base * 2^n)]."""
    base = 0.5
    cap = 30.0
    generator = backoff_delays(base=base, cap=cap)

    for n in range(12):
        val = next(generator)
        upper_bound = min(cap, base * (2**n))
        assert 0.0 <= val <= upper_bound

    # After several iterations, upper bound is capped at 30.0
    for _ in range(10):
        val = next(generator)
        assert 0.0 <= val <= cap


# ---------------------------------------------------------------------------
# Scenario U4: Groups polled at their own interval
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_u4_groups_polled_at_own_interval() -> None:
    """Fast group (50ms) is polled significantly more often than slow group (200ms)."""
    t_fast = make_tag("tag_fast", poll_ms=50)
    t_slow = make_tag("tag_slow", poll_ms=200)
    driver = MockDriver()

    samples_received: list[RawSample] = []

    async def sink(samples: list[RawSample]) -> None:
        samples_received.extend(samples)

    supervisor = SourceSupervisor(driver, [t_fast, t_slow], sink=sink)
    task = asyncio.create_task(supervisor.run_loop())

    # Run for ~450ms: fast should be polled ~8-9 times, slow ~2 times
    await asyncio.sleep(0.45)
    await supervisor.stop()
    await task

    fast_count = sum(1 for s in samples_received if s.tag == "tag_fast")
    slow_count = sum(1 for s in samples_received if s.tag == "tag_slow")

    assert slow_count >= 1
    # Fast group must be polled noticeably more often than slow group
    assert fast_count >= 2 * slow_count


# ---------------------------------------------------------------------------
# Scenario U5: Slow read overruns (missed ticks skipped)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_u5_slow_read_overrun_skips_missed_ticks() -> None:
    """When reading takes longer than poll_ms, missed ticks are skipped and overruns increment."""
    # Poll interval 50ms, but read delay is 120ms (causing overruns)
    t = make_tag("tag_slow_read", poll_ms=50)
    driver = MockDriver()
    driver.read_delay = 0.12

    supervisor = SourceSupervisor(driver, [t])
    task = asyncio.create_task(supervisor.run_loop())

    await asyncio.sleep(0.40)
    await supervisor.stop()
    await task

    # Overruns counter must be greater than zero because reads exceeded poll_ms
    assert supervisor.overruns > 0
    # No storm of catch-up reads: read call count should be around 0.40 / 0.12 ~= 3
    assert len(driver.read_calls) <= 5


# ---------------------------------------------------------------------------
# Scenario U6: Connection lost and recovery
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_u6_connection_lost_edge_triggered_bad_and_recovers() -> None:
    """ConnectionLost emits single BAD sample, closes driver, and recovers when back up."""
    t1 = make_tag("tag1", poll_ms=60)
    t2 = make_tag("tag2", poll_ms=60)
    driver = MockDriver()

    collected: list[RawSample] = []

    async def sink(samples: list[RawSample]) -> None:
        collected.extend(samples)

    supervisor = SourceSupervisor(
        driver,
        [t1, t2],
        sink=sink,
        base_backoff=0.05,
        max_backoff=0.1,
    )
    task = asyncio.create_task(supervisor.run_loop())

    # Wait for first good poll
    await asyncio.sleep(0.08)
    assert any(s.quality == Quality.GOOD for s in collected)

    # Inject failure
    driver.raise_on_read = ConnectionLost("PLC link down")
    await asyncio.sleep(0.15)

    # Check that BAD samples were generated exactly once per tag on failure
    bad_samples = [s for s in collected if s.quality == Quality.BAD]
    assert len(bad_samples) == 2
    assert {s.tag for s in bad_samples} == {"tag1", "tag2"}
    assert all("PLC link down" in (s.error or "") for s in bad_samples)
    # Driver should have been closed
    assert driver.close_count >= 1

    # Recover the connection
    driver.raise_on_read = None
    await asyncio.sleep(0.20)
    await supervisor.stop()
    await task

    # Reconnection should occur and new GOOD samples should arrive
    good_after_bad = [
        s for s in collected if s.quality == Quality.GOOD and s.ts > bad_samples[0].ts
    ]
    assert len(good_after_bad) >= 2
    assert driver.connect_count >= 2
