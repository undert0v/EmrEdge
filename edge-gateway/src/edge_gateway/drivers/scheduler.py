"""SourceSupervisor: Priority-based polling loop for industrial data sources.

Complies with Section 3.2 of the Edge Gateway technical specification:
1. Tags are grouped by poll_ms (same interval tags are batched in a single read).
2. Each group tracks its monotonic deadline (due). The loop selects the earliest due group,
   sleeps until ready (interruptible by stop event), and calls driver.read() with a timeout.
3. No timing drift: due += interval. If a read takes too long and due is in the past,
   missed ticks are skipped (no storm of catch-up reads) and overruns counter increments.
4. Samples from successful reads are delivered to the sink. The backoff resets after the
   first successful read.
5. On ConnectionLost, TimeoutError, or OSError: a single edge-triggered BAD sample is
   generated for every tag in the source (not repeated during the outage), the driver is
   closed, and reconnection is attempted using exponential backoff with full jitter:
   random(0, min(30s, 0.5s * 2^n)).
"""

from __future__ import annotations

import asyncio
import contextlib
import heapq
import logging
import random
import time
from collections import defaultdict
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Sequence
from datetime import UTC, datetime

from edge_gateway.drivers.base import (
    ConnectionLost,
    Driver,
    Quality,
    RawSample,
    TagSpec,
)
from edge_gateway.metrics.prometheus import GatewayMetrics

log = logging.getLogger(__name__)

SinkCallable = Callable[[list[RawSample]], Awaitable[None]]


# ---------------------------------------------------------------------------
# Helpers: Grouping & Backoff
# ---------------------------------------------------------------------------


def group_by_interval(tags: Sequence[TagSpec]) -> dict[int, list[TagSpec]]:
    """Group tags by their poll_ms attribute."""
    groups: dict[int, list[TagSpec]] = defaultdict(list)
    for tag in tags:
        groups[tag.poll_ms].append(tag)
    return dict(groups)


def backoff_delays(base: float = 0.5, cap: float = 30.0) -> Iterator[float]:
    """Yield exponential backoff delays with full jitter: uniform(0, min(cap, base * 2^n))."""
    max_delay = min(cap, base)
    while True:
        yield random.uniform(0.0, max_delay)  # noqa: S311 - backoff jitter
        max_delay = min(cap, max_delay * 2)


# ---------------------------------------------------------------------------
# SourceSupervisor
# ---------------------------------------------------------------------------


class SourceSupervisor:
    """Manages scheduled polling, failure recovery, and backoff for a Driver."""

    def __init__(
        self,
        driver: Driver,
        tags: Sequence[TagSpec],
        sink: SinkCallable | None = None,
        read_timeout: float = 5.0,
        base_backoff: float = 0.5,
        max_backoff: float = 30.0,
        metrics: GatewayMetrics | None = None,
    ) -> None:
        self._driver = driver
        self._tags = list(tags)
        self._sink = sink
        self.read_timeout = read_timeout
        self.base_backoff = base_backoff
        self.max_backoff = max_backoff
        self.metrics = metrics
        self._streaming = False

        self._queue: asyncio.Queue[RawSample] = asyncio.Queue(maxsize=10_000)
        self._stop_event = asyncio.Event()
        self._running = False
        self._failed = False

        self._overruns: int = 0
        self._reconnects: int = 0
        self._reads_total: int = 0

    @property
    def overruns(self) -> int:
        """Total number of missed polling ticks skipped due to slow reads."""
        return self._overruns

    @property
    def reconnects(self) -> int:
        """Total number of reconnection attempts triggered by link loss."""
        return self._reconnects

    @property
    def reads_total(self) -> int:
        """Total number of driver.read() calls executed."""
        return self._reads_total

    @property
    def running(self) -> bool:
        """True while the supervisor polling loop is active."""
        return self._running

    async def _emit(self, samples: list[RawSample]) -> None:
        """Deliver samples to downstream sink and internal queue."""
        if self._sink is not None:
            await self._sink(samples)
            if not self._streaming:
                return

        for sample in samples:
            try:
                self._queue.put_nowait(sample)
            except asyncio.QueueFull:
                log.warning("Supervisor queue full: dropping sample for %s", sample.tag)

    async def run_loop(self) -> None:
        """Execute the supervisor polling lifecycle until stopped."""
        self._running = True
        self._stop_event.clear()
        backoff_gen = backoff_delays(self.base_backoff, self.max_backoff)

        # 1. Group tags by poll_ms
        grouped = group_by_interval(self._tags)
        if not grouped:
            log.warning("No tags registered for source %s", self._driver.source_id)
            return

        while not self._stop_event.is_set():
            # Ensure transport connection
            if not self._driver.connected:
                try:
                    await asyncio.wait_for(self._driver.connect(), timeout=self.read_timeout)
                    log.info("%s - connected successfully", self._driver.source_id)
                except (ConnectionLost, TimeoutError, OSError) as exc:
                    await self._driver.close()
                    await self._handle_failure(exc)
                    delay = next(backoff_gen)
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
                    continue

            # 2. Initialize deadline heap: (due_time, interval_sec, group_tags)
            now = time.monotonic()
            heap: list[tuple[float, float, list[TagSpec]]] = []
            for poll_ms, group_tags in grouped.items():
                interval_sec = poll_ms / 1000.0
                heapq.heappush(heap, (now, interval_sec, group_tags))

            # Polling cycle
            while not self._stop_event.is_set() and self._driver.connected:
                due, interval_sec, group_tags = heapq.heappop(heap)
                now = time.monotonic()
                wait_time = due - now

                if wait_time > 0:
                    try:
                        await asyncio.wait_for(self._stop_event.wait(), timeout=wait_time)
                        # Stop requested
                        break
                    except TimeoutError:
                        pass  # Target deadline reached

                # Execute read with timeout
                started = time.monotonic()
                try:
                    self._reads_total += 1
                    samples = await asyncio.wait_for(
                        self._driver.read(group_tags),
                        timeout=self.read_timeout,
                    )
                except (ConnectionLost, TimeoutError, OSError) as exc:
                    if self.metrics:
                        self.metrics.record_read(
                            self._driver.source_id, time.monotonic() - started, False
                        )
                    log.warning("%s link failed during read: %s", self._driver.source_id, exc)
                    await self._handle_failure(exc)
                    await self._driver.close()
                    delay = next(backoff_gen)
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
                    break

                if self.metrics:
                    self.metrics.record_read(
                        self._driver.source_id, time.monotonic() - started, True
                    )
                backoff_gen = backoff_delays(self.base_backoff, self.max_backoff)
                self._failed = False
                await self._emit(samples)

                # 3. Monotonic advance & overrun check
                due += interval_sec
                now_after = time.monotonic()
                if due < now_after:
                    missed = int((now_after - due) / interval_sec) + 1
                    self._overruns += missed
                    if self.metrics:
                        self.metrics.record_overrun(missed)
                    due += missed * interval_sec

                heapq.heappush(heap, (due, interval_sec, group_tags))

    async def _handle_failure(self, exc: Exception) -> None:
        """Produce edge-triggered BAD sample once for every tag upon link outage."""
        self._reconnects += 1
        if self.metrics:
            self.metrics.record_reconnect(self._driver.source_id)
        if not self._failed:
            self._failed = True
            now = datetime.now(UTC)
            err_msg = str(exc) or exc.__class__.__name__
            bad_samples = [
                RawSample(
                    tag=tag.name,
                    value=None,
                    quality=Quality.BAD,
                    ts=now,
                    error=err_msg,
                )
                for tag in self._tags
            ]
            await self._emit(bad_samples)

    async def run(self) -> AsyncIterator[RawSample]:
        """Stream samples as an asynchronous generator."""
        self._streaming = True
        task = asyncio.create_task(self.run_loop(), name=f"supervisor_{self._driver.source_id}")
        try:
            while True:
                sample = await self._queue.get()
                yield sample
        except asyncio.CancelledError:
            pass
        finally:
            self._streaming = False
            await self.stop()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    async def stop(self) -> None:
        """Signal the polling loop to stop and close the driver."""
        self._stop_event.set()
        self._running = False
        with contextlib.suppress(Exception):
            await self._driver.close()
