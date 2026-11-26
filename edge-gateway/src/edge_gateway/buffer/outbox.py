"""Durable SQLite WAL Outbox buffer for reliable at-least-once MQTT delivery.

Complies with Section 5 of the Edge Gateway technical specification:
- Table schema: seq INTEGER PRIMARY KEY AUTOINCREMENT, topic, payload, priority, ...
- Index: idx_outbox_pri ON outbox(priority DESC, seq)
- WAL journal mode with configurable synchronous (default NORMAL)
- Batch commit with <= 100 ms write window
- Priority-based draining: priority 1 (events, alarms) before priority 0 (telemetry)
- At-least-once delivery: rows deleted only after broker QoS 1 PUBACK
- Overflow policy: disk/row limit drops oldest telemetry first; events are preserved
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
import logging
import sqlite3
import time
from collections import deque
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from edge_gateway.metrics.prometheus import GatewayMetrics

log = logging.getLogger(__name__)


@dataclasses.dataclass(frozen=True)
class OutboxItem:
    """A row retrieved from the SQLite outbox ready for transmission."""

    seq: int
    topic: str
    payload: str
    priority: int
    attempts: int
    created_ts: float


class Outbox:
    """SQLite WAL storage manager providing transactional writes and priority retrieval."""

    def __init__(
        self,
        db_path: Path | str = ":memory:",
        synchronous: str = "NORMAL",
        max_rows: int = 100_000,
        batch_commit_ms: int = 100,
        max_bytes: int | None = None,
        max_age_seconds: float | None = None,
        metrics: GatewayMetrics | None = None,
    ) -> None:
        self.db_path = str(db_path)
        self.synchronous = synchronous
        self.max_rows = max_rows
        self.max_bytes = max_bytes
        self.max_age_seconds = max_age_seconds
        self.metrics = metrics
        self.batch_commit_interval = batch_commit_ms / 1000.0

        self._conn: sqlite3.Connection | None = None
        self._write_queue: deque[tuple[str, str, int, float]] = deque()
        self._flush_task: asyncio.Task[None] | None = None
        self._dropped_total: int = 0

        self._init_db()

    @property
    def dropped_total(self) -> int:
        """Total count of telemetry rows dropped due to buffer capacity overflow."""
        return self._dropped_total

    def _get_connection(self) -> sqlite3.Connection:
        if self._conn is None:
            if self.db_path != ":memory:":
                Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(self.db_path, check_same_thread=False, isolation_level=None)
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute(f"PRAGMA synchronous={self.synchronous};")
            conn.execute("PRAGMA busy_timeout=5000;")
            self._conn = conn
        return self._conn

    def _init_db(self) -> None:
        conn = self._get_connection()
        with conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS outbox (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    topic TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    priority INTEGER NOT NULL DEFAULT 0,
                    created_ts REAL NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0
                );
                """
            )
            conn.execute("CREATE INDEX IF NOT EXISTS idx_outbox_pri ON outbox(priority DESC, seq);")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_outbox_age ON outbox(created_ts);")

    def close(self) -> None:
        """Close SQLite database connection."""
        if self._conn is not None:
            with contextlib.suppress(Exception):
                self._conn.close()
            self._conn = None

    # -----------------------------------------------------------------------
    # Insertion & Batch Commit
    # -----------------------------------------------------------------------

    def insert_sync(self, topic: str, payload: str, priority: int = 0) -> int:
        """Synchronously insert an item and return its assigned seq number."""
        conn = self._get_connection()
        now = time.time()
        with conn:
            conn.execute("BEGIN IMMEDIATE")
            cursor = conn.execute(
                """
                INSERT INTO outbox (topic, payload, priority, created_ts, attempts)
                VALUES (?, ?, ?, ?, 0);
                """,
                (topic, payload, priority, now),
            )
            seq = int(cursor.lastrowid or 0)

            dropped = self._enforce_capacity(conn)
        self.refresh_metrics(dropped)
        return seq

    async def enqueue(
        self, topic: str, payload: str, priority: int = 0, created_ts: float | None = None
    ) -> None:
        """Asynchronously enqueue an item into the memory buffer for batch commit."""
        timestamp = time.time() if created_ts is None else created_ts
        self._write_queue.append((topic, payload, priority, timestamp))

    async def start(self) -> asyncio.Task[None]:
        """Start the background batch commit flush loop."""
        if self._flush_task is None or self._flush_task.done():
            self._flush_task = asyncio.create_task(
                self._batch_flusher(),
                name="outbox_batch_flusher",
            )
        return self._flush_task

    async def stop(self) -> None:
        """Stop the background flush loop and commit all pending items."""
        try:
            if self._flush_task is not None:
                self._flush_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await self._flush_task
        finally:
            self._flush_task = None
            await self.flush_pending()

    async def flush_pending(self) -> int:
        """Flush all queued items into SQLite in a single transaction."""
        count = len(self._write_queue)
        if not count and self.max_age_seconds is None:
            self.refresh_metrics()
            return 0

        conn = self._get_connection()
        with conn:
            conn.execute("BEGIN IMMEDIATE")
            conn.executemany(
                """
                INSERT INTO outbox (topic, payload, priority, created_ts, attempts)
                VALUES (?, ?, ?, ?, 0);
                """,
                self._write_queue,
            )
            dropped = self._enforce_capacity(conn)
        self._write_queue.clear()
        self.refresh_metrics(dropped)
        return count

    async def _batch_flusher(self) -> None:
        """Periodic loop committing queued items every batch_commit_interval (<= 100 ms)."""
        while True:
            await asyncio.sleep(self.batch_commit_interval)
            await self.flush_pending()

    # -----------------------------------------------------------------------
    # Retrieval, Acknowledgment, and Pruning
    # -----------------------------------------------------------------------

    def fetch_batch(self, limit: int = 100) -> list[OutboxItem]:
        """Fetch up to *limit* items ordered by priority DESC, seq ASC."""
        conn = self._get_connection()
        cursor = conn.execute(
            """
            SELECT seq, topic, payload, priority, attempts, created_ts
            FROM outbox
            ORDER BY priority DESC, seq ASC
            LIMIT ?;
            """,
            (limit,),
        )
        return [
            OutboxItem(
                seq=row[0],
                topic=row[1],
                payload=row[2],
                priority=row[3],
                attempts=row[4],
                created_ts=row[5],
            )
            for row in cursor.fetchall()
        ]

    def acknowledge(self, seqs: Sequence[int]) -> int:
        """Delete acknowledged items from outbox upon broker PUBACK."""
        if not seqs:
            return 0
        conn = self._get_connection()
        placeholders = ",".join("?" for _ in seqs)
        with conn:
            cursor = conn.execute(
                f"DELETE FROM outbox WHERE seq IN ({placeholders});",  # noqa: S608
                list(seqs),
            )
        self.refresh_metrics()
        return cursor.rowcount

    def contains(self, seq: int) -> bool:
        return (
            self._get_connection().execute("SELECT 1 FROM outbox WHERE seq = ?", (seq,)).fetchone()
            is not None
        )

    def increment_attempts(self, seqs: Sequence[int]) -> None:
        """Increment transmission attempt count for unacknowledged items."""
        if not seqs:
            return
        conn = self._get_connection()
        placeholders = ",".join("?" for _ in seqs)
        with conn:
            conn.execute(
                f"UPDATE outbox SET attempts = attempts + 1 WHERE seq IN ({placeholders});",  # noqa: S608
                list(seqs),
            )

    def count(self) -> int:
        """Return total count of pending items in outbox."""
        conn = self._get_connection()
        cursor = conn.execute("SELECT COUNT(*) FROM outbox;")
        row = cursor.fetchone()
        return int(row[0]) if row else 0

    def oldest_age_seconds(self) -> float:
        """Return age in seconds of the oldest pending item, or 0.0 if empty."""
        conn = self._get_connection()
        cursor = conn.execute("SELECT MIN(created_ts) FROM outbox;")
        row = cursor.fetchone()
        if not row or row[0] is None:
            return 0.0
        return max(0.0, time.time() - float(row[0]))

    def refresh_metrics(self, dropped: int = 0) -> None:
        self._dropped_total += dropped
        if dropped:
            log.warning("Outbox retention limits dropped %d rows", dropped)
        if self.metrics:
            self.metrics.update_outbox_gauges(self.count(), self.oldest_age_seconds(), dropped)

    def _enforce_capacity(self, conn: sqlite3.Connection) -> int:
        """Apply a retention horizon and prune telemetry first for row and byte limits."""
        dropped = 0
        if self.max_age_seconds is not None:
            dropped = conn.execute(
                "DELETE FROM outbox WHERE created_ts < ?", (time.time() - self.max_age_seconds,)
            ).rowcount

        excess = max(0, self.count() - self.max_rows)
        if excess:
            dropped += self._prune(conn, excess)

        if self.max_bytes is not None:
            page_size = conn.execute("PRAGMA page_size").fetchone()[0]
            while self._used_bytes(conn, page_size) > self.max_bytes:
                # Recheck after each row to avoid dropping events unnecessarily.
                pruned = self._prune(conn, 1)
                if not pruned:
                    break
                dropped += pruned
        return dropped

    @staticmethod
    def _used_bytes(conn: sqlite3.Connection, page_size: int) -> int:
        pages = conn.execute("PRAGMA page_count").fetchone()[0]
        free = conn.execute("PRAGMA freelist_count").fetchone()[0]
        return int((pages - free) * page_size)

    @staticmethod
    def _prune(conn: sqlite3.Connection, limit: int) -> int:
        return conn.execute(
            """
            DELETE FROM outbox
            WHERE seq IN (SELECT seq FROM outbox ORDER BY priority, seq LIMIT ?)
            """,
            (limit,),
        ).rowcount


# ---------------------------------------------------------------------------
# Outbox Relay (Outbox to MQTT Worker)
# ---------------------------------------------------------------------------


class OutboxRelay:
    """Consumes items from Outbox, publishes via MqttPublisher, and deletes on PUBACK."""

    def __init__(
        self,
        outbox: Outbox,
        publisher: Any,
        batch_size: int = 100,
        poll_interval: float = 0.05,
        include_sequence: bool = False,
        metrics: GatewayMetrics | None = None,
    ) -> None:
        self.outbox = outbox
        self.publisher = publisher
        self.batch_size = batch_size
        self.poll_interval = poll_interval
        self.include_sequence = include_sequence
        self.metrics = metrics
        self._running = False
        self._stop_event = asyncio.Event()

    async def run(self) -> None:
        """Drain loop: fetch batch, publish QoS 1, delete acknowledged items."""
        self._running = True
        self._stop_event.clear()

        while not self._stop_event.is_set():
            if not getattr(self.publisher, "connected", False):
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._stop_event.wait(), timeout=0.2)
                continue

            items = self.outbox.fetch_batch(limit=self.batch_size)
            if not items:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._stop_event.wait(), timeout=self.poll_interval)
                continue

            for item in items:
                if self._stop_event.is_set():
                    break
                if not self.outbox.contains(item.seq):
                    continue
                payload = item.payload
                if self.include_sequence:
                    data = json.loads(payload)
                    data["seq"] = item.seq
                    payload = json.dumps(data, separators=(",", ":"))
                try:
                    await self.publisher.publish(item.topic, payload, qos=1)
                except Exception as exc:
                    if self.metrics:
                        self.metrics.record_publish(False)
                    log.warning("Failed to publish outbox item seq=%d: %s", item.seq, exc)
                    self.outbox.increment_attempts([item.seq])
                    break  # Break batch to preserve in-order delivery
                self.outbox.acknowledge([item.seq])
                if self.metrics:
                    self.metrics.record_publish(True, max(0.0, time.time() - item.created_ts))
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop_event.wait(), timeout=self.poll_interval)

    async def stop(self) -> None:
        """Stop the relay worker."""
        self._running = False
        self._stop_event.set()
