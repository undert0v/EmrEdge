"""Unit tests for the SQLite WAL Outbox buffer - Scenario U8.

Complies with Section 5 and Section 8 of the Edge Gateway technical specification:
- U8: Outbox sequencing, priority dispatch (priority 1 before priority 0), and ACK deletion.
- Batch commit (<= 100 ms interval)
- Overflow policy (prunes telemetry before events)
"""

from __future__ import annotations

import asyncio
import sqlite3
from pathlib import Path

import pytest

from edge_gateway.buffer.outbox import Outbox


@pytest.fixture
def temp_db(tmp_path: Path) -> Path:
    return tmp_path / "test_outbox.db"


# ===========================================================================
# Scenario U8: Sequencing, Priority, and Deletion
# ===========================================================================


def test_u8_schema_and_wal_pragma(temp_db: Path) -> None:
    """Outbox initializes with WAL journal mode and correct table schema."""
    outbox = Outbox(db_path=temp_db)
    conn = sqlite3.connect(temp_db)
    cursor = conn.execute("PRAGMA journal_mode;")
    mode = cursor.fetchone()[0]
    assert mode.upper() == "WAL"

    cursor = conn.execute("PRAGMA table_info(outbox);")
    columns = {row[1]: row[2] for row in cursor.fetchall()}
    assert "seq" in columns
    assert "topic" in columns
    assert "payload" in columns
    assert "priority" in columns
    assert "created_ts" in columns
    assert "attempts" in columns

    outbox.close()
    conn.close()


def test_u8_priority_and_sequence_ordering(temp_db: Path) -> None:
    """Events (priority 1) are fetched before telemetry (priority 0), each in ascending seq."""
    outbox = Outbox(db_path=temp_db)

    # Insert items: telemetry 1, event 1, telemetry 2, event 2
    s1 = outbox.insert_sync("plant/temp", '{"v":25.0}', priority=0)
    s2 = outbox.insert_sync("plant/fault", '{"v":true}', priority=1)
    s3 = outbox.insert_sync("plant/temp", '{"v":25.2}', priority=0)
    s4 = outbox.insert_sync("plant/alarm", '{"v":true}', priority=1)

    items = outbox.fetch_batch(limit=10)
    assert len(items) == 4

    # Priority 1 must come first: s2, s4
    assert items[0].seq == s2
    assert items[0].priority == 1
    assert items[1].seq == s4
    assert items[1].priority == 1

    # Priority 0 must follow: s1, s3
    assert items[2].seq == s1
    assert items[2].priority == 0
    assert items[3].seq == s3
    assert items[3].priority == 0

    outbox.close()


def test_u8_acknowledge_deletes_rows(temp_db: Path) -> None:
    """Acknowledged seq numbers are permanently removed from outbox."""
    outbox = Outbox(db_path=temp_db)
    s1 = outbox.insert_sync("t1", "p1")
    s2 = outbox.insert_sync("t2", "p2")
    s3 = outbox.insert_sync("t3", "p3")

    assert outbox.count() == 3

    # Acknowledge first two
    deleted = outbox.acknowledge([s1, s2])
    assert deleted == 2
    assert outbox.count() == 1

    remaining = outbox.fetch_batch()
    assert len(remaining) == 1
    assert remaining[0].seq == s3

    outbox.close()


def test_u8_overflow_drops_telemetry_before_events(temp_db: Path) -> None:
    """When max_rows is exceeded, oldest telemetry (priority 0) is pruned first."""
    # Set capacity to 3 rows
    outbox = Outbox(db_path=temp_db, max_rows=3)

    # Insert 2 telemetry rows and 1 event row (fills to 3)
    t1 = outbox.insert_sync("t1", "p1", priority=0)
    t2 = outbox.insert_sync("t2", "p2", priority=0)
    e1 = outbox.insert_sync("e1", "p_event", priority=1)
    assert outbox.count() == 3

    # Insert a 4th item (new telemetry). Oldest telemetry (t1) should be dropped!
    t3 = outbox.insert_sync("t3", "p3", priority=0)
    assert outbox.count() == 3
    assert outbox.dropped_total == 1

    items = outbox.fetch_batch()
    seqs = {item.seq for item in items}
    assert t1 not in seqs
    assert t2 in seqs
    assert t3 in seqs
    assert e1 in seqs  # Event is preserved!

    outbox.close()


@pytest.mark.asyncio
async def test_u8_batch_commit_window(temp_db: Path) -> None:
    """Enqueue writes to memory; batch flusher commits to SQLite within <= 100 ms."""
    outbox = Outbox(db_path=temp_db, batch_commit_ms=50)
    await outbox.start()

    # Enqueue asynchronously
    await outbox.enqueue("t1", "p1", priority=0)
    await outbox.enqueue("t2", "p2", priority=1)

    # Wait for periodic flush (interval is 50 ms)
    await asyncio.sleep(0.10)

    assert outbox.count() == 2
    items = outbox.fetch_batch()
    assert len(items) == 2

    await outbox.stop()
    outbox.close()
