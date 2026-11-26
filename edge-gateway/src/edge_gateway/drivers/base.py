"""Driver contract types (spec section 3.1).

All concrete drivers (Modbus, OPC UA, Fake) must subclass Driver and implement
the four abstract members.  The types defined here cross every layer of the
pipeline and must stay dependency-free – no I/O, no third-party imports.
"""

from __future__ import annotations

import dataclasses
from abc import ABC, abstractmethod
from collections.abc import Sequence
from datetime import datetime
from enum import StrEnum
from typing import Any

# ---------------------------------------------------------------------------
# Quality
# ---------------------------------------------------------------------------

VALID_DTYPES: frozenset[str] = frozenset({"bool", "int16", "uint16", "int32", "uint32", "float32"})


class Quality(StrEnum):
    """Data quality flag carried in every RawSample.

    Inheriting from ``str`` means instances serialise as plain strings in
    ``json.dumps``, which is what the MQTT payload expects.
    """

    GOOD = "GOOD"
    BAD = "BAD"
    STALE = "STALE"


# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------


class ConnectionLost(Exception):
    """Raised by a Driver when the underlying transport disconnects."""


# ---------------------------------------------------------------------------
# TagSpec
# ---------------------------------------------------------------------------


@dataclasses.dataclass(frozen=True)
class TagSpec:
    """Immutable description of a single data point to be polled.

    ``address`` is kept as a plain dict so each driver protocol can store its
    own keys (e.g. ``{"type": "holding", "offset": 10}`` for Modbus) without
    this layer knowing about protocol details.

    The dataclass is ``frozen=True`` so instances can be used as dict keys and
    stored in sets.  The ``address`` field is a ``dict``, which is unhashable,
    so we provide a custom ``__hash__`` that excludes it.
    """

    name: str
    source: str
    address: dict[str, Any]
    dtype: str
    poll_ms: int

    def __post_init__(self) -> None:
        if self.dtype not in VALID_DTYPES:
            raise ValueError(
                f"unknown dtype {self.dtype!r}; allowed: {', '.join(sorted(VALID_DTYPES))}"
            )
        if self.poll_ms <= 0:
            raise ValueError(f"poll_ms must be a positive integer, got {self.poll_ms}")

    def __hash__(self) -> int:
        # Exclude the unhashable ``address`` dict.
        return hash((self.name, self.source, self.dtype, self.poll_ms))

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, TagSpec):
            return NotImplemented
        return dataclasses.astuple(self) == dataclasses.astuple(other)


# ---------------------------------------------------------------------------
# RawSample
# ---------------------------------------------------------------------------


@dataclasses.dataclass(frozen=True)
class RawSample:
    """A single polled value as returned by a Driver.

    ``ts`` is the gateway-local timestamp (always timezone-aware UTC).
    ``source_ts`` is the optional device-side timestamp (OPC UA sources
    provide one; Modbus does not).
    ``error`` is non-None only when ``quality`` is BAD or STALE.
    """

    tag: str
    value: Any
    quality: Quality
    ts: datetime
    source_ts: datetime | None = None
    error: str | None = None

    def __post_init__(self) -> None:
        if self.ts.tzinfo is None:
            raise ValueError("ts must be timezone-aware")
        if self.source_ts is not None and self.source_ts.tzinfo is None:
            raise ValueError("source_ts must be timezone-aware")


# ---------------------------------------------------------------------------
# Driver ABC
# ---------------------------------------------------------------------------


class Driver(ABC):
    """Abstract base for every protocol driver.

    Subclasses must implement:
    - ``connected`` (property) – True while the transport is up.
    - ``connect()`` – establish the transport; idempotent.
    - ``close()`` – tear down the transport gracefully.
    - ``read(tags)`` – poll the given tags; return one RawSample per tag.

    ``read`` must raise ``ConnectionLost`` (not catch it silently) so the
    SourceSupervisor can decide whether to reconnect.
    """

    def __init__(self, source_id: str) -> None:
        self._source_id = source_id

    @property
    def source_id(self) -> str:
        """Stable identifier for the data source (matches tags.source)."""
        return self._source_id

    @property
    @abstractmethod
    def connected(self) -> bool:
        """True while the underlying transport is up."""

    @abstractmethod
    async def connect(self) -> None:
        """Establish the transport.  Should be idempotent."""

    @abstractmethod
    async def close(self) -> None:
        """Tear down the transport gracefully."""

    @abstractmethod
    async def read(self, tags: Sequence[TagSpec]) -> list[RawSample]:
        """Poll *tags* and return one RawSample per tag.

        Raises:
            ConnectionLost: when the transport drops mid-read.
        """
