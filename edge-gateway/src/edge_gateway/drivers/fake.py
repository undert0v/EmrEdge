"""Fake driver that generates deterministic pseudo-random samples.

Purpose
-------
- Lets the full pipeline run end-to-end in CI and local dev without any
  real PLC or OPC UA server.
- Produces realistic-looking values so the normaliser, outbox and publisher
  can be exercised with meaningful data.

Behaviour
---------
- Each tag gets an independent sine-wave walk seeded from the tag name so
  runs are reproducible.
- ``connect()`` / ``close()`` are instant no-ops (always succeed).
- ``read()`` never raises ``ConnectionLost`` – the fake source is always up.
  Set ``always_connected=False`` in tests to simulate a downed source.
"""

from __future__ import annotations

import hashlib
import math
import time
from collections.abc import Sequence
from datetime import UTC, datetime

from edge_gateway.drivers.base import (
    ConnectionLost,
    Driver,
    Quality,
    RawSample,
    TagSpec,
)

# Amplitude per dtype keeps values inside the type's plausible range.
_AMPLITUDE: dict[str, float] = {
    "bool": 1.0,
    "int16": 1000.0,
    "uint16": 2000.0,
    "int32": 50_000.0,
    "uint32": 100_000.0,
    "float32": 100.0,
}

_OFFSET: dict[str, float] = {
    "bool": 0.5,
    "int16": 0.0,
    "uint16": 2000.0,
    "int32": 0.0,
    "uint32": 100_000.0,
    "float32": 20.0,  # e.g. temperature around 20 °C
}


def _phase(tag_name: str) -> float:
    """Return a stable phase offset in [0, 2π) derived from the tag name."""
    digest = hashlib.md5(tag_name.encode()).digest()  # noqa: S324 – not crypto
    return (int.from_bytes(digest[:4], "big") / 0xFFFF_FFFF) * 2 * math.pi


def _sample_value(tag: TagSpec, t: float) -> object:
    """Generate one value for *tag* at time *t* (seconds since epoch)."""
    amp = _AMPLITUDE.get(tag.dtype, 1.0)
    off = _OFFSET.get(tag.dtype, 0.0)
    raw = off + amp * math.sin(t / 10.0 + _phase(tag.name))

    if tag.dtype == "bool":
        return raw >= 0.5
    if tag.dtype in {"int16", "int32"}:
        return int(raw)
    if tag.dtype in {"uint16", "uint32"}:
        return max(0, int(raw))
    # float32
    return round(raw, 3)


class FakeDriver(Driver):
    """Deterministic fake driver – no network, no hardware required.

    Parameters
    ----------
    source_id:
        Identifier used to match tags (``tag.source == source_id``).
    always_connected:
        When *False*, ``read()`` raises ``ConnectionLost`` immediately.
        Useful for simulating a downed source in tests.
    """

    def __init__(self, source_id: str, *, always_connected: bool = True) -> None:
        super().__init__(source_id)
        self._up = False
        self._always_connected = always_connected

    # ------------------------------------------------------------------
    # Driver interface
    # ------------------------------------------------------------------

    @property
    def connected(self) -> bool:
        return self._up and self._always_connected

    async def connect(self) -> None:
        self._up = True

    async def close(self) -> None:
        self._up = False

    async def read(self, tags: Sequence[TagSpec]) -> list[RawSample]:
        if not self.connected:
            raise ConnectionLost(f"{self.source_id}: fake source is down")

        now = datetime.now(UTC)
        t = time.monotonic()
        return [
            RawSample(
                tag=tag.name,
                value=_sample_value(tag, t),
                quality=Quality.GOOD,
                ts=now,
            )
            for tag in tags
        ]
