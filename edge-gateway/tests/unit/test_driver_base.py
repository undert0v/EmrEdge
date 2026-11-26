"""Tests for the driver contract types (spec section 3.1)."""

from __future__ import annotations

import dataclasses
import json
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

import pytest

from edge_gateway.drivers.base import (
    ConnectionLost,
    Driver,
    Quality,
    RawSample,
    TagSpec,
)

NOW = datetime(2026, 11, 13, 9, 30, 0, tzinfo=UTC)
DTYPES = ["bool", "int16", "uint16", "int32", "uint32", "float32"]


def make_tag(*, dtype: Any = "int16", poll_ms: int = 500) -> TagSpec:
    return TagSpec(
        name="filler.temperature",
        source="line1_plc",
        address={"type": "holding", "offset": 10},
        dtype=dtype,
        poll_ms=poll_ms,
    )


class StubDriver(Driver):
    """Smallest complete Driver subclass, used to exercise the ABC."""

    def __init__(self, source_id: str) -> None:
        super().__init__(source_id)
        self._up = False

    @property
    def connected(self) -> bool:
        return self._up

    async def connect(self) -> None:
        self._up = True

    async def close(self) -> None:
        self._up = False

    async def read(self, tags: Sequence[TagSpec]) -> list[RawSample]:
        return []


# --- Quality -----------------------------------------------------------------


def test_quality_members_match_spec() -> None:
    assert [q.value for q in Quality] == ["GOOD", "BAD", "STALE"]


def test_quality_serialises_as_plain_string() -> None:
    # The MQTT payload carries "q": "GOOD", so the enum must be JSON-friendly.
    assert json.dumps({"q": Quality.GOOD}) == '{"q": "GOOD"}'
    assert Quality("BAD") is Quality.BAD


# --- ConnectionLost ----------------------------------------------------------


def test_connection_lost_is_an_exception_with_a_message() -> None:
    err = ConnectionLost("line1_plc: connection refused")
    assert isinstance(err, Exception)
    assert "refused" in str(err)


# --- TagSpec -----------------------------------------------------------------


def test_tagspec_holds_its_fields() -> None:
    tag = make_tag()
    assert tag.name == "filler.temperature"
    assert tag.source == "line1_plc"
    assert tag.address == {"type": "holding", "offset": 10}
    assert tag.dtype == "int16"
    assert tag.poll_ms == 500


def test_tagspec_is_immutable() -> None:
    tag = make_tag()
    with pytest.raises(dataclasses.FrozenInstanceError):
        tag.poll_ms = 1  # type: ignore[misc]


def test_tagspec_is_hashable_and_comparable() -> None:
    # The address mapping is unhashable, so it must be left out of the hash.
    assert make_tag() == make_tag()
    assert len({make_tag(), make_tag()}) == 1
    assert len({make_tag(), make_tag(poll_ms=1000)}) == 2


@pytest.mark.parametrize("dtype", DTYPES)
def test_tagspec_accepts_spec_dtypes(dtype: str) -> None:
    assert make_tag(dtype=dtype).dtype == dtype


def test_tagspec_rejects_unknown_dtype() -> None:
    with pytest.raises(ValueError, match="unknown dtype 'float64'"):
        make_tag(dtype="float64")


@pytest.mark.parametrize("poll_ms", [0, -1, -500])
def test_tagspec_rejects_non_positive_poll_ms(poll_ms: int) -> None:
    # poll_ms <= 0 would make the scheduler's `due += interval` spin forever.
    with pytest.raises(ValueError, match="poll_ms must be a positive integer"):
        make_tag(poll_ms=poll_ms)


# --- RawSample ---------------------------------------------------------------


def test_good_sample_defaults() -> None:
    sample = RawSample(tag="filler.temperature", value=724, quality=Quality.GOOD, ts=NOW)
    assert sample.value == 724
    assert sample.source_ts is None
    assert sample.error is None


def test_bad_sample_carries_error_and_no_value() -> None:
    sample = RawSample(
        tag="filler.temperature",
        value=None,
        quality=Quality.BAD,
        ts=NOW,
        error="illegal data address",
    )
    assert sample.value is None
    assert sample.quality is Quality.BAD
    assert sample.error == "illegal data address"


def test_rawsample_accepts_aware_source_ts() -> None:
    sample = RawSample("t", 1.5, Quality.GOOD, ts=NOW, source_ts=NOW)
    assert sample.source_ts == NOW


def test_rawsample_rejects_naive_ts() -> None:
    with pytest.raises(ValueError, match="^ts must be timezone-aware"):
        RawSample("t", 1, Quality.GOOD, ts=datetime(2026, 11, 13, 9, 30))


def test_rawsample_rejects_naive_source_ts() -> None:
    with pytest.raises(ValueError, match="^source_ts must be timezone-aware"):
        RawSample("t", 1, Quality.GOOD, ts=NOW, source_ts=datetime(2026, 11, 13, 9, 30))


def test_rawsample_is_immutable() -> None:
    sample = RawSample("t", 1, Quality.GOOD, ts=NOW)
    with pytest.raises(dataclasses.FrozenInstanceError):
        sample.value = 2  # type: ignore[misc]


# --- Driver ------------------------------------------------------------------


def test_driver_cannot_be_instantiated() -> None:
    with pytest.raises(TypeError):
        Driver("line1_plc")  # type: ignore[abstract]


def test_driver_abstract_surface_matches_spec() -> None:
    assert Driver.__abstractmethods__ == frozenset({"connected", "connect", "close", "read"})


def test_complete_subclass_can_be_instantiated() -> None:
    driver = StubDriver("line1_plc")
    assert driver.source_id == "line1_plc"
    assert driver.connected is False
