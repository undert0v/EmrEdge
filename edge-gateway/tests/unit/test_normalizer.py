"""Unit tests for the Normalizer and Emit Policies - Scenario U7.

Complies with Section 4 and Section 8 of the Edge Gateway technical specification:
- U7: Deadband and emit policies (on_change, every_Ns, on_change_or_every_Ns)
- Scaling, quality change override, topic hierarchy, and JSON payload serialization
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest

from edge_gateway.drivers.base import Quality, RawSample
from edge_gateway.pipeline.emit import (
    EmitPolicyKind,
    parse_emit_policy,
)
from edge_gateway.pipeline.normalizer import (
    Normalizer,
    build_topic,
    format_payload,
)

BASE_TIME = datetime(2026, 11, 13, 9, 30, 0, tzinfo=UTC)


# ===========================================================================
# Emit policy parsing
# ===========================================================================


def test_parse_emit_policy() -> None:
    p1 = parse_emit_policy("on_change")
    assert p1.kind == EmitPolicyKind.ON_CHANGE
    assert p1.interval_seconds is None

    p2 = parse_emit_policy("every_10s")
    assert p2.kind == EmitPolicyKind.EVERY_N_SECONDS
    assert p2.interval_seconds == 10.0

    p3 = parse_emit_policy("on_change_or_every_60s")
    assert p3.kind == EmitPolicyKind.ON_CHANGE_OR_EVERY_N_SECONDS
    assert p3.interval_seconds == 60.0

    with pytest.raises(ValueError, match="Invalid emit policy"):
        parse_emit_policy("invalid_policy")


# ===========================================================================
# Scenario U7: Deadband and Emit Policies
# ===========================================================================


def test_u7_deadband_filters_small_variations() -> None:
    """Variations smaller than deadband must NOT produce an emitted sample."""
    normalizer = Normalizer(gw="edge-01")
    normalizer.register_rule(
        name="filler.temperature",
        scale=0.1,
        deadband=0.5,
        emit="on_change",
    )

    # 1. First sample always emits: 250 * 0.1 = 25.0
    s1 = normalizer.normalize(RawSample("filler.temperature", 250, Quality.GOOD, BASE_TIME))
    assert s1 is not None
    assert s1.value == 25.0

    # 2. Small change: 253 * 0.1 = 25.3 -> delta = 0.3 < deadband (0.5) -> skipped
    s2 = normalizer.normalize(
        RawSample("filler.temperature", 253, Quality.GOOD, BASE_TIME + timedelta(seconds=1))
    )
    assert s2 is None

    # 3. Exceeds deadband: 256 * 0.1 = 25.6 -> delta = 0.6 >= deadband (0.5) -> emitted
    s3 = normalizer.normalize(
        RawSample("filler.temperature", 256, Quality.GOOD, BASE_TIME + timedelta(seconds=2))
    )
    assert s3 is not None
    assert s3.value == 25.6


def test_u7_quality_change_overrides_deadband() -> None:
    """Quality change (GOOD -> BAD or BAD -> GOOD) forces emit regardless of deadband."""
    normalizer = Normalizer(gw="edge-01")
    normalizer.register_rule("temp", scale=1.0, deadband=5.0, emit="on_change")

    # Initial good sample
    s1 = normalizer.normalize(RawSample("temp", 20.0, Quality.GOOD, BASE_TIME))
    assert s1 is not None
    assert s1.quality == Quality.GOOD

    # Device goes BAD with same or no value -> must emit immediately
    s2 = normalizer.normalize(
        RawSample("temp", None, Quality.BAD, BASE_TIME + timedelta(seconds=1), error="timeout")
    )
    assert s2 is not None
    assert s2.quality == Quality.BAD
    assert s2.value is None

    # Recovers to GOOD -> must emit immediately
    s3 = normalizer.normalize(
        RawSample("temp", 20.1, Quality.GOOD, BASE_TIME + timedelta(seconds=2))
    )
    assert s3 is not None
    assert s3.quality == Quality.GOOD
    assert s3.value == 20.1


def test_u7_policy_every_ns() -> None:
    """every_Ns emits only when interval elapses, even if value changed."""
    normalizer = Normalizer(gw="edge-01")
    normalizer.register_rule("speed", emit="every_5s")

    # t=0: first sample emits
    s0 = normalizer.normalize(RawSample("speed", 100, Quality.GOOD, BASE_TIME))
    assert s0 is not None

    # t=2s: changed value, but interval (5s) not reached -> skipped
    s1 = normalizer.normalize(
        RawSample("speed", 120, Quality.GOOD, BASE_TIME + timedelta(seconds=2))
    )
    assert s1 is None

    # t=5s: interval reached -> emitted
    s2 = normalizer.normalize(
        RawSample("speed", 120, Quality.GOOD, BASE_TIME + timedelta(seconds=5))
    )
    assert s2 is not None
    assert s2.value == 120


def test_u7_policy_on_change_or_every_ns() -> None:
    """on_change_or_every_Ns emits on change OR when elapsed time >= interval."""
    normalizer = Normalizer(gw="edge-01")
    normalizer.register_rule("level", deadband=2.0, emit="on_change_or_every_10s")

    # t=0: first sample
    s0 = normalizer.normalize(RawSample("level", 50.0, Quality.GOOD, BASE_TIME))
    assert s0 is not None

    # t=2s: change >= deadband (50 -> 55, delta=5) -> emits immediately
    s1 = normalizer.normalize(
        RawSample("level", 55.0, Quality.GOOD, BASE_TIME + timedelta(seconds=2))
    )
    assert s1 is not None
    assert s1.value == 55.0

    # t=5s: no change (55.5, delta=0.5 < 2) and elapsed < 10s -> skipped
    s2 = normalizer.normalize(
        RawSample("level", 55.5, Quality.GOOD, BASE_TIME + timedelta(seconds=5))
    )
    assert s2 is None

    # t=13s: elapsed 11s from last emit (t=2s) >= 10s -> emits heartbeat
    s3 = normalizer.normalize(
        RawSample("level", 55.5, Quality.GOOD, BASE_TIME + timedelta(seconds=13))
    )
    assert s3 is not None
    assert s3.value == 55.5


# ===========================================================================
# Topic building and JSON payload formatting
# ===========================================================================


def test_build_topic_hierarchy() -> None:
    assert build_topic("plant", "line1.filler.temperature") == "plant/line1/filler/temperature"
    assert (
        build_topic("plant", "filler.temperature", default_line="line1")
        == "plant/line1/filler/temperature"
    )
    assert (
        build_topic("factory/", "conveyor.speed", default_line="line2")
        == "factory/line2/conveyor/speed"
    )


def test_format_payload_matches_spec() -> None:
    """Spec: {"v": 72.4, "q": "GOOD", "ts": "...", "seq": 12345, "gw": "edge-01"}"""
    normalizer = Normalizer(gw="edge-01")
    normalizer.register_rule("filler.temperature", scale=0.1)

    sample = normalizer.normalize(RawSample("filler.temperature", 724, Quality.GOOD, BASE_TIME))
    assert sample is not None

    json_str = format_payload(sample, seq=12345)
    parsed = json.loads(json_str)

    assert parsed["v"] == 72.4
    assert parsed["q"] == "GOOD"
    assert parsed["gw"] == "edge-01"
    assert parsed["seq"] == 12345
    assert parsed["ts"].endswith("Z")
