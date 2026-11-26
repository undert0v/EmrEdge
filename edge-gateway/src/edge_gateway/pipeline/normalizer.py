"""Data normalization pipeline: scaling, deadband, emit policies, and JSON formatting.

Complies with Section 4 of the Edge Gateway technical specification:
- Output Sample: tag, scaled value, unit, quality, UTC timestamp, gateway id, topic, seq.
- Payload schema: {"v": 72.4, "q": "GOOD", "ts": "...", "seq": 12345, "gw": "edge-01"}
- Topic hierarchy: plant/{line}/{machine}/{tag}
- Status topic: plant/_status/{gw} (retained, LWT with offline)
"""

from __future__ import annotations

import dataclasses
import json
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

from edge_gateway.drivers.base import Quality, RawSample
from edge_gateway.pipeline.emit import EmitPolicy, EmitPolicyKind, EmitTracker, parse_emit_policy


@dataclasses.dataclass(frozen=True)
class Sample:
    """Normalized, scaled, and routing-ready sample."""

    tag: str
    value: Any
    quality: Quality
    ts: datetime
    gw: str
    topic: str
    unit: str | None = None
    seq: int | None = None


@dataclasses.dataclass(frozen=True)
class TagRule:
    """Per-tag processing parameters."""

    name: str
    scale: float | None = None
    unit: str | None = None
    deadband: float | None = None
    policy: EmitPolicy = dataclasses.field(
        default_factory=lambda: EmitPolicy(kind=EmitPolicyKind.ON_CHANGE)
    )
    topic: str | None = None


def format_iso_timestamp(dt: datetime) -> str:
    """Format timezone-aware UTC datetime with millisecond precision and 'Z' suffix."""
    utc_dt = dt.astimezone(UTC)
    # Ensure 3-decimal millisecond representation
    formatted = utc_dt.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    return formatted


def build_topic(prefix: str, tag_name: str, default_line: str = "line1") -> str:
    """Build plant/{line}/{machine}/{tag} topic hierarchy.

    Examples:
    - ('plant', 'line1.filler.temperature') -> 'plant/line1/filler/temperature'
    - ('plant', 'filler.temperature', default_line='line1') -> 'plant/line1/filler/temperature'
    - ('plant', 'temp', default_line='line1') -> 'plant/line1/machine/temp'
    """
    clean_prefix = prefix.strip("/")
    parts = tag_name.replace("/", ".").split(".")

    if len(parts) >= 3:
        line, machine, tag = parts[0], parts[1], "/".join(parts[2:])
    elif len(parts) == 2:
        line, machine, tag = default_line, parts[0], parts[1]
    else:
        line, machine, tag = default_line, "general", parts[0]

    return f"{clean_prefix}/{line}/{machine}/{tag}"


def format_payload(sample: Sample, seq: int | None = None) -> str:
    """Serialize normalized sample into the specification JSON payload string."""
    sequence_num = seq if seq is not None else sample.seq
    payload: dict[str, Any] = {
        "v": sample.value,
        "q": sample.quality.value,
        "ts": format_iso_timestamp(sample.ts),
        "gw": sample.gw,
    }
    if sequence_num is not None:
        payload["seq"] = sequence_num

    return json.dumps(payload, separators=(",", ":"))


class Normalizer:
    """Transforms raw driver samples into normalized, scaled samples based on tag rules."""

    def __init__(
        self,
        gw: str = "edge-01",
        topic_prefix: str = "plant",
        default_line: str = "line1",
        rules: Sequence[TagRule] | None = None,
    ) -> None:
        self.gw = gw
        self.topic_prefix = topic_prefix
        self.default_line = default_line
        self._rules: dict[str, TagRule] = {r.name: r for r in rules} if rules else {}
        self._tracker = EmitTracker()

    def register_rule(
        self,
        name: str,
        scale: float | None = None,
        unit: str | None = None,
        deadband: float | None = None,
        emit: str = "on_change",
        topic: str | None = None,
    ) -> None:
        """Register or update normalization rule for a tag."""
        policy = parse_emit_policy(emit)
        rule = TagRule(
            name=name,
            scale=scale,
            unit=unit,
            deadband=deadband,
            policy=policy,
            topic=topic,
        )
        self._rules[name] = rule

    def normalize(self, raw: RawSample) -> Sample | None:
        """Scale value, evaluate deadband & emit policy, and produce a normalized Sample."""
        rule = self._rules.get(raw.tag)

        # Scale value if applicable and value is numeric
        scaled_value = raw.value
        if (
            rule is not None
            and rule.scale is not None
            and isinstance(raw.value, (int, float))
            and raw.quality == Quality.GOOD
        ):
            scaled_value = round(raw.value * rule.scale, 6)

        # Check emit policy and deadband
        deadband = rule.deadband if rule else None
        policy = rule.policy if rule else EmitPolicy(kind=EmitPolicyKind.ON_CHANGE)

        should_emit = self._tracker.should_emit(
            tag=raw.tag,
            value=scaled_value,
            quality=raw.quality,
            ts=raw.ts,
            policy=policy,
            deadband=deadband,
        )

        if not should_emit:
            return None

        # Build topic
        topic = (
            rule.topic
            if rule and rule.topic
            else build_topic(self.topic_prefix, raw.tag, default_line=self.default_line)
        )

        unit = rule.unit if rule else None

        return Sample(
            tag=raw.tag,
            value=scaled_value,
            quality=raw.quality,
            ts=raw.ts,
            gw=self.gw,
            topic=topic,
            unit=unit,
        )
