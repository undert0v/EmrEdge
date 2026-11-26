"""Emit policy evaluation and tracking for data normalization.

Supported policies (spec section 4):
- on_change: emit whenever the value changes (taking deadband into account) or quality changes.
- every_Ns: emit periodically every N seconds (e.g. every_10s, every_60s).
- on_change_or_every_Ns: emit on value change (respecting deadband) OR if N seconds have elapsed.
"""

from __future__ import annotations

import dataclasses
import re
from datetime import datetime
from enum import StrEnum
from typing import Any

from edge_gateway.drivers.base import Quality


class EmitPolicyKind(StrEnum):
    ON_CHANGE = "on_change"
    EVERY_N_SECONDS = "every_Ns"
    ON_CHANGE_OR_EVERY_N_SECONDS = "on_change_or_every_Ns"


@dataclasses.dataclass(frozen=True)
class EmitPolicy:
    kind: EmitPolicyKind
    interval_seconds: float | None = None


_EVERY_RE = re.compile(r"^every_(\d+)s$")
_ON_CHANGE_OR_EVERY_RE = re.compile(r"^on_change_or_every_(\d+)s$")


def parse_emit_policy(policy_str: str) -> EmitPolicy:
    """Parse an emit policy string (e.g. 'on_change', 'every_10s', 'on_change_or_every_60s')."""
    policy_str = policy_str.strip()

    if policy_str == "on_change":
        return EmitPolicy(kind=EmitPolicyKind.ON_CHANGE)

    match_every = _EVERY_RE.match(policy_str)
    if match_every:
        seconds = float(match_every.group(1))
        return EmitPolicy(kind=EmitPolicyKind.EVERY_N_SECONDS, interval_seconds=seconds)

    match_change_or_every = _ON_CHANGE_OR_EVERY_RE.match(policy_str)
    if match_change_or_every:
        seconds = float(match_change_or_every.group(1))
        return EmitPolicy(
            kind=EmitPolicyKind.ON_CHANGE_OR_EVERY_N_SECONDS,
            interval_seconds=seconds,
        )

    raise ValueError(
        f"Invalid emit policy {policy_str!r}. Expected 'on_change', "
        f"'every_Ns' (e.g. every_10s), or 'on_change_or_every_Ns' (e.g. on_change_or_every_60s)."
    )


@dataclasses.dataclass
class TagState:
    last_value: Any = None
    last_quality: Quality | None = None
    last_emitted_ts: datetime | None = None


class EmitTracker:
    """Tracks state per tag to decide whether incoming samples qualify for emission."""

    def __init__(self) -> None:
        self._states: dict[str, TagState] = {}

    def should_emit(
        self,
        tag: str,
        value: Any,
        quality: Quality,
        ts: datetime,
        policy: EmitPolicy,
        deadband: float | None = None,
    ) -> bool:
        """Determine whether the sample should be emitted under the given policy and deadband."""
        state = self._states.get(tag)

        # First sample for this tag is always emitted
        if state is None or state.last_emitted_ts is None:
            self._states[tag] = TagState(
                last_value=value,
                last_quality=quality,
                last_emitted_ts=ts,
            )
            return True

        # Any change in data quality (e.g. GOOD -> BAD or BAD -> GOOD) forces emission
        if state.last_quality != quality:
            self._update(state, value, quality, ts)
            return True

        # Check value change with deadband
        value_changed = self._has_value_changed(state.last_value, value, deadband)

        # Evaluate by policy kind
        if policy.kind == EmitPolicyKind.ON_CHANGE:
            if value_changed:
                self._update(state, value, quality, ts)
                return True
            return False

        if policy.kind == EmitPolicyKind.EVERY_N_SECONDS:
            interval = policy.interval_seconds or 0.0
            elapsed = (ts - state.last_emitted_ts).total_seconds()
            if elapsed >= interval:
                self._update(state, value, quality, ts)
                return True
            return False

        if policy.kind == EmitPolicyKind.ON_CHANGE_OR_EVERY_N_SECONDS:
            interval = policy.interval_seconds or 0.0
            elapsed = (ts - state.last_emitted_ts).total_seconds()
            if value_changed or elapsed >= interval:
                self._update(state, value, quality, ts)
                return True
            return False

        return False

    @staticmethod
    def _update(state: TagState, value: Any, quality: Quality, ts: datetime) -> None:
        state.last_value = value
        state.last_quality = quality
        state.last_emitted_ts = ts

    @staticmethod
    def _has_value_changed(prev: Any, curr: Any, deadband: float | None) -> bool:
        if prev is None or curr is None:
            return bool(prev != curr)

        # Numeric deadband comparison
        if isinstance(prev, (int, float)) and isinstance(curr, (int, float)):
            if deadband is not None and deadband > 0:
                return abs(float(curr) - float(prev)) >= deadband
            return float(curr) != float(prev)

        # Direct equality comparison for non-numeric (bool, str, etc.)
        return bool(prev != curr)
