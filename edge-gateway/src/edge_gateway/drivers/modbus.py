"""Modbus TCP driver with register packing, struct decoding, and pymodbus integration.

Complies with Section 3.3 of the Edge Gateway technical specification:
1. plan_reads: tags are sorted by (area, offset). Gaps <= max_gap (default 4) are merged into
   a single read request. Upper limits: 125 registers (holding/input), 2000 coils/discretes.
2. Genişlikler (widths):
   - bool = 1 (coil: 1 bit)
   - int16, uint16 = 1 register
   - int32, uint32, float32 = 2 registers
3. struct-based decoding without depending on library conversion helpers. Supports
   both 'big' and 'little' word_order for 32-bit types.
4. Unit/device ID parameter name is detected dynamically at runtime using inspect.signature.
5. Device exception responses (e.g. Illegal Address) yield BAD samples for the affected tags
   without dropping the connection. Network/transport errors raise ConnectionLost.
"""

from __future__ import annotations

import contextlib
import dataclasses
import inspect
import struct
from collections import defaultdict
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from typing import Any

from edge_gateway.drivers.base import (
    ConnectionLost,
    Driver,
    Quality,
    RawSample,
    TagSpec,
)

# Width in 16-bit registers (or 1-bit coils) per dtype
WIDTH_MAP: dict[str, int] = {
    "bool": 1,
    "int16": 1,
    "uint16": 1,
    "int32": 2,
    "uint32": 2,
    "float32": 2,
}

MAX_REGISTERS_PER_REQUEST = 125
MAX_COILS_PER_REQUEST = 2000


# ---------------------------------------------------------------------------
# Data Structures
# ---------------------------------------------------------------------------


@dataclasses.dataclass(frozen=True)
class ModbusBlock:
    """A contiguous range of Modbus registers or coils to be requested in one read."""

    area: str  # 'coil', 'discrete', 'holding', 'input'
    start_offset: int
    count: int
    tags: list[TagSpec]


# ---------------------------------------------------------------------------
# Query Planning (plan_reads)
# ---------------------------------------------------------------------------


def plan_reads(tags: Sequence[TagSpec], max_gap: int = 4) -> list[ModbusBlock]:
    """Group and merge tag addresses into optimal Modbus read requests.

    - Tags are grouped by memory area (holding, coil, input, discrete).
    - In each area, tags are sorted by starting offset.
    - Adjacent tags with gap <= max_gap are merged into a single block, provided the total
      span does not exceed the protocol request limits (125 registers, 2000 coils).
    """
    if not tags:
        return []

    # 1. Group by memory area
    by_area: dict[str, list[TagSpec]] = defaultdict(list)
    for tag in tags:
        area = tag.address.get("type", "holding")
        by_area[area].append(tag)

    blocks: list[ModbusBlock] = []

    # 2. Plan blocks for each area independently
    for area, area_tags in by_area.items():
        limit = MAX_COILS_PER_REQUEST if area in {"coil", "discrete"} else MAX_REGISTERS_PER_REQUEST
        # Sort by offset
        sorted_tags = sorted(area_tags, key=lambda t: int(t.address.get("offset", 0)))

        current_start: int | None = None
        current_end: int | None = None
        current_tags: list[TagSpec] = []

        for tag in sorted_tags:
            offset = int(tag.address.get("offset", 0))
            width = WIDTH_MAP.get(tag.dtype, 1)
            tag_end = offset + width

            if current_start is None or current_end is None:
                current_start = offset
                current_end = tag_end
                current_tags = [tag]
                continue

            gap = offset - current_end
            new_span = tag_end - current_start

            if gap <= max_gap and new_span <= limit:
                # Merge into current block
                current_end = max(current_end, tag_end)
                current_tags.append(tag)
            else:
                # Seal current block and start a new one
                blocks.append(
                    ModbusBlock(
                        area=area,
                        start_offset=current_start,
                        count=current_end - current_start,
                        tags=current_tags,
                    )
                )
                current_start = offset
                current_end = tag_end
                current_tags = [tag]

        if current_start is not None and current_end is not None:
            blocks.append(
                ModbusBlock(
                    area=area,
                    start_offset=current_start,
                    count=current_end - current_start,
                    tags=current_tags,
                )
            )

    return blocks


# ---------------------------------------------------------------------------
# Value Decoding (struct)
# ---------------------------------------------------------------------------


def decode_value(registers: Sequence[int], dtype: str, word_order: str = "big") -> Any:
    """Decode raw Modbus register words into Python values using struct."""
    if dtype == "bool":
        return bool(registers[0])

    if dtype == "uint16":
        return registers[0] & 0xFFFF

    if dtype == "int16":
        # Two's complement signed 16-bit
        raw = registers[0] & 0xFFFF
        return struct.unpack(">h", struct.pack(">H", raw))[0]

    # 32-bit types require 2 registers
    if len(registers) < 2:
        raise ValueError(f"dtype {dtype} requires 2 registers, got {len(registers)}")

    r0, r1 = registers[0] & 0xFFFF, registers[1] & 0xFFFF
    # Word order determines which 16-bit register is the high word
    first_word, second_word = (r0, r1) if word_order == "big" else (r1, r0)
    packed_bytes = struct.pack(">2H", first_word, second_word)

    if dtype == "int32":
        return struct.unpack(">i", packed_bytes)[0]
    if dtype == "uint32":
        return struct.unpack(">I", packed_bytes)[0]
    if dtype == "float32":
        val = struct.unpack(">f", packed_bytes)[0]
        return round(val, 6)

    raise ValueError(f"Unsupported dtype: {dtype}")


# ---------------------------------------------------------------------------
# Modbus Client Parameter Detection
# ---------------------------------------------------------------------------


def detect_unit_param(func: Callable[..., Any]) -> str:
    """Inspect pymodbus method signature to detect the unit id parameter name.

    pymodbus versions varied between:
    - `device_id` (pymodbus 3.8+ / 3.16+)
    - `slave` (pymodbus 3.0–3.7)
    - `unit` (pymodbus 2.x)
    """
    sig = inspect.signature(func)
    for candidate in ("device_id", "slave", "unit"):
        if candidate in sig.parameters:
            return candidate
    return "slave"


# ---------------------------------------------------------------------------
# ModbusTcpDriver
# ---------------------------------------------------------------------------


class ModbusTcpDriver(Driver):
    """Asynchronous Modbus TCP protocol driver based on pymodbus."""

    def __init__(
        self,
        source_id: str,
        host: str = "127.0.0.1",
        port: int = 502,
        unit_id: int = 1,
        timeout: float = 5.0,
        word_order: str = "big",
        max_gap: int = 4,
    ) -> None:
        super().__init__(source_id)
        self.host = host
        self.port = port
        self.unit_id = unit_id
        self.timeout = timeout
        self.word_order = word_order
        self.max_gap = max_gap

        self._client: Any = None
        self._unit_param_cache: dict[str, str] = {}

    @property
    def connected(self) -> bool:
        if self._client is None:
            return False
        return bool(getattr(self._client, "connected", False))

    async def connect(self) -> None:
        """Establish Modbus TCP socket connection."""
        from pymodbus.client import AsyncModbusTcpClient

        if self._client is not None and self.connected:
            return

        self._client = AsyncModbusTcpClient(
            host=self.host,
            port=self.port,
            timeout=self.timeout,
            reconnect_delay=0,
            retries=0,
        )
        try:
            connected = await self._client.connect()
            if not connected:
                msg = f"{self.source_id}: failed to connect to {self.host}:{self.port}"
                raise ConnectionLost(msg)
        except Exception as exc:
            raise ConnectionLost(f"{self.source_id}: connection failed ({exc})") from exc

    async def close(self) -> None:
        """Close Modbus TCP connection."""
        if self._client is not None:
            with contextlib.suppress(Exception):
                self._client.close()
            self._client = None

    def _get_unit_param(self, method_name: str) -> str:
        if method_name not in self._unit_param_cache:
            method = getattr(self._client, method_name)
            self._unit_param_cache[method_name] = detect_unit_param(method)
        return self._unit_param_cache[method_name]

    async def read(self, tags: Sequence[TagSpec]) -> list[RawSample]:
        """Poll the given tags using optimized Modbus batch requests."""
        if not self.connected:
            raise ConnectionLost(f"{self.source_id}: Modbus client not connected")

        blocks = plan_reads(tags, max_gap=self.max_gap)
        samples: list[RawSample] = []
        now = datetime.now(UTC)

        for block in blocks:
            method_name, is_bit_area = self._resolve_method(block.area)
            unit_param = self._get_unit_param(method_name)
            call_kwargs = {
                "address": block.start_offset,
                "count": block.count,
                unit_param: self.unit_id,
            }

            method = getattr(self._client, method_name)
            try:
                response = await method(**call_kwargs)
            except Exception as exc:
                raise ConnectionLost(f"{self.source_id}: Modbus transport error ({exc})") from exc

            # Check for Modbus device error / exception response
            if response is None or getattr(response, "isError", lambda: False)():
                err_msg = str(response) if response is not None else "Empty response"
                for tag in block.tags:
                    samples.append(
                        RawSample(
                            tag=tag.name,
                            value=None,
                            quality=Quality.BAD,
                            ts=now,
                            error=err_msg,
                        )
                    )
                continue

            # Extract raw values
            raw_data: list[int] | list[bool] = []
            if is_bit_area:
                raw_data = getattr(response, "bits", [])[: block.count]
            else:
                raw_data = getattr(response, "registers", [])[: block.count]

            # Decode each tag from the block
            for tag in block.tags:
                tag_offset = int(tag.address.get("offset", 0))
                rel_offset = tag_offset - block.start_offset
                width = WIDTH_MAP.get(tag.dtype, 1)

                if is_bit_area:
                    if rel_offset < len(raw_data):
                        val = bool(raw_data[rel_offset])
                        samples.append(
                            RawSample(tag=tag.name, value=val, quality=Quality.GOOD, ts=now)
                        )
                    else:
                        samples.append(
                            RawSample(
                                tag=tag.name,
                                value=None,
                                quality=Quality.BAD,
                                ts=now,
                                error="Offset out of range",
                            )
                        )
                else:
                    reg_slice = raw_data[rel_offset : rel_offset + width]
                    try:
                        decoded = decode_value(reg_slice, tag.dtype, word_order=self.word_order)
                        samples.append(
                            RawSample(tag=tag.name, value=decoded, quality=Quality.GOOD, ts=now)
                        )
                    except Exception as dec_err:
                        samples.append(
                            RawSample(
                                tag=tag.name,
                                value=None,
                                quality=Quality.BAD,
                                ts=now,
                                error=f"Decode error: {dec_err}",
                            )
                        )

        return samples

    @staticmethod
    def _resolve_method(area: str) -> tuple[str, bool]:
        if area == "coil":
            return "read_coils", True
        if area == "discrete":
            return "read_discrete_inputs", True
        if area == "input":
            return "read_input_registers", False
        # Default: holding registers
        return "read_holding_registers", False
