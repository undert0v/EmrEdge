"""Unit tests for the Modbus TCP driver - Scenarios U1 and U2.

Complies with Section 3.3 and Section 8 of the Edge Gateway technical specification:
- U1: plan_reads merging (gap <= max_gap, 125 registers limit, 2000 coils limit)
- U2: struct-based decoding (negative int16, int32, uint32, float32, word_order)
- ModbusTcpDriver behavior (dynamic unit_id parameter, exception response, ConnectionLost)
"""

from __future__ import annotations

import math
from unittest.mock import AsyncMock, MagicMock

import pytest

from edge_gateway.drivers.base import ConnectionLost, Quality, TagSpec
from edge_gateway.drivers.modbus import (
    ModbusTcpDriver,
    decode_value,
    detect_unit_param,
    plan_reads,
)


def make_tag(
    name: str,
    area: str = "holding",
    offset: int = 0,
    dtype: str = "int16",
    poll_ms: int = 500,
) -> TagSpec:
    return TagSpec(
        name=name,
        source="modbus_src",
        address={"type": area, "offset": offset},
        dtype=dtype,
        poll_ms=poll_ms,
    )


# ===========================================================================
# Scenario U1: plan_reads register merging & limits
# ===========================================================================


def test_u1_plan_reads_merges_within_max_gap() -> None:
    """Tags with gap <= max_gap (default 4) must be merged into a single block."""
    # offset 0 (width 1), offset 4 (gap = 3 <= 4) -> single block 0..5 (count=5)
    t1 = make_tag("t1", area="holding", offset=0, dtype="int16")
    t2 = make_tag("t2", area="holding", offset=4, dtype="int16")

    blocks = plan_reads([t2, t1], max_gap=4)
    assert len(blocks) == 1
    assert blocks[0].area == "holding"
    assert blocks[0].start_offset == 0
    assert blocks[0].count == 5
    assert blocks[0].tags == [t1, t2]


def test_u1_plan_reads_splits_when_gap_exceeds_max_gap() -> None:
    """Tags with gap > max_gap must be split into separate blocks."""
    # offset 0 (width 1), offset 6 (gap = 5 > 4) -> two blocks
    t1 = make_tag("t1", area="holding", offset=0, dtype="int16")
    t2 = make_tag("t2", area="holding", offset=6, dtype="int16")

    blocks = plan_reads([t1, t2], max_gap=4)
    assert len(blocks) == 2
    assert blocks[0].start_offset == 0
    assert blocks[0].count == 1
    assert blocks[1].start_offset == 6
    assert blocks[1].count == 1


def test_u1_plan_reads_separates_memory_areas() -> None:
    """Coils and holding registers must never be in the same block."""
    t_coil = make_tag("coil1", area="coil", offset=0, dtype="bool")
    t_holding = make_tag("holding1", area="holding", offset=0, dtype="int16")

    blocks = plan_reads([t_coil, t_holding])
    assert len(blocks) == 2
    areas = {b.area for b in blocks}
    assert areas == {"coil", "holding"}


def test_u1_plan_reads_enforces_125_register_limit() -> None:
    """Holding register request cannot exceed 125 registers."""
    # 126 contiguous tags (gap=0 <= 4): 0..124 (125 registers) and 125 (1 register)
    tags = [make_tag(f"t_{i}", area="holding", offset=i, dtype="int16") for i in range(126)]

    blocks = plan_reads(tags, max_gap=4)
    assert len(blocks) == 2
    assert blocks[0].start_offset == 0
    assert blocks[0].count == 125
    assert len(blocks[0].tags) == 125
    assert blocks[1].start_offset == 125
    assert blocks[1].count == 1
    assert len(blocks[1].tags) == 1


def test_u1_plan_reads_enforces_2000_coils_limit() -> None:
    """Coil request cannot exceed 2000 coils."""
    # 2001 contiguous coils (gap=0 <= 4): 0..1999 (2000 coils) and 2000 (1 coil)
    tags = [make_tag(f"c_{i}", area="coil", offset=i, dtype="bool") for i in range(2001)]

    blocks = plan_reads(tags, max_gap=4)
    assert len(blocks) == 2
    assert blocks[0].start_offset == 0
    assert blocks[0].count == 2000
    assert len(blocks[0].tags) == 2000
    assert blocks[1].start_offset == 2000
    assert blocks[1].count == 1
    assert len(blocks[1].tags) == 1


# ===========================================================================
# Scenario U2: struct-based decoding
# ===========================================================================


def test_u2_decode_negative_int16() -> None:
    """Signed 16-bit decode with two's complement."""
    # 0xFB2E in 16-bit uint is 64302, which is -1234 as signed int16
    val = decode_value([64302], dtype="int16")
    assert val == -1234


def test_u2_decode_uint16() -> None:
    val = decode_value([50000], dtype="uint16")
    assert val == 50000


def test_u2_decode_int32_negative_and_positive() -> None:
    """Signed 32-bit decode across two 16-bit registers."""
    # Positive: 100000 -> 0x000186A0 -> r0=1, r1=34464
    assert decode_value([1, 34464], dtype="int32", word_order="big") == 100000
    # Negative: -100000 -> 0xFFFE7960 -> r0=65534, r1=31072
    assert decode_value([65534, 31072], dtype="int32", word_order="big") == -100000


def test_u2_decode_uint32() -> None:
    # 3_000_000_000 -> 0xB2D05E00 -> r0=45776, r1=24064
    assert decode_value([45776, 24064], dtype="uint32", word_order="big") == 3_000_000_000


def test_u2_decode_float32() -> None:
    """IEEE-754 float32 value: 72.4 -> 0x4290CCCD -> r0=17040, r1=52429."""
    val = decode_value([17040, 52429], dtype="float32", word_order="big")
    assert math.isclose(val, 72.4, rel_tol=1e-5)


def test_u2_decode_word_order_big_vs_little() -> None:
    """Word order switches high register and low register positions."""
    # 72.4 with big: [high=17040, low=52429]
    val_big = decode_value([17040, 52429], dtype="float32", word_order="big")
    # 72.4 with little: [low=52429, high=17040]
    val_little = decode_value([52429, 17040], dtype="float32", word_order="little")

    assert math.isclose(val_big, 72.4, rel_tol=1e-5)
    assert math.isclose(val_little, 72.4, rel_tol=1e-5)


# ===========================================================================
# ModbusTcpDriver unit tests (Signature, Exceptions, ConnectionLost)
# ===========================================================================


def test_detect_unit_param_matches_signature() -> None:
    """inspect.signature detects device_id, slave, or unit."""

    def dummy_func_device_id(address: int, *, count: int = 1, device_id: int = 1) -> None:
        pass

    def dummy_func_slave(address: int, *, count: int = 1, slave: int = 1) -> None:
        pass

    assert detect_unit_param(dummy_func_device_id) == "device_id"
    assert detect_unit_param(dummy_func_slave) == "slave"


@pytest.mark.asyncio
async def test_driver_exception_response_yields_bad_sample_without_disconnect() -> None:
    """Cihazın istisna yanıtı (illegal address gibi) bağlantı hatası değildir: BAD örnek döner."""
    driver = ModbusTcpDriver("test_src", host="localhost", port=502, unit_id=1)

    mock_client = MagicMock()
    mock_client.connected = True

    # Exception response (e.g. Illegal Address)
    err_resp = MagicMock()
    err_resp.isError.return_value = True
    err_resp.__str__.return_value = "Modbus Error: [Exception Response] Illegal Address"  # type: ignore[attr-defined]

    mock_client.read_holding_registers = AsyncMock(return_value=err_resp)
    driver._client = mock_client

    tag = make_tag("illegal_tag", area="holding", offset=999)
    samples = await driver.read([tag])

    assert len(samples) == 1
    assert samples[0].quality == Quality.BAD
    assert samples[0].value is None
    assert "Illegal Address" in (samples[0].error or "")
    # Connection should still be considered active
    assert driver.connected is True


@pytest.mark.asyncio
async def test_driver_transport_error_raises_connection_lost() -> None:
    """Transport düzeyindeki hata ConnectionLost fırlatır."""
    driver = ModbusTcpDriver("test_src", host="localhost", port=502, unit_id=1)

    mock_client = MagicMock()
    mock_client.connected = True
    mock_client.read_holding_registers = AsyncMock(side_effect=OSError("Connection refused"))
    driver._client = mock_client

    tag = make_tag("temp", area="holding", offset=10)
    with pytest.raises(ConnectionLost, match="Connection refused"):
        await driver.read([tag])
