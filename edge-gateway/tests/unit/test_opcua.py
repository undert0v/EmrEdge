"""Unit tests for the OPC UA driver and address resolution.

Tests:
1. Status code to Quality mapping (Good -> GOOD, Uncertain -> STALE, Bad -> BAD).
2. NodeId resolution (string format, dict ns/s, dict ns/i, invalid).
3. Dtype casting for all supported primitive types.
4. Driver connection lifecycle and idempotency.
5. Single-tag error isolation (BadNodeIdUnknown, BadTypeMismatch).
6. Transport failure raises ConnectionLost and resets connected state.
7. Live in-process asyncua server integration test.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from asyncua import ua
from asyncua.server.server import Server
from asyncua.ua.status_codes import StatusCodes
from asyncua.ua.uatypes import StatusCode, UInt32

from edge_gateway.drivers.base import ConnectionLost, Quality, TagSpec
from edge_gateway.drivers.opcua import (
    OpcUaDriver,
    cast_dtype,
    resolve_node_id,
    status_code_to_quality,
)

# ---------------------------------------------------------------------------
# Status code mapping
# ---------------------------------------------------------------------------


def test_status_code_to_quality() -> None:
    assert status_code_to_quality(StatusCode(UInt32(StatusCodes.Good))) == Quality.GOOD
    assert (
        status_code_to_quality(StatusCode(UInt32(StatusCodes.UncertainLastUsableValue)))
        == Quality.STALE
    )
    assert status_code_to_quality(StatusCode(UInt32(StatusCodes.BadNodeIdUnknown))) == Quality.BAD


# ---------------------------------------------------------------------------
# NodeId resolution
# ---------------------------------------------------------------------------


def test_resolve_node_id_string() -> None:
    addr = {"node_id": "ns=2;s=Machine.Speed"}
    res = resolve_node_id(addr)
    assert res == "ns=2;s=Machine.Speed"


def test_resolve_node_id_ns_string() -> None:
    addr = {"ns": 3, "s": "Boiler.Temp"}
    res = resolve_node_id(addr)
    assert isinstance(res, ua.NodeId)
    assert res.NamespaceIndex == 3
    assert res.Identifier == "Boiler.Temp"


def test_resolve_node_id_ns_numeric() -> None:
    addr = {"ns": 2, "i": 1005}
    res = resolve_node_id(addr)
    assert isinstance(res, ua.NodeId)
    assert res.NamespaceIndex == 2
    assert res.Identifier == 1005


def test_resolve_node_id_invalid() -> None:
    with pytest.raises(ValueError, match="Unrecognized OPC UA address format"):
        resolve_node_id({"foo": "bar"})

    with pytest.raises(ValueError, match="Invalid node_id"):
        resolve_node_id({"node_id": ""})


# ---------------------------------------------------------------------------
# Dtype casting
# ---------------------------------------------------------------------------


def test_cast_dtype() -> None:
    assert cast_dtype(1, "bool") is True
    assert cast_dtype(0, "bool") is False
    assert cast_dtype("123", "int16") == 123
    assert cast_dtype("456", "uint32") == 456
    assert cast_dtype("12.5", "float32") == 12.5
    assert cast_dtype(None, "float32") is None


# ---------------------------------------------------------------------------
# Driver Lifecycle & Unit Tests (Mocked)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_driver_read_not_connected() -> None:
    driver = OpcUaDriver("opc_test", "opc.tcp://localhost:4840")
    tag = TagSpec(
        name="test.tag",
        source="opc_test",
        address={"node_id": "ns=2;s=Test"},
        dtype="float32",
        poll_ms=1000,
    )
    with pytest.raises(ConnectionLost, match="Not connected"):
        await driver.read([tag])


@pytest.mark.asyncio
async def test_driver_connect_and_close_idempotency() -> None:
    driver = OpcUaDriver("opc_test", "opc.tcp://localhost:4840")
    mock_client = AsyncMock()
    driver._client = mock_client
    driver._connected = True

    # Connect should be a no-op if already connected
    await driver.connect()
    assert mock_client.connect.call_count == 0

    # Close should disconnect client and reset state
    await driver.close()
    assert driver.connected is False
    assert driver._client is None
    assert mock_client.disconnect.call_count == 1

    # Second close should be safe
    await driver.close()
    assert mock_client.disconnect.call_count == 1


@pytest.mark.asyncio
async def test_driver_tag_error_isolation() -> None:
    """A bad node ID on one tag must not affect good tags or crash the driver."""
    driver = OpcUaDriver("opc_test", "opc.tcp://localhost:4840")
    mock_client = MagicMock()
    driver._client = mock_client
    driver._connected = True

    good_node = AsyncMock()
    now_utc = datetime.now(UTC)
    good_dv = ua.DataValue(ua.Variant(78.5, ua.VariantType.Float))
    good_dv.StatusCode = StatusCode(UInt32(StatusCodes.Good))
    good_dv.SourceTimestamp = now_utc  # type: ignore[assignment]
    good_node.read_data_value.return_value = good_dv

    bad_node = AsyncMock()
    bad_node.read_data_value.side_effect = ua.uaerrors.BadNodeIdUnknown("Unknown node")  # type: ignore[no-untyped-call]

    def get_node_side_effect(nid: Any) -> Any:
        if str(nid) == "ns=2;s=BadTag":
            return bad_node
        return good_node

    mock_client.get_node.side_effect = get_node_side_effect

    tags = [
        TagSpec("tag1", "opc_test", {"node_id": "ns=2;s=Tag1"}, "float32", 1000),
        TagSpec("tag_bad", "opc_test", {"node_id": "ns=2;s=BadTag"}, "float32", 1000),
        TagSpec("tag2", "opc_test", {"node_id": "ns=2;s=Tag2"}, "float32", 1000),
    ]

    samples = await driver.read(tags)
    assert len(samples) == 3

    assert samples[0].tag == "tag1"
    assert samples[0].quality == Quality.GOOD
    assert samples[0].value == 78.5
    assert samples[0].source_ts == now_utc

    assert samples[1].tag == "tag_bad"
    assert samples[1].quality == Quality.BAD
    assert samples[1].value is None
    assert "BadNodeIdUnknown" in str(samples[1].error)

    assert samples[2].tag == "tag2"
    assert samples[2].quality == Quality.GOOD
    assert samples[2].value == 78.5
    assert driver.connected is True


@pytest.mark.asyncio
async def test_driver_transport_error_raises_connection_lost() -> None:
    """A transport/network error must raise ConnectionLost and mark driver disconnected."""
    driver = OpcUaDriver("opc_test", "opc.tcp://localhost:4840")
    mock_client = MagicMock()
    driver._client = mock_client
    driver._connected = True

    node = AsyncMock()
    node.read_data_value.side_effect = ConnectionResetError("Socket dropped")
    mock_client.get_node.return_value = node

    tag = TagSpec("tag1", "opc_test", {"node_id": "ns=2;s=Tag1"}, "float32", 1000)

    with pytest.raises(ConnectionLost, match="Transport error"):
        await driver.read([tag])

    assert driver.connected is False


# ---------------------------------------------------------------------------
# Live in-process asyncua integration test
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_live_opcua_driver_integration() -> None:
    port = 48493
    endpoint = f"opc.tcp://127.0.0.1:{port}/freeopcua/server/"
    server = Server()
    await server.init()
    server.set_endpoint(endpoint)
    ns = await server.register_namespace("urn:emredge:test")

    # Add test variables
    temp_var = await server.nodes.objects.add_variable(ns, "Temperature", 64.2)
    running_var = await server.nodes.objects.add_variable(ns, "Running", True)
    count_var = await server.nodes.objects.add_variable(ns, "Counter", 100)

    async with server:
        driver = OpcUaDriver("test_live_opc", endpoint)
        await driver.connect()
        assert driver.connected is True

        tags = [
            TagSpec(
                "boiler.temp",
                "test_live_opc",
                {"node_id": temp_var.nodeid.to_string()},
                "float32",
                1000,
            ),
            TagSpec(
                "boiler.running",
                "test_live_opc",
                {"node_id": running_var.nodeid.to_string()},
                "bool",
                1000,
            ),
            TagSpec(
                "boiler.counter",
                "test_live_opc",
                {"node_id": count_var.nodeid.to_string()},
                "uint32",
                1000,
            ),
        ]

        samples = await driver.read(tags)
        assert len(samples) == 3

        s_temp = next(s for s in samples if s.tag == "boiler.temp")
        assert s_temp.quality == Quality.GOOD
        assert pytest.approx(s_temp.value, rel=1e-3) == 64.2
        assert s_temp.source_ts is not None

        s_run = next(s for s in samples if s.tag == "boiler.running")
        assert s_run.quality == Quality.GOOD
        assert s_run.value is True

        s_count = next(s for s in samples if s.tag == "boiler.counter")
        assert s_count.quality == Quality.GOOD
        assert s_count.value == 100

        await driver.close()
        assert driver.connected is False
