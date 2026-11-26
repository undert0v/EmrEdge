"""OPC UA driver with polling (read_data_value) and asyncua integration.

Complies with Section 3.1 and 3.4 of the Edge Gateway technical specification:
1. Implements Driver(ABC) contract: connected property, connect(), close(), and read().
2. Uses read_data_value() on nodes to retrieve DataValue objects.
3. Translates StatusCode to Quality (GOOD, STALE, BAD).
4. Preserves and normalizes source_ts (ensuring timezone-aware UTC datetime).
5. Single tag errors (e.g. BadNodeIdUnknown, BadTypeMismatch, invalid address) return
   BAD samples without disconnecting or dropping other tags.
6. Transport and link-level failures (connection dropped, timeout, network error) raise
   ConnectionLost.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

from asyncua import ua
from asyncua.client.client import Client
from asyncua.ua.uaerrors import UaError, UaStatusCodeError
from asyncua.ua.uatypes import NodeId, StatusCode, UInt32

from edge_gateway.drivers.base import (
    ConnectionLost,
    Driver,
    Quality,
    RawSample,
    TagSpec,
)

logger = logging.getLogger(__name__)

# Transport-level error exceptions that indicate a broken connection
TRANSPORT_ERRORS = (
    ConnectionError,
    ConnectionRefusedError,
    ConnectionResetError,
    BrokenPipeError,
    OSError,
    asyncio.TimeoutError,
    ua.uaerrors.BadConnectionClosed,
    ua.uaerrors.BadServerNotConnected,
    ua.uaerrors.BadCommunicationError,
    ua.uaerrors.BadSessionClosed,
    ua.uaerrors.BadSessionIdInvalid,
    ua.uaerrors.BadSecureChannelClosed,
)


def status_code_to_quality(status_code: StatusCode) -> Quality:
    """Translate an OPC UA StatusCode into a gateway Quality enum."""
    if status_code.is_good():
        return Quality.GOOD
    if status_code.is_uncertain():
        return Quality.STALE
    return Quality.BAD


def resolve_node_id(address: dict[str, Any]) -> str | NodeId:
    """Parse tag address dictionary into an asyncua NodeId or node id string.

    Supported address formats:
    - ``{"node_id": "ns=2;s=Machine1.Temperature"}``
    - ``{"ns": 2, "s": "Machine1.Temperature"}``
    - ``{"ns": 2, "i": 1001}``
    """
    if "node_id" in address:
        val = address["node_id"]
        if not isinstance(val, str) or not val.strip():
            raise ValueError(f"Invalid node_id string in address: {address}")
        return val

    if "ns" in address:
        ns = int(address["ns"])
        if "s" in address:
            # asyncua uses custom scalar types for NodeId constructor
            return NodeId(str(address["s"]), ns)  # type: ignore[arg-type]
        if "i" in address:
            return NodeId(int(address["i"]), ns)  # type: ignore[arg-type]

    raise ValueError(f"Unrecognized OPC UA address format: {address}")


def cast_dtype(val: Any, dtype: str) -> Any:
    """Cast a raw OPC UA variant value to the declared TagSpec dtype."""
    if val is None:
        return None
    if dtype == "bool":
        return bool(val)
    if dtype in {"int16", "int32", "uint16", "uint32"}:
        return int(val)
    if dtype == "float32":
        return float(val)
    return val


class OpcUaDriver(Driver):
    """OPC UA driver polling variables via read_data_value()."""

    def __init__(
        self,
        source_id: str,
        url: str,
        timeout: float = 5.0,
    ) -> None:
        super().__init__(source_id)
        self.url = url
        self.timeout = timeout
        self._client: Client | None = None
        self._connected: bool = False

    @property
    def connected(self) -> bool:
        """True while the OPC UA client is actively connected."""
        return self._connected

    async def connect(self) -> None:
        """Establish connection to the OPC UA server (idempotent)."""
        if self._connected and self._client is not None:
            return

        try:
            client = Client(url=self.url, timeout=self.timeout)
            await client.connect()
            self._client = client
            self._connected = True
            logger.info("%s: Connected to OPC UA server at %s", self.source_id, self.url)
        except TRANSPORT_ERRORS as exc:
            self._connected = False
            self._client = None
            raise ConnectionLost(
                f"{self.source_id}: Transport error connecting to {self.url}: {exc}"
            ) from exc
        except Exception as exc:
            self._connected = False
            self._client = None
            raise ConnectionLost(
                f"{self.source_id}: Failed to connect to {self.url}: {exc}"
            ) from exc

    async def close(self) -> None:
        """Disconnect and release OPC UA client resources (idempotent)."""
        self._connected = False
        if self._client is not None:
            client = self._client
            self._client = None
            with contextlib.suppress(Exception):
                await client.disconnect()
            logger.info("%s: Disconnected from OPC UA server", self.source_id)

    async def read(self, tags: Sequence[TagSpec]) -> list[RawSample]:
        """Poll the specified tags using read_data_value().

        Single tag errors (bad status, bad node id, casting error) produce BAD
        samples while keeping the connection intact. Transport failures raise
        ConnectionLost.
        """
        if not self._connected or self._client is None:
            raise ConnectionLost(f"{self.source_id}: Not connected to OPC UA server")

        samples: list[RawSample] = []
        now = datetime.now(UTC)

        for tag in tags:
            try:
                node_id = resolve_node_id(tag.address)
                node = self._client.get_node(node_id)
                dv = await node.read_data_value()

                status_code = dv.StatusCode or StatusCode(UInt32(0))
                quality = status_code_to_quality(status_code)

                # Extract and normalize source timestamp
                src_ts: datetime | None = dv.SourceTimestamp or dv.ServerTimestamp
                if src_ts is not None and src_ts.tzinfo is None:
                    src_ts = src_ts.replace(tzinfo=UTC)

                if quality == Quality.GOOD:
                    raw_val = dv.Value.Value if dv.Value is not None else None
                    val = cast_dtype(raw_val, tag.dtype)
                    samples.append(
                        RawSample(
                            tag=tag.name,
                            value=val,
                            quality=Quality.GOOD,
                            ts=now,
                            source_ts=src_ts,
                        )
                    )
                elif quality == Quality.STALE:
                    raw_val = dv.Value.Value if dv.Value is not None else None
                    val = cast_dtype(raw_val, tag.dtype)
                    samples.append(
                        RawSample(
                            tag=tag.name,
                            value=val,
                            quality=Quality.STALE,
                            ts=now,
                            source_ts=src_ts,
                            error=str(status_code),
                        )
                    )
                else:
                    samples.append(
                        RawSample(
                            tag=tag.name,
                            value=None,
                            quality=Quality.BAD,
                            ts=now,
                            source_ts=src_ts,
                            error=str(status_code),
                        )
                    )

            except (ValueError, UaStatusCodeError, UaError) as tag_err:
                # Single-tag failure (e.g. invalid node ID, bad node, bad type)
                samples.append(
                    RawSample(
                        tag=tag.name,
                        value=None,
                        quality=Quality.BAD,
                        ts=now,
                        error=str(tag_err),
                    )
                )
            except TRANSPORT_ERRORS as net_err:
                self._connected = False
                raise ConnectionLost(
                    f"{self.source_id}: Transport error during OPC UA read ({net_err})"
                ) from net_err
            except Exception as exc:
                # Catch any unexpected transport or client crash
                self._connected = False
                raise ConnectionLost(f"{self.source_id}: Unexpected OPC UA error ({exc})") from exc

        return samples
