"""MQTT Publisher using aiomqtt with QoS 1 and retained status LWT.

Complies with Section 4 of the Edge Gateway technical specification:
- Topic schema: plant/{line}/{machine}/{tag}
- Status topic: plant/_status/{gw} (retained, LWT with offline payload)
- QoS 1 publish confirmation (waiting for PUBACK)
"""

from __future__ import annotations

import asyncio
import contextlib
import logging

from aiomqtt import Client, MqttError, Will

from edge_gateway.drivers.scheduler import backoff_delays
from edge_gateway.metrics.prometheus import GatewayMetrics

log = logging.getLogger(__name__)


class MqttPublisher:
    """Asynchronous MQTT publisher with Last Will and Testament (LWT) and QoS 1."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 1883,
        gw: str = "edge-01",
        topic_prefix: str = "plant",
        username: str | None = None,
        password: str | None = None,
        client_id: str | None = None,
    ) -> None:
        self.host = host
        self.port = port
        self.gw = gw
        self.topic_prefix = topic_prefix.strip("/")
        self.username = username or None
        self.password = password or None
        self.client_id = client_id or f"gw-{gw}"

        self.status_topic = f"{self.topic_prefix}/_status/{self.gw}"
        self._client: Client | None = None
        self._connected = False

    @property
    def connected(self) -> bool:
        return self._connected

    def _create_client(self) -> Client:
        lwt_will = Will(
            topic=self.status_topic,
            payload=b"offline",
            qos=1,
            retain=True,
        )
        return Client(
            hostname=self.host,
            port=self.port,
            username=self.username,
            password=self.password,
            identifier=self.client_id,
            will=lwt_will,
            timeout=5,
        )

    async def connect(self) -> None:
        """Connect to broker and publish retained 'online' status."""
        if self._connected and self._client is not None:
            return

        client = self._create_client()
        await client.__aenter__()
        try:
            await client.publish(self.status_topic, payload=b"online", qos=1, retain=True)
        except (Exception, asyncio.CancelledError):
            with contextlib.suppress(MqttError):
                await client.__aexit__(None, None, None)
            raise
        self._client = client
        self._connected = True
        log.info("Connected to MQTT broker at %s:%d", self.host, self.port)

    async def maintain_connection(self, metrics: GatewayMetrics) -> None:
        """Reconnect independently of outbox traffic, including while the queue is empty."""
        delays = backoff_delays()
        try:
            while True:
                try:
                    await self.connect()
                    delays = backoff_delays()
                    client = self._client
                    assert client is not None
                    # With no subscriptions, the iterator waits for a disconnect.
                    async for _ in client.messages:
                        pass
                except (MqttError, OSError) as exc:
                    self._connected = False
                    client, self._client = self._client, None
                    if client is not None:
                        with contextlib.suppress(MqttError):
                            await client.__aexit__(None, None, None)
                    log.warning("MQTT connection unavailable: %s", exc)
                    await asyncio.sleep(next(delays))
                    metrics.record_reconnect("broker")
        finally:
            await self.close()

    async def close(self) -> None:
        """Gracefully publish 'offline' status and close MQTT connection."""
        client, self._client = self._client, None
        connected, self._connected = self._connected, False
        if client is not None and connected:
            with contextlib.suppress(Exception):
                # Publish clean offline status before disconnecting
                await client.publish(
                    self.status_topic,
                    payload=b"offline",
                    qos=1,
                    retain=True,
                )

            with contextlib.suppress(Exception):
                await client.__aexit__(None, None, None)

    async def publish(self, topic: str, payload: str, qos: int = 1) -> None:
        """Publish message with QoS 1 and wait for broker PUBACK."""
        if not self._connected or self._client is None:
            raise ConnectionError("MqttPublisher is not connected to broker")

        await self._client.publish(
            topic=topic,
            payload=payload.encode("utf-8"),
            qos=qos,
        )
