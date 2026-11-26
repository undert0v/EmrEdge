"""Unit tests for MqttPublisher with QoS 1 and LWT status management."""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from edge_gateway.publish.publisher import MqttPublisher


@pytest.mark.asyncio
async def test_publisher_lifecycle_and_lwt() -> None:
    """Publisher connects with LWT, publishes online status, and publishes offline on close."""
    publisher = MqttPublisher(
        host="localhost",
        port=1883,
        gw="edge-01",
        topic_prefix="plant",
    )

    mock_client = MagicMock()
    mock_client.__aenter__ = AsyncMock(return_value=mock_client)
    mock_client.__aexit__ = AsyncMock(return_value=None)
    mock_client.publish = AsyncMock()

    with patch.object(publisher, "_create_client", return_value=mock_client):
        await publisher.connect()
        assert publisher.connected is True

        # Check online status publish on connect
        mock_client.publish.assert_any_call(
            "plant/_status/edge-01",
            payload=b"online",
            qos=1,
            retain=True,
        )

        # Publish a sample message
        await publisher.publish("plant/line1/filler/temp", '{"v":25.4}')
        mock_client.publish.assert_any_call(
            topic="plant/line1/filler/temp",
            payload=b'{"v":25.4}',
            qos=1,
        )

        # Close publisher
        await publisher.close()
        assert publisher.connected is False

        # Check offline status publish on close
        mock_client.publish.assert_any_call(
            "plant/_status/edge-01",
            payload=b"offline",
            qos=1,
            retain=True,
        )


@pytest.mark.asyncio
async def test_publish_not_connected_raises() -> None:
    publisher = MqttPublisher(gw="edge-01")
    with pytest.raises(ConnectionError, match="not connected"):
        await publisher.publish("topic", "payload")
