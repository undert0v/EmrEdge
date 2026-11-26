"""Check the shipped Compose stack through its public MQTT and health endpoints."""

from __future__ import annotations

import asyncio
import json
import os
from urllib.request import urlopen

import pytest
from aiomqtt import Client, MqttError

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.getenv("RUN_COMPOSE_TESTS") != "1", reason="Requires the demo stack"),
]


def test_compose_publishes_both_protocols() -> None:
    async def scenario() -> None:
        async with asyncio.timeout(180):
            while True:
                try:
                    async with Client(
                        "127.0.0.1", username="gateway", password=os.environ["MQTT_PASSWORD"]
                    ) as client:
                        await client.subscribe("plant/line1/#", qos=1)
                        expected = {
                            "plant/line1/filler/counter",
                            "plant/line1/filler/temperature",
                            "plant/line1/boiler/cycle_count",
                        }
                        samples = {}
                        async for message in client.messages:
                            topic = str(message.topic)
                            sample = json.loads(message.payload)
                            if topic in expected and sample["q"] == "GOOD":
                                samples[topic] = sample
                            if (
                                expected == samples.keys()
                                and samples["plant/line1/filler/counter"]["v"] > 0
                            ):
                                break
                    break
                except MqttError:
                    await asyncio.sleep(0.5)

        assert 15 <= samples["plant/line1/filler/temperature"]["v"] <= 35
        assert samples["plant/line1/boiler/cycle_count"]["v"] > 0
        assert len({sample["seq"] for sample in samples.values()}) == len(expected)

    with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
        runner.run(scenario())
    with urlopen("http://127.0.0.1:9100/health", timeout=5) as response:
        assert json.load(response)["status"] == "healthy"
