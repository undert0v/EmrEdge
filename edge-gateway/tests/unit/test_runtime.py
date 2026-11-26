"""Runtime configuration and end-to-end pipeline wiring, with controlled I/O."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest

from edge_gateway.config import Settings, load_gateway_config
from edge_gateway.drivers.fake import FakeDriver
from edge_gateway.main import main, run_gateway


def write_tags(path: Path, overrides: str = "") -> Path:
    path.write_text(
        """
sources:
  - id: plc
    type: modbus_tcp
  - id: boiler
    type: opcua
tags:
  - {name: filler.counter, source: plc, address: {offset: 0}, dtype: uint16}
  - {name: boiler.running, source: boiler, address: "ns=2;s=running", dtype: bool, event: true}
"""
        + overrides,
        encoding="utf-8",
    )
    return path


@pytest.mark.parametrize(
    "tag",
    [
        "{name: extra, source: missing, address: {}, dtype: bool}",
        "{name: extra, source: plc, address: {}, dtype: unknown}",
        "{name: extra, source: plc, address: {}, dtype: bool, emit: unknown}",
        "{name: filler.counter, source: plc, address: {}, dtype: bool}",
    ],
)
def test_configuration_rejects_invalid_tags(tmp_path: Path, tag: str) -> None:
    path = write_tags(tmp_path / "tags.yaml", f"  - {tag}\n")
    with pytest.raises(ValueError, match="validation error"):
        load_gateway_config(path)


def test_cli_reports_invalid_configuration(tmp_path: Path, monkeypatch, caplog) -> None:
    path = write_tags(tmp_path / "tags.yaml", "  - {name: incomplete}\n")
    monkeypatch.setenv("TAGS_FILE", str(path))
    with pytest.raises(SystemExit) as failure:
        main()
    assert failure.value.code == 1
    assert "validation error" in caplog.text


@pytest.mark.asyncio
async def test_gateway_pipeline_publishes_database_sequence(tmp_path: Path, monkeypatch) -> None:
    from edge_gateway import main

    settings = Settings(
        _env_file=None,
        health_port=0,
        metrics_port=0,
        outbox_db_path=tmp_path / "gateway.db",
        outbox_commit_ms=10,
    )
    config = load_gateway_config(write_tags(tmp_path / "tags.yaml"))
    stop = asyncio.Event()
    sent: list[tuple[str, dict, int]] = []

    class Publisher:
        connected = True

        def __init__(self, **kwargs) -> None:
            pass

        async def maintain_connection(self, metrics) -> None:
            await asyncio.Event().wait()

        async def publish(self, topic: str, payload: str, qos: int) -> None:
            sent.append((topic, json.loads(payload), qos))
            if len(sent) == 2:
                stop.set()

    assert main._make_driver(config.sources[0], settings).source_id == "plc"
    assert main._make_driver(config.sources[1], settings).source_id == "boiler"
    monkeypatch.setattr(main, "MqttPublisher", Publisher)
    monkeypatch.setattr(main, "_make_driver", lambda source, _: FakeDriver(source.id))
    await asyncio.wait_for(run_gateway(settings, config, stop), timeout=3)

    assert [topic for topic, _, _ in sent] == [
        "plant/line1/boiler/running",
        "plant/line1/filler/counter",
    ]
    assert {payload["seq"] for _, payload, _ in sent} == {1, 2}
    assert all(qos == 1 for _, _, qos in sent)
    assert all(payload["q"] == "GOOD" for _, payload, _ in sent)
    assert all(payload["gw"] == settings.mqtt_client_id for _, payload, _ in sent)
