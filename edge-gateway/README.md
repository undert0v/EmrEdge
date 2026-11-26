# Edge Gateway

An asyncio gateway that reads Modbus TCP and OPC UA, normalizes tag values and quality, and publishes MQTT QoS 1 through a durable SQLite outbox. The demo uses OpenPLC, an asyncua boiler simulator, and Mosquitto.

## Live demo

![Live gateway health and MQTT telemetry from OpenPLC and the OPC UA boiler simulator](docs/demo.gif)

The recording shows real MQTT values and sequence numbers alongside the gateway's health and outbox status from a running Compose stack.

## Quick start

Run the following from `edge-gateway/` with Docker and the Compose plugin. The first build compiles OpenPLC from its pinned upstream source.

```sh
test -f .env || printf 'MQTT_PASSWORD=%s\n' "$(openssl rand -hex 16)" > .env
docker compose up --build -d
docker compose exec -T mosquitto sh -ec 'mosquitto_sub -u gateway -P "$MQTT_PASSWORD" -q 1 -v -t "plant/line1/#" -C 12 -W 180'
```

In PowerShell, use this first command, then run the same Compose commands.

```powershell
if (-not (Test-Path .env)) { "MQTT_PASSWORD=$([guid]::NewGuid().ToString('N'))" | Set-Content -Encoding ASCII .env }
```

The subscriber prints topics such as `plant/line1/filler/temperature` and `plant/line1/boiler/cycle_count`. For source and broker status, query `http://localhost:9100/health`. Prometheus metrics are available at `http://localhost:9100/metrics`. Use `docker compose down` to stop the lab and retain the SQLite volume.

## Architecture

```mermaid
flowchart LR
    PLC[OpenPLC] --> Poll[Source supervisors]
    UA[OPC UA boiler simulator] --> Poll
    Poll --> Normalize[Normalize and apply tag rules]
    Normalize --> SQLite[(SQLite WAL outbox)]
    SQLite --> Relay[MQTT QoS 1 relay]
    Relay --> MQTT[Mosquitto]
    MQTT -. PUBACK .-> Relay
    Poll -.-> Health[Health and metrics]
    SQLite -.-> Health
    Relay -.-> Health
```

Define sources and tag rules in [tags.yml](tags.yml). Source-specific YAML settings override the default endpoints in [.env.example](.env.example). Tag rules support scaling, deadband, periodic/on-change emission and event priority. MQTT samples carry the value, quality, UTC timestamp, gateway ID and committed outbox sequence.

```json
{"v":24.5,"q":"GOOD","ts":"2026-11-25T09:30:00.250Z","gw":"edge-gateway-01","seq":42}
```

## Delivery and limits

- The relay publishes committed rows and deletes each after its QoS 1 PUBACK. A crash after the broker accepts a message can cause a duplicate. Consumers can deduplicate using `(gw, seq)`.
- The relay selects events and quality transitions first, then telemetry, with ascending sequence within each priority. Events can overtake older telemetry. The retained status topic is `plant/_status/{gw}`.
- The flush interval defaults to 100 ms. A forced process stop can lose samples still in memory. Slow I/O or event-loop stalls can extend the interval. SQLite defaults to WAL with `NORMAL` synchronization. Set `OUTBOX_SYNCHRONOUS=FULL` when the deployment requires stronger durability across power loss.
- The default outbox limits are 100,000 rows, 500 million bytes of live SQLite pages and 24 hours of retention. Capacity pressure removes the oldest telemetry first. Events can expire or be dropped when they alone exceed capacity. The byte budget excludes WAL and reusable free pages, so provision filesystem space for both.
- The Compose lab exposes MQTT and HTTP on loopback and uses local credentials. Modbus and OPC UA are on the private Compose network. OPC UA uses polling and the simulator uses no transport security.

## Verification

Install the development extras and put Mosquitto on `PATH` for the real-broker tests. On Windows, `MOSQUITTO_EXE` can point to the executable.

```sh
python -m pip install -e '.[dev,modbus,opcua,mqtt]'
python -m pytest -s -rs --cov=edge_gateway --cov-fail-under=80
ruff check .
ruff format --check .
mypy
```

See the [chaos measurements](docs/chaos-results.md), the [Modbus address map](docs/modbus-map.md), and the [architecture details](docs/architecture.md).

With the stack running, `vhs docs/demo.tape` records a terminal demo to `docs/demo-terminal.gif`. The tape expects a Bash-compatible shell and the VHS recorder.

## Portfolio summary

Built a Python edge gateway for Modbus TCP and OPC UA with a SQLite WAL outbox and MQTT QoS 1. Verified delivery of 60 queued telemetry messages in sequence after a 60-second Mosquitto outage, with zero loss in that test.
