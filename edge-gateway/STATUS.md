# Project Status

The gateway runtime connects Modbus TCP and OPC UA to MQTT through the normalization pipeline and durable SQLite outbox. Compose defines OpenPLC, the standalone OPC UA simulator, authenticated Mosquitto and a gateway with persistent storage.

| Phase | Status |
|---|---|
| F0–F3 | Runtime settings, polling, Modbus driver and local protocol tests are in place. The OpenPLC Compose image built and ran the checked-in PLC program. |
| F4–F6 | The runtime publishes samples with the outbox sequence, tracks broker and source recovery, and serves health and Prometheus endpoints. Verified against authenticated Mosquitto in Compose. |
| F7 | OPC UA polling, quality mapping, stable simulator NodeIds and source timestamps are implemented. Subscription design is documented. |
| F8 | K1–K4 have reproducible tests. See [measured results](docs/chaos-results.md) for the environment and limits of each result. |
| F9 | The English README includes a [demo GIF](docs/demo.gif) recorded from the running stack, an architecture diagram, and a measured portfolio summary. The Compose smoke test passed on Docker Desktop for Windows on 26 November 2026. |

The acceptance test observed GOOD MQTT samples for the OpenPLC counter and temperature and the OPC UA boiler cycle counter. The health endpoint reported both sources and Mosquitto connected. [Compose acceptance test](tests/integration/test_compose.py)

Local Linux verification on 26 November 2026 passed Ruff, formatting, strict mypy and 96 tests on each Python version. Coverage reached 89.64% on Python 3.11 and 89.83% on Python 3.12. The full Compose acceptance test passed separately against the running Docker Desktop stack.

The root GitHub Actions workflow runs lint, formatting, strict types, protocol and chaos tests, and a coverage gate. A separate job builds the demo stack and verifies that both sources publish to Mosquitto.
