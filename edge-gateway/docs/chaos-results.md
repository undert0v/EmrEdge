# Chaos test results

Local measurements were taken on 25 November 2026 with Python 3.14 on Windows and Eclipse Mosquitto 2.0.22. Recovery timings are observations from one run and vary with reconnect jitter and scheduling.

| Scenario | Test setup | Loss and sequence | Recovery or pending write |
|---|---|---|---|
| K1 · Broker offline | Stopped a real Mosquitto process for at least 60 s and queued one telemetry sample each second | 60/60 received. Zero missing or reordered sequences. | 0.259 s from broker readiness to an empty outbox in the measured run. |
| K2 · PLC link down | Stopped and restarted a real pymodbus TCP test server | The tag emitted BAD once during the outage, then GOOD with the original value on recovery. | 0.372 s from server restart to GOOD. |
| K3 · Gateway forced exit | Killed the running gateway while Mosquitto was offline, then restarted it against the same WAL database | All 3 previously committed rows were received in order after restart. Zero committed loss. | 1.134 s from gateway relaunch through replay and acknowledgement. |
| K3 · Pending batch | Committed 10 rows, enqueued one more, then immediately forced the writer process to exit | All 10 committed rows survived. The one in-memory row was lost. | The buffered sample was 0.003 ms old immediately before the termination call. This is a measured sample, with a configured 100 ms flush interval. |
| K4 · Outbox capacity | Crossed a 1 MiB live SQLite page budget with three 500 kB telemetry rows and one event | Dropped the oldest telemetry row and kept the event and remaining telemetry. The drop metric increased by one. | Pruned in the write transaction. |

Run from the gateway directory with Mosquitto on `PATH` or `MOSQUITTO_EXE` pointing to its executable. The K3 tests use SIGKILL on POSIX and forced process termination on Windows.

```sh
python -m pytest -s -rs -m chaos
```

The OpenPLC and authenticated Mosquitto Compose smoke check runs separately. The local Windows run used pymodbus for the field-side Modbus server and the repository's standalone OPC UA simulator. K4 exercises the application's quota policy. Physical filesystem exhaustion and power loss are outside these measurements.
