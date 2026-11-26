# Runtime architecture

`python -m edge_gateway` validates settings and the YAML inventory. Each configured source gets its own driver and scheduler task. A tags-only inventory uses the default Modbus endpoint. The scheduler reads tag groups on monotonic deadlines, emits one BAD sample per tag at the start of an observed link outage, and retries with capped exponential jitter.

The normalizer applies scale, deadband and emission rules. Samples and their priority enter an in-memory queue, which is flushed in an atomic SQLite WAL transaction. SQLite assigns the sequence number. The relay injects it into the MQTT payload so retries keep the same identity. The broker connection runs independently of polling and tracks idle disconnects. The relay waits for each PUBACK before deleting the corresponding row.

In aiomqtt 2.5.1, QoS 1 publication returns after Paho reports completion via the publish callback. The relay leaves the row in place if this await raises or is cancelled. [aiomqtt client source](https://github.com/empicano/aiomqtt/blob/v2.5.1/aiomqtt/client.py)

`/health` reports source and broker connectivity and outbox depth. `/metrics` exposes polling, reconnect, scheduling, retention and publication counters. HTTP ports can be disabled with `0` or shared by configuring the same port. The runtime emits JSON logs.

On SIGTERM, the gateway stops source tasks, allows an in-flight MQTT publish up to five seconds, flushes pending writes, closes the broker connection and stops the HTTP endpoints. The Compose gateway stores its database on a named volume to reuse across container restarts.

## OPC UA subscription extension

The current driver polls and retains the source timestamp on raw samples. A future push driver can expose a `supports_push` property and a `stream(tags)` async iterator. The source supervisor would consume the iterator while retaining its existing sink, quality-transition and reconnect behavior. The driver would configure subscription sampling intervals and server deadbands without changing the outbox or MQTT contract.
