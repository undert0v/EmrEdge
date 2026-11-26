"""Standalone OPC UA plant simulator using asyncua.

Simulates industrial equipment (e.g. Boiler / Reactor) exposing:
- Plant.Boiler.Temperature (Float, sine wave + noise around 75 °C)
- Plant.Boiler.Pressure (Float, random walk 1.5 - 4.5 bar)
- Plant.Boiler.Running (Boolean, True)
- Plant.Boiler.Fault (Boolean, False)
- Plant.Boiler.CycleCount (UInt32, incrementing counter)

Can be executed standalone:
    python -m simulators.opcua_sim
or via Docker Compose.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import math
import random
import signal
from datetime import UTC, datetime

from asyncua import Server, ua

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("opcua_sim")


async def run_server(
    host: str = "0.0.0.0",
    port: int = 4840,
    update_interval_s: float = 0.5,
) -> None:
    endpoint = f"opc.tcp://{host}:{port}/emredge/server/"
    server = Server()
    await server.init()
    server.set_endpoint(endpoint)
    server.set_server_name("EmrEdge Industrial OPC UA Simulator")

    # Set up security policy to None for straightforward local simulation
    server.set_security_policy([ua.SecurityPolicyType.NoSecurity])

    # Register custom plant namespace
    uri = "urn:emredge:plant"
    ns = await server.register_namespace(uri)
    logger.info("Registered namespace %s with index %d", uri, ns)

    # Build object hierarchy
    objects = server.nodes.objects
    plant_obj = await objects.add_object(ns, "Plant")
    boiler_obj = await plant_obj.add_object(ns, "Boiler")

    # Add simulated variables
    async def add_variable(name: str, value: float | bool | int, kind: ua.VariantType):
        return await boiler_obj.add_variable(
            ua.NodeId(f"Plant.Boiler.{name}", ns),
            ua.QualifiedName(name, ns),
            value,
            varianttype=kind,
        )

    temp_var = await add_variable("Temperature", 75.0, ua.VariantType.Float)
    press_var = await add_variable("Pressure", 2.5, ua.VariantType.Float)
    running_var = await add_variable("Running", True, ua.VariantType.Boolean)
    fault_var = await add_variable("Fault", False, ua.VariantType.Boolean)
    cycle_var = await add_variable("CycleCount", 0, ua.VariantType.UInt32)

    for v in (temp_var, press_var, running_var, fault_var, cycle_var):
        await v.set_writable()

    logger.info("Simulator variables initialized:")
    logger.info(" - %s -> %s", temp_var.nodeid, "Plant.Boiler.Temperature")
    logger.info(" - %s -> %s", press_var.nodeid, "Plant.Boiler.Pressure")
    logger.info(" - %s -> %s", running_var.nodeid, "Plant.Boiler.Running")
    logger.info(" - %s -> %s", fault_var.nodeid, "Plant.Boiler.Fault")
    logger.info(" - %s -> %s", cycle_var.nodeid, "Plant.Boiler.CycleCount")

    stop_event = asyncio.Event()

    def _signal_handler() -> None:
        logger.info("Shutdown signal received")
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError, RuntimeError):
            loop.add_signal_handler(sig, _signal_handler)

    async with server:
        logger.info("OPC UA Simulator running at %s", endpoint)
        tick = 0
        pressure = 2.5

        while not stop_event.is_set():
            now = datetime.now(UTC)
            tick += 1

            # Temperature: 75.0 + 10 * sin(tick / 20) + small noise
            temp = round(75.0 + 10.0 * math.sin(tick / 20.0) + (random.random() - 0.5) * 0.5, 2)
            # Pressure: random walk between 1.5 and 4.5
            pressure = max(1.5, min(4.5, round(pressure + (random.random() - 0.5) * 0.1, 2)))

            # Update variables with SourceTimestamp
            dv_temp = ua.DataValue(ua.Variant(temp, ua.VariantType.Float), SourceTimestamp=now)
            dv_press = ua.DataValue(ua.Variant(pressure, ua.VariantType.Float), SourceTimestamp=now)
            dv_cycle = ua.DataValue(ua.Variant(tick, ua.VariantType.UInt32), SourceTimestamp=now)

            await temp_var.write_value(dv_temp)
            await press_var.write_value(dv_press)
            await cycle_var.write_value(dv_cycle)

            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), timeout=update_interval_s)

    logger.info("OPC UA Simulator stopped cleanly")


def main() -> None:
    parser = argparse.ArgumentParser(description="OPC UA Plant Simulator")
    parser.add_argument("--host", default="0.0.0.0", help="Listen host")
    parser.add_argument("--port", type=int, default=4840, help="Listen port (default 4840)")
    parser.add_argument("--interval", type=float, default=0.5, help="Update interval seconds")
    args = parser.parse_args()

    try:
        asyncio.run(run_server(host=args.host, port=args.port, update_interval_s=args.interval))
    except KeyboardInterrupt:
        logger.info("Simulator terminated by user")


if __name__ == "__main__":
    main()
