# Modbus Address Map (OpenPLC)

This document defines the Modbus memory mapping between the OpenPLC simulation program (`plc/plant_sim.st`) and the Edge Gateway.

## Protocol & Connection Details

* **Protocol**: Modbus TCP
* **Port**: `502`
* **Unit ID (Slave ID)**: `1`
* **Word Order**: Big-endian (standard network byte order)

---

## Discrete / Coils (0x / 1-bit Read-Write)

| Tag Name | IEC 61131-3 Address | Modbus Type | Modbus Function | 0-based Offset | 1-based Register | Data Type | Description |
|---|---|---|---|---|---|---|---|
| `running` | `%QX0.0` | Coil | 01 (Read), 05/15 (Write) | `0` | `00001` | BOOL | Plant running flag (1 = Running, 0 = Stopped) |
| `fault` | `%QX0.1` | Coil | 01 (Read), 05/15 (Write) | `1` | `00002` | BOOL | Machine fault alarm (1 = Fault Active, 0 = Normal) |

---

## Holding Registers (4x / 16-bit Read-Write)

| Tag Name | IEC 61131-3 Address | Modbus Type | Modbus Function | 0-based Offset | 1-based Register | Data Type | Scale | Unit | Description |
|---|---|---|---|---|---|---|---|---|---|
| `counter` | `%QW0` | Holding | 03 (Read), 06/16 (Write) | `0` | `40001` | UINT16 | 1 | - | Production item counter (0..65535, wraps) |
| `temperature` | `%QW10` | Holding | 03 (Read), 06/16 (Write) | `10` | `40011` | INT16 | 0.1 | °C | Simulated temperature with sine + noise (e.g. 245 = 24.5 °C) |

---

## Notes on OpenPLC Addressing
* `%QX0.0` maps directly to Coil `0`.
* `%QX0.1` maps directly to Coil `1`.
* `%QW0` maps directly to Holding Register offset `0`.
* `%QW10` maps directly to Holding Register offset `10` (compatible with the example configuration in Section 4 of the Technical Specification).
