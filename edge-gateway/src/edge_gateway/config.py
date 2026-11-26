"""Runtime configuration loaded from environment variables or a .env file.

Usage
-----
    from edge_gateway.config import Settings
    cfg = Settings()          # reads from environment / .env
    cfg = Settings(mqtt_host="localhost")  # override for tests

All fields have sensible defaults so the gateway can start without a .env
file (useful for unit tests and CI).
"""

from __future__ import annotations

from pathlib import Path
from typing import Annotated, Any, Literal

import yaml  # type: ignore[import-untyped]
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from edge_gateway.drivers.base import VALID_DTYPES
from edge_gateway.pipeline.emit import parse_emit_policy


class Settings(BaseSettings):
    """Single source of truth for every tuneable knob in the gateway."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        # Unknown env vars are silently ignored (other apps share the env).
        extra="ignore",
    )

    # ------------------------------------------------------------------
    # Modbus TCP source
    # ------------------------------------------------------------------
    modbus_host: str = "127.0.0.1"
    modbus_port: Annotated[int, Field(ge=1, le=65535)] = 502
    modbus_unit_id: Annotated[int, Field(ge=0, le=255)] = 1
    modbus_default_poll_ms: Annotated[int, Field(ge=10)] = 1000

    # ------------------------------------------------------------------
    # OPC UA source
    # ------------------------------------------------------------------
    opcua_endpoint: str = "opc.tcp://127.0.0.1:4840/emredge/server/"
    opcua_namespace: Annotated[int, Field(ge=0)] = 2

    # ------------------------------------------------------------------
    # MQTT broker
    # ------------------------------------------------------------------
    mqtt_host: str = "127.0.0.1"
    mqtt_port: Annotated[int, Field(ge=1, le=65535)] = 1883
    mqtt_topic_prefix: str = "plant"
    mqtt_qos: Literal[1] = 1
    mqtt_client_id: str = "edge-gateway-01"
    mqtt_username: str = ""
    mqtt_password: str = ""

    # ------------------------------------------------------------------
    # SQLite outbox
    # ------------------------------------------------------------------
    outbox_db_path: Path = Path("data/outbox.db")
    outbox_batch_size: Annotated[int, Field(ge=1)] = 50
    outbox_max_rows: Annotated[int, Field(ge=1)] = 100_000
    outbox_max_bytes: Annotated[int, Field(ge=1_048_576)] = 500_000_000
    outbox_max_age_seconds: Annotated[float, Field(gt=0)] = 86_400
    outbox_commit_ms: Annotated[int, Field(ge=1, le=100)] = 100
    outbox_synchronous: Literal["NORMAL", "FULL", "EXTRA"] = "NORMAL"

    # ------------------------------------------------------------------
    # Tags definition file
    # ------------------------------------------------------------------
    tags_file: Path = Path("tags.yml")

    # ------------------------------------------------------------------
    # Observability
    # ------------------------------------------------------------------
    metrics_port: Annotated[int, Field(ge=0, le=65535)] = 9100
    health_port: Annotated[int, Field(ge=0, le=65535)] = 8080
    http_host: str = "127.0.0.1"

    # ------------------------------------------------------------------
    # Logging
    # ------------------------------------------------------------------
    log_level: str = "INFO"

    @field_validator("log_level")
    @classmethod
    def _validate_log_level(cls, v: str) -> str:
        allowed = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
        upper = v.upper()
        if upper not in allowed:
            raise ValueError(f"log_level must be one of {allowed}, got {v!r}")
        return upper


class SourceConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: Annotated[str, Field(min_length=1)]
    type: Literal["modbus_tcp", "opcua"]
    host: str | None = None
    port: Annotated[int, Field(ge=1, le=65535)] | None = None
    unit_id: Annotated[int, Field(ge=0, le=255)] | None = None
    max_gap: Annotated[int, Field(ge=0)] = 4
    word_order: Literal["big", "little"] = "big"
    endpoint: str | None = None


class TagConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    name: Annotated[str, Field(min_length=1)]
    source: Annotated[str, Field(min_length=1)]
    address: dict[str, Any] | str
    dtype: str
    poll_ms: Annotated[int, Field(gt=0)] | None = None
    scale: float | None = None
    unit: str | None = None
    deadband: Annotated[float, Field(ge=0)] | None = None
    emit: str = "on_change"
    event: bool = False

    @field_validator("dtype")
    @classmethod
    def validate_dtype(cls, value: str) -> str:
        if value not in VALID_DTYPES:
            raise ValueError(f"Unknown dtype {value!r}")
        return value

    @field_validator("emit")
    @classmethod
    def validate_emit(cls, value: str) -> str:
        parse_emit_policy(value)
        return value


class GatewayConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    sources: list[SourceConfig] | None = None
    tags: Annotated[list[TagConfig], Field(min_length=1)]

    @model_validator(mode="after")
    def validate_references(self) -> GatewayConfig:
        source_ids = [source.id for source in self.sources or []]
        if len(source_ids) != len(set(source_ids)):
            raise ValueError("Source IDs must be unique")
        names = [tag.name.replace("/", ".") for tag in self.tags]
        if len(names) != len(set(names)):
            raise ValueError("Tag names must be unique")
        if self.sources is not None:
            unknown = {tag.source for tag in self.tags}.difference(source_ids)
            if unknown:
                raise ValueError(f"Undefined sources: {', '.join(sorted(unknown))}")
        return self


def load_gateway_config(path: Path) -> GatewayConfig:
    """Read and validate the source inventory and tag rules."""
    return GatewayConfig.model_validate(yaml.safe_load(path.read_text(encoding="utf-8")))
