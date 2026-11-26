"""Smoke tests: the package layout imports and pytest-asyncio is wired up."""

from __future__ import annotations

import asyncio
import importlib

import pytest

PACKAGES = [
    "edge_gateway",
    "edge_gateway.drivers",
    "edge_gateway.pipeline",
    "edge_gateway.buffer",
    "edge_gateway.publish",
    "edge_gateway.metrics",
]


@pytest.mark.parametrize("name", PACKAGES)
def test_package_imports(name: str) -> None:
    assert importlib.import_module(name).__name__ == name


async def test_asyncio_auto_mode_runs_unmarked_coroutine_tests() -> None:
    """Fails (instead of silently skipping) if no asyncio plugin is active."""
    await asyncio.sleep(0)
