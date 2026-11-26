#!/usr/bin/env python3
"""Generate the empty Edge Gateway project skeleton.

The layout follows section 9 of the technical spec, plus the few files the
spec mentions elsewhere (CI workflow in F0, .env.example in the coding rules).

Usage:
    python scaffold.py              # creates ./edge-gateway
    python scaffold.py my-dir       # creates ./my-dir
    python scaffold.py --dry-run    # only print what would be created

Existing files are never touched, so re-running the script is safe.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

DEFAULT_TARGET = "edge-gateway"
PKG = "src/edge_gateway"

FILES: tuple[str, ...] = (
    # --- repo root ---
    "docker-compose.yml",
    "pyproject.toml",
    "README.md",
    "STATUS.md",
    "DECISIONS.md",
    ".env.example",
    ".gitignore",
    ".github/workflows/ci.yml",
    # --- PLC program (OpenPLC Structured Text) ---
    "plc/plant_sim.st",
    # --- package ---
    f"{PKG}/__init__.py",
    f"{PKG}/config.py",
    f"{PKG}/main.py",
    f"{PKG}/drivers/__init__.py",
    f"{PKG}/drivers/base.py",
    f"{PKG}/drivers/scheduler.py",
    f"{PKG}/drivers/modbus.py",
    f"{PKG}/drivers/opcua.py",
    f"{PKG}/drivers/fake.py",
    f"{PKG}/pipeline/__init__.py",
    f"{PKG}/pipeline/normalizer.py",
    f"{PKG}/pipeline/emit.py",
    f"{PKG}/buffer/__init__.py",
    f"{PKG}/buffer/outbox.py",
    f"{PKG}/publish/__init__.py",
    f"{PKG}/publish/publisher.py",
    f"{PKG}/metrics/__init__.py",
    f"{PKG}/metrics/health.py",
    f"{PKG}/metrics/prometheus.py",
    # --- tests (.gitkeep keeps empty dirs in git) ---
    "tests/unit/.gitkeep",
    "tests/integration/.gitkeep",
    "tests/chaos/.gitkeep",
    # --- docs ---
    "docs/architecture.md",
    "docs/modbus-map.md",
    "docs/chaos-results.md",
)


def scaffold(target: Path, dry_run: bool = False) -> tuple[int, int]:
    """Create every missing file under *target*; return (created, skipped)."""
    created = skipped = 0
    for rel in FILES:
        path = target / rel
        if path.exists():
            skipped += 1
            print(f"  skip    {rel} (already exists)")
            continue
        created += 1
        if dry_run:
            print(f"  would create  {rel}")
            continue
        path.parent.mkdir(parents=True, exist_ok=True)
        path.touch()
        print(f"  create  {rel}")
    return created, skipped


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate the empty Edge Gateway skeleton.")
    parser.add_argument("target", nargs="?", default=DEFAULT_TARGET, help="target directory")
    parser.add_argument("--dry-run", action="store_true", help="print actions only")
    args = parser.parse_args()

    target = Path(args.target)
    if target.exists() and not target.is_dir():
        print(f"error: {target} exists and is not a directory", file=sys.stderr)
        return 1

    print(f"Target: {target.resolve()}")
    created, skipped = scaffold(target, dry_run=args.dry_run)
    verb = "would create" if args.dry_run else "created"
    print(f"Done: {created} {verb}, {skipped} skipped.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())