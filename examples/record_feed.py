#!/usr/bin/env python3
"""Record a synthetic multi-stream sensor feed into a rawseal archive.

Creates two streams (``control`` and ``telemetry``) across two UTC hours on
``2026-01-15`` using a deterministic clock, then advances past the final hour so all
hour files close cleanly and are ready for ``rawseal seal``.

Expects an empty ``--store`` directory (pass ``--overwrite`` to reset an existing demo store).
"""

from __future__ import annotations

import argparse
import os
import shutil
import sys
from pathlib import Path

from rawseal import (
    ALL,
    HOUR_MS,
    FakeClock,
    RawWriter,
    control_payload,
)
from rawseal.timeutil import day_start_ms

STEP_MS = 5_000


def _clear_store_subdir(path: Path) -> None:
    if not path.exists():
        return
    for root, dirs, files in os.walk(path, topdown=False):
        root_p = Path(root)
        for name in files:
            os.chmod(root_p / name, 0o600)
        for name in dirs:
            os.chmod(root_p / name, 0o700)
    os.chmod(path, 0o700)
    shutil.rmtree(path)


def _has_existing_store_data(store_dir: Path) -> bool:
    for sub in ("raw", "state", "manifests"):
        p = store_dir / sub
        if p.exists() and any(p.iterdir()):
            return True
    return False


def record_demo(
    store_dir: Path,
    hours: int = 2,
    readings_per_hour: int = 20,
    *,
    overwrite: bool = False,
) -> int:
    """Write synthetic ``control`` and ``telemetry`` events under ``store_dir``."""
    if hours <= 0:
        raise ValueError("hours must be positive")
    if readings_per_hour < 0:
        raise ValueError("readings_per_hour must be non-negative")
    max_readings = HOUR_MS // STEP_MS
    if readings_per_hour > max_readings:
        raise ValueError(
            f"readings_per_hour ({readings_per_hour}) exceeds maximum {max_readings} "
            f"for step {STEP_MS}ms within one UTC hour"
        )
    store_dir = Path(store_dir)
    if _has_existing_store_data(store_dir):
        if not overwrite:
            raise FileExistsError(
                f"store directory already contains data: {store_dir} "
                "(use a fresh directory or pass --overwrite)"
            )
        for sub in ("raw", "state", "manifests"):
            _clear_store_subdir(store_dir / sub)

    clock = FakeClock(day_start_ms("2026-01-15"))
    raw_dir = store_dir / "raw"
    state_dir = store_dir / "state"
    sensors = ("sensor-a", "sensor-b")

    with RawWriter(raw_dir, state_dir, clock=clock, seq_block=1_000) as writer:
        writer.append("control", ALL, control_payload("writer_start", host="demo-node-1"))
        for hour in range(hours):
            writer.append("control", ALL, control_payload("heartbeat", hour=hour))
            for idx in range(readings_per_hour):
                for s_idx, sensor in enumerate(sensors):
                    temp_c = round(
                        20.0 + s_idx * 1.5 + 0.1 * ((hour * readings_per_hour + idx) % 10), 2
                    )
                    humidity = round(45.0 + 0.2 * (idx % 15), 2)
                    writer.append(
                        "telemetry",
                        sensor,
                        {"temp_c": temp_c, "humidity_pct": humidity, "sample": idx},
                        meta={"source": "synthetic-sim", "unit": "SI"},
                    )
                clock.advance(STEP_MS)
            writer.flush()
            # Advance to the start of the next UTC hour and flush to close the completed hour.
            remaining_ms = HOUR_MS - readings_per_hour * STEP_MS
            clock.advance(remaining_ms)
            writer.flush()
        return writer.lines_written


def main() -> int:
    """Parse arguments and run the synthetic feed recorder."""
    parser = argparse.ArgumentParser(description="Record a synthetic feed into a rawseal store.")
    parser.add_argument("--store", required=True, type=Path, help="Target archive store directory")
    parser.add_argument("--hours", type=int, default=2, help="Number of UTC hours to generate")
    parser.add_argument(
        "--readings-per-hour",
        type=int,
        default=20,
        help=f"Readings per sensor per hour (default: 20, max: {HOUR_MS // STEP_MS})",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Remove existing raw/state/manifests data under --store before recording",
    )
    args = parser.parse_args()
    try:
        total = record_demo(
            args.store,
            hours=args.hours,
            readings_per_hour=args.readings_per_hour,
            overwrite=args.overwrite,
        )
    except (ValueError, FileExistsError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    print(f"recorded {total} events into {args.store}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
