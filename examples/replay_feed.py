#!/usr/bin/env python3
"""Replay events from a rawseal archive and verify batch vs. tail ordering equivalence."""

from __future__ import annotations

import argparse
from collections import defaultdict
from pathlib import Path

from rawseal import TailReader, iter_events


def replay_store(store_dir: Path) -> dict[str, object]:
    """Replay all events via ``iter_events`` and ``TailReader`` and assert identical ordering."""
    raw_dir = store_dir / "raw"
    state_dir = store_dir / "state"

    batch_events = list(iter_events(raw_dir))
    tail_events = []
    with TailReader(raw_dir, state_dir, start_ms=0) as reader:
        while True:
            chunk = reader.poll(max_events=50)
            if not chunk:
                break
            tail_events.extend(chunk)

    if [(e.seq, e.t, e.stream, e.key, e.payload) for e in batch_events] != [
        (e.seq, e.t, e.stream, e.key, e.payload) for e in tail_events
    ]:
        raise RuntimeError("batch replay and tail replay diverged")

    prev_seq = 0
    prev_t = 0
    by_stream: dict[str, int] = defaultdict(int)
    temp_sums: dict[str, float] = defaultdict(float)
    temp_counts: dict[str, int] = defaultdict(int)

    for ev in batch_events:
        if ev.seq <= prev_seq:
            raise RuntimeError(f"non-monotonic seq: {ev.seq} after {prev_seq}")
        if ev.t < prev_t:
            raise RuntimeError(f"timestamp went backwards: {ev.t} after {prev_t}")
        prev_seq = ev.seq
        prev_t = ev.t
        by_stream[ev.stream] += 1
        if ev.stream == "telemetry" and isinstance(ev.payload, dict) and "temp_c" in ev.payload:
            temp_sums[ev.key] += float(ev.payload["temp_c"])
            temp_counts[ev.key] += 1

    avg_temp = {
        key: round(temp_sums[key] / temp_counts[key], 3)
        for key in sorted(temp_counts)
    }
    return {
        "total_events": len(batch_events),
        "by_stream": dict(sorted(by_stream.items())),
        "avg_temp_c": avg_temp,
    }


def main() -> int:
    """Parse arguments and replay the archive."""
    parser = argparse.ArgumentParser(description="Replay and verify a rawseal archive.")
    parser.add_argument("--store", required=True, type=Path, help="Archive store directory")
    args = parser.parse_args()
    summary = replay_store(args.store)
    print(
        f"replayed {summary['total_events']} events "
        f"(streams={summary['by_stream']}, avg_temp_c={summary['avg_temp_c']})"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
