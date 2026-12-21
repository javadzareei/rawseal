"""What a restart does with lines a crashed writer left past the flush horizon."""

from __future__ import annotations

import errno
import json
import os
from pathlib import Path

import pytest

import rawseal.writer as writer_module
from rawseal import (
    ALL,
    DAY_MS,
    FakeClock,
    RawWriter,
    build_manifest,
    control_payload,
    iter_events,
    seal_pending,
    verify_coverage,
)
from rawseal.manifest import _split_gap
from rawseal.paths import crash_gaps_path, read_crash_gaps
from rawseal.timeutil import day_start_ms

START = day_start_ms("2026-01-15") + 1000
DAY = "2026-01-15"


def _crash_mid_flush(raw: Path, state: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[int, int]:
    """Flush 4 interleaved lines, then crash after writing only key a's next 2 lines.

    Returns ``(horizon, last_seq)``: key a holds lines past the horizon, key b lost the
    lines between them.
    """
    w = RawWriter(raw, state, FakeClock(START), seq_block=100, streams=["control", "telemetry"])
    w.append("control", ALL, control_payload("writer_start"))
    for i in range(4):
        w.append("telemetry", "ab"[i % 2], {"i": i})
    w.flush()
    horizon = json.loads((state / "flushed.json").read_text(encoding="utf-8"))["seq"]
    for i in range(4, 8):
        last = w.append("telemetry", "ab"[i % 2], {"i": i}).seq
    b_fd = w._files[("telemetry", "b")].fd
    real_write = os.write

    def crash_on_b(fd: int, data: bytes) -> int:
        if fd == b_fd:
            raise OSError(errno.EIO, "fixture: killed before key b was written")
        return real_write(fd, data)

    with monkeypatch.context() as patches:
        patches.setattr(writer_module.os, "write", crash_on_b)
        with pytest.raises(OSError):
            w.flush()
    with pytest.raises(ValueError, match="not written"):
        w.close()  # releases the locks of the "crashed" writer
    return horizon, last


def _finish_day(raw: Path, state: Path, unflushed: str) -> tuple[RawWriter, dict]:
    clock = FakeClock(START + 10)
    with RawWriter(raw, state, clock, seq_block=100, streams=["control", "telemetry"],
                   unflushed=unflushed) as w:
        w.append("control", ALL, control_payload("writer_start"))
        w.append("telemetry", "a", {"i": "after restart"})
        w.close_all()
    clock.advance(DAY_MS)
    assert not seal_pending(raw, level=3, window_log=20, clock=clock).errors
    return w, build_manifest(raw, raw.parent / "manifests", DAY, clock=clock)


def test_trim_cuts_lines_past_the_horizon_and_keeps_the_day_complete(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw, state = tmp_path / "raw", tmp_path / "state"
    horizon, last = _crash_mid_flush(raw, state, monkeypatch)
    a_part = next(raw.glob("telemetry/a/*/*.jsonl.part"))
    assert any(json.loads(line)["seq"] > horizon for line in a_part.read_text().splitlines())

    w, manifest = _finish_day(raw, state, "trim")

    assert w.recovery.trimmed_records == 2  # key a's two lines past the horizon
    assert w.recovery.crash_gap is None
    seqs = [ev.seq for ev in iter_events(raw, include_all_key=True)]
    assert not [s for s in seqs if horizon < s <= last]
    completeness = manifest["completeness"]
    assert completeness["complete"], completeness
    assert completeness["missing_seq"] == [] and completeness["crash_skips"] == []
    assert verify_coverage(raw, DAY, manifest) == []
    assert not crash_gaps_path(raw).exists()


def test_keep_keeps_the_lines_and_reports_the_holes_as_crash_skips(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw, state = tmp_path / "raw", tmp_path / "state"
    horizon, last = _crash_mid_flush(raw, state, monkeypatch)

    w, manifest = _finish_day(raw, state, "keep")

    assert w.recovery.trimmed_records == 0
    a_seqs = [ev.seq for ev in iter_events(raw, streams=["telemetry"], keys=["a"])]
    kept = [s for s in a_seqs if horizon < s <= last]
    assert len(kept) == 2
    assert w.recovery.crash_gap == [horizon + 1, max(kept)]
    assert read_crash_gaps(raw) == [[horizon + 1, max(kept)]]
    completeness = manifest["completeness"]
    assert completeness["complete"], completeness
    assert completeness["missing_seq"] == []
    # Key b's two lost lines sit between key a's kept ones.
    lost = sorted(set(range(horizon + 1, max(kept) + 1)) - set(kept))
    assert completeness["crash_skips"] == [[s, s] for s in lost]
    assert verify_coverage(raw, DAY, manifest) == []


def test_hour_files_close_only_after_the_marker_is_written(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw, state = tmp_path / "raw", tmp_path / "state"
    clock = FakeClock(START)
    w = RawWriter(raw, state, clock, seq_block=100)
    w.append("telemetry", "a", {"i": 0})

    def marker_fails(*_args: object, **_kwargs: object) -> None:
        raise OSError(errno.EIO, "fixture: marker write failed")

    with monkeypatch.context() as patches:
        patches.setattr(writer_module, "write_marker", marker_fails)
        with pytest.raises(OSError):
            w.close_all()
    # The line is on disk, but the hour was not closed past an unconfirmed horizon.
    assert list(raw.rglob("*.jsonl.part"))
    assert not list(raw.rglob("*.jsonl"))
    with pytest.raises(ValueError, match="not written"):
        w.close()


def test_unusable_marker_trims_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    raw, state = tmp_path / "raw", tmp_path / "state"
    horizon, _last = _crash_mid_flush(raw, state, monkeypatch)
    (state / "flushed.json").write_text("not json", encoding="utf-8")
    with RawWriter(raw, state, FakeClock(START + 10), seq_block=100) as w:
        assert w.recovery.marker_error is not None
        assert w.recovery.trimmed_records == 0
    seqs = [ev.seq for ev in iter_events(raw, streams=["telemetry"])]
    assert any(s > horizon for s in seqs)


def test_unflushed_must_be_trim_or_keep(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="unflushed"):
        RawWriter(tmp_path / "raw", tmp_path / "state", FakeClock(START), unflushed="drop")


@pytest.mark.parametrize(
    ("gap", "ranges", "crash", "missing"),
    [
        ((5, 9), [], [], [[5, 9]]),
        ((5, 9), [[5, 9]], [[5, 9]], []),
        ((5, 9), [[1, 20]], [[5, 9]], []),
        ((5, 9), [[7, 8]], [[7, 8]], [[5, 6], [9, 9]]),
        ((5, 9), [[1, 5], [9, 12]], [[5, 5], [9, 9]], [[6, 8]]),
        ((5, 9), [[10, 12]], [], [[5, 9]]),
    ],
)
def test_split_gap(gap, ranges, crash, missing) -> None:
    got_crash: list[list[int]] = []
    got_missing: list[list[int]] = []
    _split_gap(gap[0], gap[1], ranges, got_crash, got_missing)
    assert (got_crash, got_missing) == (crash, missing)


def test_keep_records_the_gap_before_any_recovered_hour_file_closes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw, state = tmp_path / "raw", tmp_path / "state"
    horizon, last = _crash_mid_flush(raw, state, monkeypatch)

    def killed(*_args: object, **_kwargs: object) -> None:
        raise OSError(errno.EIO, "fixture: killed while closing a recovered hour file")

    # The restart comes after the crashed hour ended, so recovery closes its files.
    later = FakeClock(START + 2 * 3600 * 1000)
    with monkeypatch.context() as patches:
        patches.setattr(writer_module, "close_hour_file", killed)
        with pytest.raises(OSError, match="killed while closing"):
            RawWriter(raw, state, later, seq_block=100, unflushed="keep")
    # Nothing was closed, and the gap is already on disk for whatever seals the files later.
    assert list(raw.rglob("*.jsonl.part")) and not list(raw.rglob("*.jsonl"))
    ranges = read_crash_gaps(raw)
    assert len(ranges) == 1 and ranges[0][0] == horizon + 1 and ranges[0][1] <= last


def test_trim_reads_each_byte_of_the_tail_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw, state = tmp_path / "raw", tmp_path / "state"
    w = RawWriter(raw, state, FakeClock(START), seq_block=1000)
    for i in range(500):
        w.append("telemetry", "a", {"i": i})
    w.flush()
    part = next(raw.glob("telemetry/a/*/*.jsonl.part"))
    copy = tmp_path / "copy.jsonl.part"
    copy.write_bytes(part.read_bytes())
    w.close()
    lines = copy.read_bytes().splitlines(keepends=True)
    horizon = json.loads(lines[99])["seq"]

    read = 0
    real_pread = os.pread

    def counting_pread(fd: int, n: int, offset: int) -> bytes:
        nonlocal read
        read += n
        return real_pread(fd, n, offset)

    monkeypatch.setattr(writer_module.os, "pread", counting_pread)
    size_after, cut = writer_module._trim_above_horizon(copy, horizon, chunk_size=256)

    assert cut == 400
    assert copy.read_bytes() == b"".join(lines[:100])
    assert size_after == copy.stat().st_size
    # Only the cut tail and the line that stopped the scan, plus at most one chunk, are read.
    assert read <= len(b"".join(lines[99:])) + 256
