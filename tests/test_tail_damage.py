"""What ``TailReader`` does after a damaged or overlong record, in closed and sealed files."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from rawseal import DamagedRecord, FakeClock, RawWriter, TailReader, seal_pending
from rawseal.record import RecordTooLong
from rawseal.timeutil import day_start_ms
from rawseal.zst import decompressor, seal_compressor

START = day_start_ms("2026-01-15") + 1000
TOTAL = 600
DAMAGED = 300  # physical line number of the damaged record
POLLS = 6


def _archive(tmp_path: Path, state: str, *, long_line: int | None = None) -> tuple[Path, Path, Path]:
    """Write ``TOTAL`` records into one hour; return ``(raw, state_dir, the hour file)``."""
    raw, state_dir = tmp_path / "raw", tmp_path / "state"
    clock = FakeClock(START)
    with RawWriter(raw, state_dir, clock, streams=["telemetry"]) as w:
        for i in range(TOTAL):
            pad = "y" * 400 if long_line == i + 1 else "x" * 40
            w.append("telemetry", "a", {"i": i, "pad": pad})
            clock.advance(1)
        w.close_all()
    if state == "sealed":
        report = seal_pending(raw, level=3, window_log=20)
        assert not report.errors and len(report.sealed) == 1
        (path,) = raw.rglob("*.jsonl.zst")
    else:
        (path,) = raw.rglob("*.jsonl")
    return raw, state_dir, path


def _content(path: Path) -> bytes:
    if path.suffix != ".zst":
        return path.read_bytes()
    out = bytearray()
    with path.open("rb") as fh, decompressor().stream_reader(fh, read_across_frames=True) as reader:
        while chunk := reader.read(1 << 20):
            out += chunk
    return bytes(out)


def _replace(path: Path, data: bytes) -> None:
    """Write new content of the same length, compressed again for a sealed file."""
    if path.suffix == ".zst":
        data = seal_compressor(level=3, window_log=20).compress(data)
    os.chmod(path, 0o644)
    path.write_bytes(data)


def _damage_line(path: Path, number: int) -> None:
    lines = _content(path).splitlines(keepends=True)
    lines[number - 1] = b"\0" * (len(lines[number - 1]) - 1) + b"\n"
    _replace(path, b"".join(lines))


def _follow(raw: Path, state_dir: Path, **kwargs: int) -> tuple[list[int], list[Exception]]:
    """Poll ``POLLS`` times the way a live consumer would, catching each error."""
    values: list[int] = []
    errors: list[Exception] = []
    with TailReader(raw, state_dir, **kwargs) as tail:
        for _ in range(POLLS):
            try:
                values.extend(ev.payload["i"] for ev in tail.poll())
            except (DamagedRecord, RecordTooLong) as exc:
                errors.append(exc)
    return values, errors


@pytest.mark.parametrize("state", ["closed", "sealed"])
def test_a_damaged_record_raises_on_every_later_poll(tmp_path: Path, state: str) -> None:
    raw, state_dir, path = _archive(tmp_path, state)
    _damage_line(path, DAMAGED)

    values, errors = _follow(raw, state_dir)

    assert values == list(range(DAMAGED - 1))  # everything before the damage, nothing after it
    assert len(errors) == POLLS - 1  # one poll returned the events before the damage
    for error in errors:
        assert isinstance(error, DamagedRecord)
        assert (error.source, error.line_number) == (path, DAMAGED)


@pytest.mark.parametrize("state", ["closed", "sealed"])
def test_an_overlong_record_raises_on_every_later_poll(tmp_path: Path, state: str) -> None:
    raw, state_dir, _path = _archive(tmp_path, state, long_line=DAMAGED)

    values, errors = _follow(raw, state_dir, max_record_bytes=200)

    assert DAMAGED - 1 not in values and TOTAL - 1 not in values
    assert len(errors) >= POLLS - 1
    assert all(isinstance(error, RecordTooLong) for error in errors)


def test_sealed_and_closed_files_give_the_same_results(tmp_path: Path) -> None:
    results = []
    for state in ("closed", "sealed"):
        raw, state_dir, path = _archive(tmp_path / state, state)
        _damage_line(path, DAMAGED)
        values, errors = _follow(raw, state_dir, fill_bytes=4096)
        assert errors and all(isinstance(error, DamagedRecord) for error in errors)
        results.append((values, {(error.source.name, error.line_number) for error in errors}))
    assert results[0][0] == results[1][0] == list(range(DAMAGED - 1))
    assert [lines for _name, lines in results[0][1]] == [lines for _name, lines in results[1][1]] == [DAMAGED]

