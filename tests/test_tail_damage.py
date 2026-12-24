"""What ``TailReader`` does after a damaged or overlong record, in closed and sealed files."""

from __future__ import annotations

import errno
import io
import os
from pathlib import Path

import pytest

from rawseal import DamagedFile, DamagedRecord, FakeClock, RawWriter, TailReader, reader, seal_pending
from rawseal.cli import main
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



def _hours(tmp_path: Path, state: str) -> tuple[Path, Path]:
    """Two feeds taking turns for three hours: records 0..59, 20 in each hour, 10 in each file."""
    raw, state_dir = tmp_path / "raw", tmp_path / "state"
    clock = FakeClock(day_start_ms("2026-01-15"))
    with RawWriter(raw, state_dir, clock, streams=["telemetry"]) as w:
        for i in range(60):
            w.append("telemetry", "ab"[i % 2], {"i": i})
            clock.advance(180_000)
        w.close_all()
    if state == "sealed":
        assert len(seal_pending(raw, level=3, window_log=20).sealed) == 6
    return raw, state_dir


def _hour_file(raw: Path, state: str, hour: int) -> Path:
    suffix = ".jsonl.zst" if state == "sealed" else ".jsonl"
    return raw / "telemetry" / "a" / "2026-01-15" / f"{hour:02d}{suffix}"


@pytest.mark.parametrize("state", ["closed", "sealed"])
@pytest.mark.parametrize("max_events", [7, 100_000])
@pytest.mark.parametrize(
    ("hour", "line", "expected"),
    [
        (0, 1, 0),  # nothing is known to come before the first record
        (0, 5, 7),  # records 0, 2, 4, 6 of the damaged file and what lies between them
        (2, 1, 40),  # the two hours before it
        (2, 5, 47),
    ],
)
def test_every_record_before_the_damage_comes_first(
    tmp_path: Path, state: str, max_events: int, hour: int, line: int, expected: int,
) -> None:
    raw, state_dir = _hours(tmp_path, state)
    path = _hour_file(raw, state, hour)
    _damage_line(path, line)

    values: list[int] = []
    with TailReader(raw, state_dir) as tail:
        while len(values) < expected:
            events = tail.poll(max_events)
            assert events  # no error and no empty poll before all of them are out
            values.extend(ev.payload["i"] for ev in events)
        for _ in range(3):
            with pytest.raises(DamagedRecord) as caught:
                tail.poll(max_events)
            assert (caught.value.source, caught.value.line_number) == (path, line)
    assert values == list(range(expected))


@pytest.mark.parametrize("state", ["closed", "sealed"])
def test_a_missing_last_newline_raises_on_every_later_poll(tmp_path: Path, state: str) -> None:
    raw, state_dir = _hours(tmp_path, state)
    path = _hour_file(raw, state, 1)
    _replace(path, _content(path)[:-1])

    with TailReader(raw, state_dir) as tail:
        assert [ev.payload["i"] for ev in tail.poll()] == list(range(37))
        for _ in range(3):
            with pytest.raises(DamagedFile, match="does not end with a newline"):
                tail.poll()


def test_tail_prints_the_good_records_before_the_error(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    raw, _state_dir = _hours(tmp_path, "sealed")
    _damage_line(_hour_file(raw, "sealed", 2), 5)

    assert main(["tail", "--store", str(tmp_path)]) == 1

    out, err = capsys.readouterr()
    assert len(out.splitlines()) == 47
    assert err.count("error:") == 1 and "line 5" in err


def test_the_error_of_a_cut_off_file_does_not_grow(tmp_path: Path) -> None:
    raw, state_dir = _hours(tmp_path, "sealed")
    path = _hour_file(raw, "sealed", 0)
    os.chmod(path, 0o644)
    path.write_bytes(path.read_bytes()[:-9])

    lengths = []
    with TailReader(raw, state_dir) as tail:
        for _ in range(20):
            with pytest.raises(DamagedFile, match="cut off") as caught:
                tail.poll()
            lengths.append(len(caught.traceback))
    assert len(set(lengths)) == 1


@pytest.mark.parametrize("state", ["closed", "sealed"])
@pytest.mark.parametrize("failing_read", range(1, 9))
def test_a_read_error_that_goes_away_loses_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, state: str, failing_read: int,
) -> None:
    raw, state_dir = _hours(tmp_path, state)
    reads = 0

    def count() -> None:
        nonlocal reads
        reads += 1
        if reads == failing_read:
            raise OSError(errno.EIO, "Input/output error")

    class Reads(io.BufferedReader):
        def read(self, size: int | None = -1, /) -> bytes:
            count()
            return super().read(size)

    def pread(fd: int, size: int, offset: int) -> bytes:
        count()
        return real_pread(fd, size, offset)

    real_pread = os.pread
    monkeypatch.setattr(os, "pread", pread)
    monkeypatch.setattr(reader, "open", lambda path, _mode: Reads(io.FileIO(path)), raising=False)

    values: list[int] = []
    errors = 0
    with TailReader(raw, state_dir, fill_bytes=200) as tail:
        for _ in range(20):
            try:
                values.extend(ev.payload["i"] for ev in tail.poll(9))
            except OSError:
                errors += 1
    assert errors == 1
    assert values == list(range(60))
