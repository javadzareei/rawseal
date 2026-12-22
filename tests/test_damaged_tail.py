"""What a restart does with an open file whose bytes are damaged but still end in a newline."""

from __future__ import annotations

import json
import logging
from pathlib import Path

import pytest

from rawseal import DamagedRecord, FakeClock, RawWriter, iter_events
from rawseal.timeutil import day_start_ms

START = day_start_ms("2026-01-15") + 1000
HOUR_MS = 3_600_000
ZEROS = b"\0" * 16 + b'"t":1}\n'  # zero-filled blocks after a power cut, with an intact end


def _archive(tmp_path: Path) -> tuple[Path, Path, Path]:
    """Write three confirmed events; return ``(raw, state, the open part file)``."""
    raw, state = tmp_path / "raw", tmp_path / "state"
    with RawWriter(raw, state, FakeClock(START), streams=["telemetry"]) as w:
        for i in range(3):
            w.append("telemetry", "a", {"i": i})
    return raw, state, next(raw.rglob("*.part"))


def _values(raw: Path) -> list[int]:
    return [ev.payload["i"] for ev in iter_events(raw, streams=["telemetry"])]


def _line(seq: int, i: int) -> bytes:
    return b'{"seq":%d,"t":%d,"stream":"telemetry","key":"a","payload":{"i":%d}}\n' % (seq, START, i)


@pytest.mark.parametrize("unflushed", ["trim", "keep"])
@pytest.mark.parametrize(
    "tail",
    [
        ZEROS,
        ZEROS * 3 + b"\n",
        ZEROS + b'{"seq":99,"half',
        b'{"seq":90,"t":1768435201000,\0\0\0\0}\n',  # seq and t are intact, the rest is not
        b"[1, 2]\n",
    ],
    ids=["zeros", "several", "then-a-half-line", "order-fields-intact", "not-an-object"],
)
def test_damage_after_the_last_flush_is_cut_and_reported(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, unflushed: str, tail: bytes
) -> None:
    raw, state, part = _archive(tmp_path)
    size = part.stat().st_size
    with part.open("ab") as fh:
        fh.write(tail)

    with caplog.at_level(logging.WARNING, logger="rawseal.writer"):
        w = RawWriter(raw, state, FakeClock(START + 5000), streams=["telemetry"], unflushed=unflushed)
    with w:
        (rec,) = w.recovery.files
        assert (rec.bytes_before, rec.bytes_after) == (size + len(tail), size)
        assert rec.damaged_bytes == len(tail)
        assert str(part) in caplog.text
        w.append("telemetry", "a", {"i": 3})
    assert _values(raw) == [0, 1, 2, 3]


def test_keep_mode_keeps_good_lines_before_the_damage(tmp_path: Path) -> None:
    raw, state, part = _archive(tmp_path)
    with part.open("ab") as fh:
        fh.write(_line(50, 50) + ZEROS + _line(51, 51))
    with RawWriter(raw, state, FakeClock(START + 5000), unflushed="keep") as w:
        assert w.recovery.crash_gap is not None and w.recovery.crash_gap[1] == 50
    assert _values(raw) == [0, 1, 2, 50]


def test_a_file_the_marker_never_listed_has_no_confirmed_bytes(tmp_path: Path) -> None:
    raw, state, part = _archive(tmp_path)
    same_hour = part.parent.parent.parent / "b" / part.parent.name / part.name
    later_hour = part.with_name("01.jsonl.part")
    same_hour.parent.mkdir(parents=True)
    for path in (same_hour, later_hour):
        path.write_bytes(ZEROS)
    with RawWriter(raw, state, FakeClock(START + HOUR_MS)) as w:
        actions = {Path(f.path): f.action for f in w.recovery.files}
    assert actions[same_hour] == actions[later_hour] == "deleted-empty"
    assert _values(raw) == [0, 1, 2]


@pytest.mark.parametrize("unflushed", ["trim", "keep"])
def test_damage_to_a_confirmed_line_is_an_error_that_names_it(
    tmp_path: Path, unflushed: str
) -> None:
    raw, state, part = _archive(tmp_path)
    good = part.read_bytes()
    lines = good.splitlines(keepends=True)
    damaged = b"".join(lines[:2]) + b"\0" * (len(lines[2]) - 1)
    for ending in (b"\n", b"\0"):  # the confirmed newline is intact, or damaged as well
        part.write_bytes(damaged + ending)
        with pytest.raises(DamagedRecord) as caught:
            RawWriter(raw, state, FakeClock(START + 5000), unflushed=unflushed)
        assert (caught.value.source, caught.value.line_number) == (part, 3)
        assert part.read_bytes() == damaged + ending  # nothing was cut


@pytest.mark.parametrize("unflushed", ["trim", "keep"])
def test_without_file_ends_damage_is_an_error_that_names_the_line(
    tmp_path: Path, unflushed: str
) -> None:
    raw, state, part = _archive(tmp_path)
    marker = json.loads((state / "flushed.json").read_text(encoding="utf-8"))
    del marker["file_ends"]
    (state / "flushed.json").write_text(json.dumps(marker), encoding="utf-8")
    with part.open("ab") as fh:
        fh.write(ZEROS + b"\n\n")
    before = part.read_bytes()
    with pytest.raises(DamagedRecord) as caught:
        RawWriter(raw, state, FakeClock(START + 5000), unflushed=unflushed)
    assert (caught.value.source, caught.value.line_number) == (part, 4)
    assert part.read_bytes() == before


def test_missing_confirmed_bytes_are_logged(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    raw, state, part = _archive(tmp_path)
    part.write_bytes(b"".join(part.read_bytes().splitlines(keepends=True)[:2]))
    with caplog.at_level(logging.WARNING, logger="rawseal.writer"), RawWriter(
        raw, state, FakeClock(START + 5000)
    ):
        pass
    assert "confirmed lines are missing" in caplog.text
    assert _values(raw) == [0, 1]
