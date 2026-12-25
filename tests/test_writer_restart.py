"""A restart without a restart event, and a restart next to records over the size limit."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

import rawseal.writer as writer_module
from rawseal import (
    ALL,
    DAY_MS,
    HOUR_MS,
    FakeClock,
    RawWriter,
    build_manifest,
    control_payload,
    iter_events,
    seal_pending,
)
from rawseal.paths import RawFileId, list_files, read_restart_skips, restart_skips_path
from rawseal.record import RecordTooLong
from rawseal.timeutil import day_start_ms

DAY, NEXT_DAY = "2026-01-15", "2026-01-16"
T0 = day_start_ms(DAY)
SMALL, LARGE = 200, 100_000


def writer(root: Path, clock: FakeClock, **options: object) -> RawWriter:
    return RawWriter(root / "raw", root / "state", clock, seq_block=100, **options)


def completeness(root: Path, day: str = DAY, limit: int = LARGE) -> dict:
    raw = root / "raw"
    clock = FakeClock(day_start_ms(day) + 2 * DAY_MS)
    with writer(root, clock, max_record_bytes=limit):  # closes the hours that are still open
        pass
    assert not seal_pending(raw, level=3, window_log=20, max_record_bytes=limit).errors
    manifest = build_manifest(
        raw, root / "manifests", day, clock, write=False, max_record_bytes=limit,
    )
    return manifest["completeness"]


def crash(w: RawWriter) -> None:
    """Drop the locks and handles without the flush that ``close`` would do."""
    w._close_handles_and_lock()


def test_restart_without_a_restart_event_keeps_the_day_complete(tmp_path: Path) -> None:
    clock = FakeClock(T0)
    with writer(tmp_path, clock) as w:
        w.append("control", ALL, control_payload("writer_start"))
        w.append("trades", "BTC", {"p": 1})
    clock.advance(60_000)
    with writer(tmp_path, clock) as w:
        assert w.append("trades", "BTC", {"p": 2}).seq == 101
    found = completeness(tmp_path)
    assert found["complete"]
    assert found["missing_seq"] == [] and found["restart_skips"] == [[3, 100]]


def test_restart_on_the_next_day_and_after_a_crash(tmp_path: Path) -> None:
    clock = FakeClock(T0)
    w = writer(tmp_path, clock)
    w.append("trades", "BTC", {"p": 1})
    w.flush()
    w.append("trades", "BTC", {"p": 2})  # accepted, never confirmed
    crash(w)
    w = writer(tmp_path, clock)
    w.append("trades", "BTC", {"p": 3})  # this writer confirms nothing at all
    crash(w)
    for _ in range(3):  # starts that store nothing do not add ranges
        with writer(tmp_path, clock):
            pass
    assert read_restart_skips(tmp_path / "raw") == [[2, 200]]
    clock.advance(DAY_MS)
    with writer(tmp_path, clock) as w:
        assert w.append("trades", "BTC", {"p": 4}).seq == 201
    assert completeness(tmp_path)["complete"]
    build_manifest(tmp_path / "raw", tmp_path / "manifests", DAY, FakeClock(T0 + 3 * DAY_MS))
    found = completeness(tmp_path, NEXT_DAY)
    assert found["complete"] and found["restart_skips"] == [[2, 200]]


def test_events_lost_around_a_restart_are_still_missing(tmp_path: Path) -> None:
    clock = FakeClock(T0)
    with writer(tmp_path, clock) as w:
        for key in ("kept", "lost"):
            w.append("trades", key, {"p": 1})
    with writer(tmp_path, clock) as w:
        for key in ("lost", "kept"):
            w.append("trades", key, {"p": 2})
        w.close_all()
    RawFileId(DAY, "00", "trades", "lost").closed_path(tmp_path / "raw").unlink()
    found = completeness(tmp_path)
    assert not found["complete"]
    assert found["missing_seq"] == [[2, 2], [101, 101]] and found["restart_skips"] == [[3, 100]]


@pytest.mark.parametrize("lost", ["seq_hwm", "everything"])
def test_a_range_does_not_hide_events_that_use_its_numbers_again(tmp_path: Path, lost: str) -> None:
    clock = FakeClock(T0)
    with writer(tmp_path, clock) as w:
        for n in (1, 2):
            w.append("trades", "BTC", {"p": n})
    with writer(tmp_path, clock):  # stores nothing
        pass
    assert read_restart_skips(tmp_path / "raw") == [[3, 100]]
    for path in (tmp_path / "state").iterdir():
        if lost == "everything" or path.name == lost:
            path.unlink()
    with writer(tmp_path, clock) as w:
        assert [w.append("trades", "BTC", {"p": n}).seq for n in range(3, 9)] == [3, 4, 5, 6, 7, 8]
        w.close_all()
    assert read_restart_skips(tmp_path / "raw") == []
    path = RawFileId(DAY, "00", "trades", "BTC").closed_path(tmp_path / "raw")
    lines = path.read_bytes().splitlines(keepends=True)
    path.chmod(0o644)
    path.write_bytes(b"".join(line for line in lines if not line.startswith(b'{"seq":5,')))
    found = completeness(tmp_path)
    assert not found["complete"]
    assert found["missing_seq"] == [[5, 5]] and found["restart_skips"] == []


def test_a_range_keeps_the_numbers_below_the_new_start(tmp_path: Path) -> None:
    raw = tmp_path / "raw"
    raw.mkdir()
    for first, last in ([3, 100], [150, 200], [250, 300]):
        writer_module.record_restart_skip(raw, first, last)
    writer_module.forget_restart_skips(raw, 180)
    assert read_restart_skips(raw) == [[3, 100], [150, 179]]


@pytest.mark.parametrize("content", [None, "", "[]"])
def test_nothing_is_recorded_without_a_usable_marker(tmp_path: Path, content: str | None) -> None:
    clock = FakeClock(T0)
    with writer(tmp_path, clock) as w:
        w.append("trades", "BTC", {"p": 1})
    marker = tmp_path / "state" / "flushed.json"
    marker.unlink()
    if content is not None:
        marker.write_text(content, encoding="utf-8")
    with writer(tmp_path, clock) as w:
        w.append("trades", "BTC", {"p": 2})
    assert not restart_skips_path(tmp_path / "raw").exists()
    assert completeness(tmp_path)["missing_seq"] == [[2, 100]]


@pytest.mark.parametrize("unflushed", ["trim", "keep"])
def test_a_confirmed_long_record_does_not_stop_a_writer_with_a_smaller_limit(
    tmp_path: Path, unflushed: str,
) -> None:
    clock = FakeClock(T0)
    with writer(tmp_path, clock, max_record_bytes=LARGE) as w:
        w.append("t", "k", {"blob": "x" * 5_000})
    before = RawFileId(DAY, "00", "t", "k").part_path(tmp_path / "raw").read_bytes()
    with writer(tmp_path, clock, max_record_bytes=SMALL, unflushed=unflushed) as w:
        assert w.recovery.max_seq == 1
        with pytest.raises(RecordTooLong):
            w.append("t", "k", {"blob": "x" * 5_000})
        w.append("t", "k", {"n": 2})
    path = RawFileId(DAY, "00", "t", "k").part_path(tmp_path / "raw")
    assert path.read_bytes().startswith(before)
    found = completeness(tmp_path)
    assert found["complete"]
    assert [e.seq for e in iter_events(tmp_path / "raw", max_record_bytes=LARGE)] == [1, 101]


@pytest.mark.parametrize("close_all", [False, True])
def test_long_records_of_an_earlier_hour(tmp_path: Path, close_all: bool) -> None:
    """The marker does not say how much of an earlier hour was confirmed."""
    clock = FakeClock(T0)
    with writer(tmp_path, clock, max_record_bytes=LARGE) as w:
        w.append("t", "old", {"blob": "x" * 5_000})
        if close_all:
            w.close_all()
    clock.advance(HOUR_MS)
    if not close_all:  # the marker moves on while the old hour is still open
        marker = tmp_path / "state" / "flushed.json"
        marker.write_text(json.dumps({"seq": 1, "t": clock.now_ms(), "file_ends": {}}))
    with writer(tmp_path, clock, max_record_bytes=SMALL) as w:
        assert w.recovery.max_seq == 1
    assert completeness(tmp_path)["complete"]


def test_an_unconfirmed_long_record_is_still_cut(tmp_path: Path) -> None:
    clock = FakeClock(T0)
    w = writer(tmp_path, clock, max_record_bytes=LARGE)
    w.append("t", "k", {"n": 1})
    w.flush()
    marker = tmp_path / "state" / "flushed.json"
    confirmed = marker.read_bytes()
    w.append("t", "k", {"blob": "x" * 5_000})
    w.append("t", "k", {"n": 3})
    w.close()
    path = RawFileId(DAY, "00", "t", "k").part_path(tmp_path / "raw")
    whole = path.read_bytes()
    first = whole.index(b"\n") + 1

    # Once with the confirmed size of the file and once with a marker of an older version.
    for text in (confirmed, json.dumps({"seq": 1, "t": T0}).encode()):
        marker.write_bytes(text)
        path.write_bytes(whole)
        with writer(tmp_path, clock, max_record_bytes=SMALL) as w:
            assert w.recovery.max_seq == 1
        assert path.read_bytes() == whole[:first]


def test_keep_cuts_an_unconfirmed_long_record_too(tmp_path: Path) -> None:
    """The README says so: only a flush makes a record over the new limit safe."""
    clock = FakeClock(T0)
    w = writer(tmp_path, clock, max_record_bytes=LARGE)
    w.append("t", "k", {"n": 1})
    w.flush()
    marker = tmp_path / "state" / "flushed.json"
    confirmed = marker.read_bytes()
    w.append("t", "k", {"blob": "x" * 5_000})
    w.append("t", "k", {"n": 3})
    w.close()
    path = RawFileId(DAY, "00", "t", "k").part_path(tmp_path / "raw")
    whole = path.read_bytes()
    for limit, left in ((LARGE, whole), (SMALL, whole[: whole.index(b"\n") + 1])):
        marker.write_bytes(confirmed)
        path.write_bytes(whole)
        with writer(tmp_path, clock, max_record_bytes=limit, unflushed="keep"):
            pass
        assert path.read_bytes() == left


@pytest.mark.parametrize("chunk_size", [1, 7, 256, 1 << 20])
def test_trim_reads_past_long_lines(tmp_path: Path, chunk_size: int) -> None:
    sizes = [3, 900, 5, 0, 2_000, 1]
    lines = [
        b'{"seq":%d,"t":1,"payload":"%s"}\n' % (n, b"x" * size) for n, size in enumerate(sizes, 1)
    ]
    path = tmp_path / "00.jsonl.part"
    for horizon in range(len(sizes) + 1):
        path.write_bytes(b"\n".join(lines) + b"\n\n")
        size, cut = writer_module._trim_above_horizon(
            path, horizon, chunk_size=chunk_size, max_record_bytes=100,
        )
        assert cut == len(sizes) - horizon
        assert path.read_bytes().split() == b"".join(lines[:horizon]).split()
        assert size == path.stat().st_size
        assert writer_module._last_order(path, 100) == ((horizon, 1) if horizon else None)


@pytest.mark.parametrize("marker", [True, False])
def test_a_long_line_that_is_no_record_names_the_file_and_the_way_out(
    tmp_path: Path, marker: bool,
) -> None:
    clock = FakeClock(T0)
    with writer(tmp_path, clock) as w:
        w.append("t", "k", {"n": 1})
    path = RawFileId(DAY, "00", "t", "k").part_path(tmp_path / "raw")
    path.write_bytes(b"\0" * 5_000 + b"\n")
    if marker:
        flushed = json.loads((tmp_path / "state" / "flushed.json").read_text())
        flushed["file_ends"] = {key: 5_001 for key in flushed["file_ends"]}
        (tmp_path / "state" / "flushed.json").write_text(json.dumps(flushed))
    else:
        (tmp_path / "state" / "flushed.json").unlink()
    with pytest.raises(RecordTooLong, match="max_record_bytes") as error:
        writer(tmp_path, clock, max_record_bytes=SMALL)
    assert str(path) in str(error.value)
    assert os.path.getsize(path) == 5_001
    assert len(list_files(tmp_path / "raw")) == 1
