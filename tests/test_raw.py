"""Core unit and regression tests for rawseal (ported from reference and extended)."""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from rawseal import __version__
from rawseal.fsutil import InstanceLocked, atomic_write_bytes, read_json, sha256_file
from rawseal.manifest import (
    NotReady,
    build_manifest,
    load_manifest,
    manifest_days,
    manifest_path,
    manifest_sha256,
    verify_chain,
    verify_files,
)
from rawseal.paths import (
    ALL,
    CLOSED,
    PART,
    SEAL_META,
    SEALED,
    RawFileId,
    days_present,
    discover_streams,
    list_files,
    parse_path,
    readable_files,
    validate_key,
    validate_stream,
)
from rawseal.reader import TailReader, _TailFile, count_lines_bytes, iter_events, iter_lines
from rawseal.record import DamagedFile, DamagedRecord, RawEvent, control_payload, decode, encode, seq_t
from rawseal.sealer import (
    SealError,
    oldest_pending_age_ms,
    pending_hours,
    seal_file,
    seal_pending,
    status_dict,
)
from rawseal.seq import SeqAllocator
from rawseal.timeutil import (
    DAY_MS,
    HOUR_MS,
    FakeClock,
    day_start_ms,
    day_str,
    days_between,
    hour_str,
    iso,
    next_day,
    parse_time_ms,
    prev_day,
)
from rawseal.writer import RawWriter, read_marker

T0 = day_start_ms("2026-01-15")


def test_encode_decode_and_fast_seq_t() -> None:
    ev = RawEvent(
        seq=12,
        t=345,
        stream="telemetry",
        key="sensor-01",
        payload={"temp_c": 21.5},
        meta={"source": "mqtt", "qos": 1},
    )
    line = encode(ev)
    assert line.endswith(b"\n")
    back = decode(line)
    assert back == ev
    assert back.payload_dict() == {"temp_c": 21.5}
    assert seq_t(line.rstrip(b"\n")) == (12, 345)

    # Minimal JSON and reordered keys fall back cleanly.
    assert seq_t(b'{"seq":7,"t":99}') == (7, 99)
    assert seq_t(b'{"t":99,"seq":7,"payload":"ok"}') == (7, 99)

    # String JSON payload works with payload_dict().
    str_ev = RawEvent(seq=13, t=346, stream="control", key=ALL, payload='{"event":"tick"}')
    assert decode(encode(str_ev)).payload_dict() == {"event": "tick"}

    # Non-standard NaN values are rejected.
    bad = RawEvent(seq=14, t=347, stream="telemetry", key="sensor-01", payload={"x": float("nan")})
    with pytest.raises(ValueError):
        encode(bad)


def test_seq_allocator_block_persistence_and_floor(tmp_path: Path) -> None:
    hwm = tmp_path / "seq_hwm"
    with pytest.raises(ValueError):
        SeqAllocator(hwm, block=0)
    a = SeqAllocator(hwm, block=5)
    assert a.upcoming == 1
    assert [a.next() for _ in range(3)] == [1, 2, 3]
    assert a.limit == 6
    # Restart skips unused numbers of the previous block.
    b = SeqAllocator(hwm, block=5)
    assert b.next() == 6
    # Explicit floor overrides a smaller persisted high-water mark.
    c = SeqAllocator(hwm, block=5, floor=100)
    assert c.next() == 100


@pytest.mark.parametrize("text", ["1_000", "+5", "\u0661\u0662", "abc", "1.5", "0x10"])
def test_seq_allocator_rejects_non_ascii_digits_in_hwm(tmp_path: Path, text: str) -> None:
    hwm = tmp_path / "seq_hwm"
    hwm.write_text(text, encoding="utf-8")
    with pytest.raises(DamagedFile) as excinfo:
        SeqAllocator(hwm, block=10)
    assert str(hwm) in str(excinfo.value)
    assert hwm.read_text(encoding="utf-8") == text


def test_seq_allocator_reports_path_for_non_utf8_hwm(tmp_path: Path) -> None:
    hwm = tmp_path / "seq_hwm"
    hwm.write_bytes(b"\xff")
    with pytest.raises(DamagedFile) as excinfo:
        SeqAllocator(hwm, block=10)
    assert str(hwm) in str(excinfo.value)


def test_seq_allocator_accepts_ascii_digits_with_surrounding_whitespace(tmp_path: Path) -> None:
    hwm = tmp_path / "seq_hwm"
    hwm.write_text(" 42\n", encoding="utf-8")
    allocator = SeqAllocator(hwm, block=10)
    assert allocator.upcoming == 42
    assert allocator.next() == 42


def test_timeutil_helpers() -> None:
    assert day_str(T0) == "2026-01-15"
    assert hour_str(T0 + 3 * HOUR_MS) == "03"
    assert day_start_ms("2026-01-15") == T0
    assert prev_day("2026-01-15") == "2026-01-14"
    assert next_day("2026-01-15") == "2026-01-16"
    assert days_between("2026-01-15", "2026-01-17") == [
        "2026-01-15",
        "2026-01-16",
        "2026-01-17",
    ]
    assert iso(None) == "-"
    assert iso(T0) == "2026-01-15T00:00:00.000Z"
    assert parse_time_ms(str(T0)) == T0
    assert parse_time_ms("2026-01-15") == T0
    assert parse_time_ms("2026-01-15T01:00:00Z") == T0 + HOUR_MS
    with pytest.raises(ValueError):
        parse_time_ms("   ")


def test_writer_closes_past_hours_and_marks_horizon(tmp_path: Path, clock: FakeClock) -> None:
    with RawWriter(tmp_path / "raw", tmp_path / "state", clock, seq_block=10) as w:
        for i in range(5):
            w.append("telemetry", "sensor-01", {"i": i}, meta={"idx": i})
        w.flush()
        states = {s for _f, _p, s in list_files(tmp_path / "raw")}
        assert states == {PART}
        assert read_marker(tmp_path / "state" / "flushed.json")["seq"] == w.last_seq

        clock.advance(HOUR_MS)
        w.flush()  # hour passed: file closed and read-only
        files = list_files(tmp_path / "raw")
        assert [s for _f, _p, s in files] == [CLOSED]
        assert (os.stat(files[0][1]).st_mode & 0o777) == 0o444

        w.append("telemetry", "sensor-01", {"i": 5})
        w.flush()
        evs = list(iter_events(tmp_path / "raw", 0, 2**62))
        assert [e.seq for e in evs] == sorted(e.seq for e in evs)
        assert len(evs) == 6
        stats = w.take_io_stats()
        assert stats["flushes"] >= 2 and stats["lines_total"] == 6


def test_writer_flush_async_and_close_all(tmp_path: Path, clock: FakeClock) -> None:
    w = RawWriter(tmp_path / "raw", tmp_path / "state", clock, seq_block=10)
    w.append("metrics", "host-1", {"cpu": 0.42})
    asyncio.run(w.flush_async())
    assert read_marker(tmp_path / "state" / "flushed.json")["seq"] == w.last_seq
    w.close_all()
    w.close()
    assert [s for _f, _p, s in list_files(tmp_path / "raw")] == [CLOSED]


def test_receive_time_never_decreases(tmp_path: Path, clock: FakeClock) -> None:
    with RawWriter(tmp_path / "raw", tmp_path / "state", clock, seq_block=10) as w:
        e1 = w.append("control", ALL, {"event": "tick"})
        clock.t -= 5_000  # wall clock steps back
        e2 = w.append("control", ALL, {"event": "tick"})
        assert e2.t == e1.t and e2.seq == e1.seq + 1


def test_crash_recovery_cuts_partial_line_and_continues_seq(
    tmp_path: Path, clock: FakeClock
) -> None:
    w = RawWriter(tmp_path / "raw", tmp_path / "state", clock, seq_block=4)
    for i in range(10):
        w.append("events", "node-a", {"i": i})
    w.flush()
    last = w.last_seq
    assert last is not None
    part = [p for _f, p, s in list_files(tmp_path / "raw") if s == PART][0]
    with open(part, "ab") as fh:  # simulate a torn write
        fh.write(b'{"seq":999,"t":1,"stream":"events","key":"no')
    # Simulate kill -9 (the kernel drops the instance lock when the process dies).
    assert w._instance is not None and w._raw_instance is not None
    w._instance.close()
    w._raw_instance.close()
    with RawWriter(tmp_path / "raw", tmp_path / "state", clock, seq_block=4) as w2:
        assert w2.recovery.files[0].action == "reopened"
        assert w2.recovery.files[0].lines_cut == 1
        ev = w2.append("events", "node-a", {"i": 10})
        assert ev.seq > last
        w2.flush()
    evs = list(iter_events(tmp_path / "raw", 0, 2**62))
    assert len(evs) == 11 and len({e.seq for e in evs}) == 11


def test_crash_recovery_handles_empty_and_orphaned_parts(
    tmp_path: Path, clock: FakeClock
) -> None:
    raw = tmp_path / "raw"
    state = tmp_path / "state"
    # Create an empty part file and an orphaned part alongside an already closed file.
    empty_fid = RawFileId("2026-01-15", "00", "logs", "host-a")
    orphan_fid = RawFileId("2026-01-15", "00", "logs", "host-b")
    empty_fid.dir(raw).mkdir(parents=True, exist_ok=True)
    empty_fid.part_path(raw).write_bytes(b'{"seq":1,"t":123')  # only a torn line -> empty after cut
    orphan_fid.dir(raw).mkdir(parents=True, exist_ok=True)
    ev = RawEvent(seq=5, t=T0, stream="logs", key="host-b", payload={"ok": True})
    orphan_fid.closed_path(raw).write_bytes(encode(ev))
    orphan_fid.part_path(raw).write_bytes(encode(ev))

    with RawWriter(raw, state, clock, seq_block=10) as w:
        actions = {Path(f.path).parent.parent.name: f.action for f in w.recovery.files}
        assert actions == {"host-a": "deleted-empty", "host-b": "orphaned"}
        assert not empty_fid.part_path(raw).exists()
        assert orphan_fid.part_path(raw).with_name("00.jsonl.part.orphan").exists()


def test_second_writer_is_refused_while_the_first_runs(tmp_path: Path, clock: FakeClock) -> None:
    w = RawWriter(tmp_path / "raw", tmp_path / "state", clock, seq_block=4)
    with pytest.raises(InstanceLocked):
        RawWriter(tmp_path / "raw", tmp_path / "state", clock, seq_block=4)
    w.close()
    RawWriter(tmp_path / "raw", tmp_path / "state", clock, seq_block=4).close()


def test_reopened_hour_file_is_closed_without_new_lines(tmp_path: Path, clock: FakeClock) -> None:
    """After a restart, a quiet stream's current-hour file must still close at hour end."""
    w = RawWriter(tmp_path / "raw", tmp_path / "state", clock, seq_block=4)
    w.append("snapshots", ALL, {"status": "ok"}, meta={"http": 200})
    w.append("control", ALL, {"event": "tick"})
    w.close()
    with RawWriter(tmp_path / "raw", tmp_path / "state", clock, seq_block=4) as w2:
        assert {f.action for f in w2.recovery.files} == {"reopened"}
        clock.advance(HOUR_MS)
        w2.append("control", ALL, {"event": "tick"})  # only control gets new lines
        w2.flush()
        states = {(f.stream, s) for f, _p, s in list_files(tmp_path / "raw")}
        assert ("snapshots", CLOSED) in states and ("snapshots", PART) not in states


def test_restart_in_later_hour_closes_old_part(tmp_path: Path, clock: FakeClock) -> None:
    w = RawWriter(tmp_path / "raw", tmp_path / "state", clock, seq_block=4)
    w.append("control", ALL, {"event": "tick"})
    w.flush()
    assert w._instance is not None and w._raw_instance is not None
    w._instance.close()
    w._raw_instance.close()
    clock.advance(2 * HOUR_MS)
    with RawWriter(tmp_path / "raw", tmp_path / "state", clock, seq_block=4) as w2:
        assert w2.recovery.files[0].action == "closed"
        assert [s for _f, _p, s in list_files(tmp_path / "raw")] == [CLOSED]


def test_tail_reader_follows_writes_and_hour_close(tmp_path: Path, clock: FakeClock) -> None:
    raw, state = tmp_path / "raw", tmp_path / "state"
    with (
        RawWriter(raw, state, clock, seq_block=100) as w,
        TailReader(raw, state, start_ms=T0 - HOUR_MS) as tail,
    ):
        for i in range(3):
            w.append("telemetry", "sensor-01", {"i": i})
            w.append("events", "sensor-01", {"j": i})
        assert tail.poll() == []  # nothing durable yet
        w.flush()
        got = tail.poll()
        assert [e.seq for e in got] == list(range(got[0].seq, got[0].seq + 6))

        clock.advance(HOUR_MS)
        w.append("telemetry", "sensor-01", {"i": 3})
        w.flush()  # closes old hour, writes new one
        got2 = tail.poll()
        assert [e.payload for e in got2] == [{"i": 3}]

        seal_pending(raw, level=3, window_log=20)
        w.append("telemetry", "sensor-01", {"i": 4})
        w.flush()
        assert [e.payload for e in tail.poll()] == [{"i": 4}]


def test_seal_and_manifest_roundtrip(tmp_path: Path) -> None:
    clock = FakeClock(T0)
    raw, state, man = tmp_path / "raw", tmp_path / "state", tmp_path / "manifests"
    with RawWriter(raw, state, clock, seq_block=1_000) as w:
        w.append("control", ALL, control_payload("writer_start"))
        for h in range(3):
            for i in range(20):
                w.append("telemetry", "sensor-01", {"h": h, "i": i})
                w.append("control", ALL, control_payload("tick"))
                clock.advance(5_000)
            w.flush()
            clock.advance(HOUR_MS - 100_000)
            w.flush()
        with pytest.raises(NotReady):
            build_manifest(raw, man, "2026-01-15", clock)
        rep = seal_pending(raw, level=3, window_log=20)
        assert not rep.errors and len(rep.sealed) == 6
        clock.advance(DAY_MS)
        w.flush()

    seal_pending(raw, level=3, window_log=20)
    m = build_manifest(raw, man, "2026-01-15", clock, required_streams=["control"])
    assert m["completeness"]["complete"], m["completeness"]
    assert m["totals"]["lines"] == 121
    assert m["stats"]["telemetry"]["lines"] == 60
    assert m["stats"]["telemetry"]["lines_by_key"] == {"sensor-01": 60}
    assert verify_files(tmp_path, m) == []
    assert verify_chain(man) == []
    assert manifest_days(man) == ["2026-01-15"]
    assert load_manifest(man, "2026-01-15") == m
    assert manifest_sha256(man, "2026-01-15") is not None

    # Manifests are immutable once written.
    with pytest.raises(FileExistsError):
        build_manifest(raw, man, "2026-01-15", clock)

    # Check sealer version metadata came from package version.
    meta_file = [p for _f, p, s in list_files(raw) if s == SEAL_META][0]
    assert read_json(meta_file)["sealer"] == __version__

    # Flip one byte of a sealed file and ensure verify_files catches it.
    sealed = [p for _f, p, s in list_files(raw) if s == SEALED][0]
    os.chmod(sealed, 0o644)
    with open(sealed, "r+b") as fh:
        fh.seek(10)
        byte = fh.read(1)
        fh.seek(10)
        fh.write(bytes([byte[0] ^ 1]))
    assert verify_files(tmp_path, m)


def test_manifest_detects_missing_lines(tmp_path: Path) -> None:
    clock = FakeClock(T0)
    raw, state, man = tmp_path / "raw", tmp_path / "state", tmp_path / "manifests"
    with RawWriter(raw, state, clock, seq_block=1_000) as w:
        w.append("control", ALL, control_payload("writer_start"))
        for i in range(10):
            w.append("events", "node-1", {"i": i})
            w.append("control", ALL, control_payload("tick"))
        w.flush()
        clock.advance(25 * HOUR_MS)
        w.flush()
    closed = [p for _f, p, s in list_files(raw) if s == CLOSED and "events" in str(p)][0]
    lines = closed.read_bytes().splitlines(keepends=True)
    os.chmod(closed, 0o644)
    closed.write_bytes(b"".join(lines[:3] + lines[4:]))  # drop one line
    seal_pending(raw, level=3, window_log=20)
    m = build_manifest(raw, man, "2026-01-15", clock)
    assert not m["completeness"]["complete"]
    assert len(m["completeness"]["missing_seq"]) == 1


def test_multiday_manifest_hash_chain_and_restart_skips(tmp_path: Path) -> None:
    clock = FakeClock(T0)
    raw, state, man = tmp_path / "raw", tmp_path / "state", tmp_path / "manifests"
    # Day 1, run 1
    with RawWriter(raw, state, clock, seq_block=50) as w:
        w.append("control", ALL, control_payload("writer_start"))
        for i in range(5):
            w.append("telemetry", "sensor-a", {"i": i})
            clock.advance(1_000)
        w.close_all()
    # Day 1, run 2 (restarts mid-day -> skips unused block numbers, allowed at writer_start)
    clock.advance(HOUR_MS)
    with RawWriter(raw, state, clock, seq_block=50) as w:
        w.append("control", ALL, control_payload("writer_start"))
        w.append("telemetry", "sensor-a", {"i": 5})
        w.close_all()
    # Day 2
    clock.t = T0 + DAY_MS
    with RawWriter(raw, state, clock, seq_block=50) as w:
        w.append("control", ALL, control_payload("writer_start"))
        w.append("telemetry", "sensor-a", {"i": 6})
        w.close_all()

    rep = seal_pending(raw, level=3, window_log=20)
    assert not rep.errors
    m1 = build_manifest(raw, man, "2026-01-15", clock, required_streams=["control"])
    m2 = build_manifest(raw, man, "2026-01-16", FakeClock(T0 + 2 * DAY_MS), required_streams=["control"])
    assert m1["completeness"]["complete"], m1["completeness"]
    assert len(m1["completeness"]["restart_skips"]) == 1
    assert m2["completeness"]["complete"], m2["completeness"]
    assert m2["prev"]["day"] == "2026-01-15"
    assert m2["prev"]["sha256"] == manifest_sha256(man, "2026-01-15")
    assert verify_chain(man) == []

    # Tampering with day 1 manifest breaks the hash chain.
    p1 = manifest_path(man, "2026-01-15")
    os.chmod(p1, 0o644)
    p1.write_bytes(p1.read_bytes() + b" ")
    chain_errs = verify_chain(man)
    assert len(chain_errs) == 2  # day 1 sidecar mismatch + day 2 prev link broken


# ---------------------------------------------------------------------------
# Fix 1 regression tests: streaming sealed .jsonl.zst files in TailReader
# ---------------------------------------------------------------------------


def test_tail_reader_streams_sealed_zst_incrementally(tmp_path: Path, clock: FakeClock) -> None:
    """Fix 1: TailReader must stream sealed .zst files in bounded chunks without readall()."""
    raw, state = tmp_path / "raw", tmp_path / "state"
    total = 250
    payload_text = "x" * 1024  # ~256 KiB total uncompressed across 250 events
    with RawWriter(raw, state, clock, seq_block=1_000) as w:
        for i in range(total):
            w.append("telemetry", "sensor-stream", {"i": i, "pad": payload_text})
            clock.advance(10)
        w.close_all()

    rep = seal_pending(raw, level=3, window_log=20)
    assert not rep.errors and len(rep.sealed) == 1

    # Verify source module does not use readall().
    reader_src = Path(__file__).resolve().parents[1] / "rawseal" / "reader.py"
    assert "readall(" not in reader_src.read_text(encoding="utf-8")

    # Tail with a tiny 4 KiB fill budget and small max_events batches.
    collected: list[RawEvent] = []
    with TailReader(raw, state, start_ms=0, fill_bytes=4096) as tail:
        first_batch = tail.poll(max_events=5)
        assert len(first_batch) == 5
        # The sealed file must still be streaming (not read all at once into events deque).
        assert len(tail._files) == 1
        tf = next(iter(tail._files.values()))
        assert tf.state == SEALED
        assert not tf.finished
        assert len(tf.events) < 20  # bounded by fill_bytes, far smaller than total=250
        collected.extend(first_batch)

        while True:
            batch = tail.poll(max_events=25)
            if not batch:
                break
            collected.extend(batch)
        assert not tail._files
        assert len(tail._done) == 1

    assert len(collected) == total
    assert [e.seq for e in collected] == list(range(1, total + 1))
    assert [e.payload["i"] for e in collected] == list(range(total))


def test_tail_reader_sealed_oversized_line_with_small_fill_bytes(
    tmp_path: Path, clock: FakeClock
) -> None:
    """Fix 1 edge case: a single 2 MiB event line still streams cleanly when fill_bytes is small."""
    raw, state = tmp_path / "raw", tmp_path / "state"
    big = "A" * (2 * 1024 * 1024)
    with RawWriter(raw, state, clock, seq_block=100) as w:
        w.append("blobs", "node-1", {"blob": big})
        w.append("blobs", "node-1", {"blob": "small"})
        w.close_all()
    rep = seal_pending(raw, level=3, window_log=20)
    assert not rep.errors

    with TailReader(raw, state, start_ms=0, fill_bytes=4096) as tail:
        evs = tail.poll(max_events=10)
        assert len(evs) == 2
        assert len(evs[0].payload["blob"]) == 2 * 1024 * 1024
        assert evs[1].payload["blob"] == "small"


def test_tail_file_open_order_has_no_duplicate_part(tmp_path: Path) -> None:
    """Ensure _TailFile handles missing files cleanly without redundant part checks."""
    fid = RawFileId("2026-01-15", "00", "telemetry", "sensor-01")
    tf = _TailFile(tmp_path / "raw", fid)
    assert tf._open() is False
    tf.close()


# ---------------------------------------------------------------------------
# Sealer metadata for lines larger than the read buffer
# ---------------------------------------------------------------------------


def test_sealer_handles_2mib_lines_at_file_boundaries(tmp_path: Path, clock: FakeClock) -> None:
    """Check seal metadata for 2 MiB first, last, and single lines."""
    raw, state, man = tmp_path / "raw", tmp_path / "state", tmp_path / "manifests"
    two_mib = "Z" * (2 * 1024 * 1024)

    with RawWriter(raw, state, clock, seq_block=100) as w:
        # File 1: single 2 MiB line
        e_single = w.append("large_single", "k1", {"data": two_mib})
        clock.advance(1_000)
        # File 2: 2 MiB first line + small middle + 2 MiB last line
        e_first = w.append("large_edges", "k2", {"data": two_mib, "pos": "first"})
        clock.advance(1_000)
        w.append("large_edges", "k2", {"data": "tiny", "pos": "mid"})
        clock.advance(1_000)
        e_last = w.append("large_edges", "k2", {"data": two_mib, "pos": "last"})
        w.close_all()

    # Seal both files and verify metadata + manifest + round-trip read.
    rep = seal_pending(raw, level=1, window_log=20)
    assert not rep.errors and len(rep.sealed) == 2

    meta_single = read_json(RawFileId("2026-01-15", "00", "large_single", "k1").seal_meta_path(raw))
    assert (meta_single["first_seq"], meta_single["last_seq"], meta_single["lines"]) == (
        e_single.seq,
        e_single.seq,
        1,
    )
    assert (meta_single["first_t"], meta_single["last_t"]) == (e_single.t, e_single.t)
    meta_edges = read_json(RawFileId("2026-01-15", "00", "large_edges", "k2").seal_meta_path(raw))
    assert (meta_edges["first_seq"], meta_edges["last_seq"], meta_edges["lines"]) == (
        e_first.seq,
        e_last.seq,
        3,
    )
    assert (meta_edges["first_t"], meta_edges["last_t"]) == (e_first.t, e_last.t)

    manifest = build_manifest(raw, man, "2026-01-15", FakeClock(T0 + DAY_MS))
    assert manifest["completeness"]["complete"], manifest["completeness"]
    assert verify_files(tmp_path, manifest) == []

    # Also verify writer recovery on a 2 MiB line in a new day’s .part file.
    clock.t = T0 + DAY_MS
    with RawWriter(raw, state, clock, seq_block=100) as w2:
        e_rec = w2.append("large_single", "k1", {"data": two_mib})
        w2.flush()
        assert w2._instance is not None and w2._raw_instance is not None
        w2._instance.close()
        w2._raw_instance.close()
    with RawWriter(raw, state, clock, seq_block=100) as w3:
        assert w3.recovery.max_seq >= e_rec.seq


# ---------------------------------------------------------------------------
# Fix 3 regression tests: data-driven streams, validation, and manifest hooks
# ---------------------------------------------------------------------------


def test_dynamic_streams_and_optional_allowlist(tmp_path: Path, clock: FakeClock) -> None:
    """Fix 3: stream names are discovered from disk or configured, never hard-coded."""
    raw, state, man = tmp_path / "raw", tmp_path / "state", tmp_path / "manifests"

    # Stream and key validation
    assert validate_stream("telemetry_v2") == "telemetry_v2"
    assert validate_stream("a-0_9") == "a-0_9"
    for bad_stream in ("", "UPPER", "has/slash", "../escape", "space here", "a" * 65):
        with pytest.raises(ValueError):
            validate_stream(bad_stream)

    assert validate_key("BRK.B") == "BRK.B"
    assert validate_key("sensor-01:east") == "sensor-01:east"
    for bad_key in ("", ".", "..", "a/b", "a\\b", "../etc", "a" * 129):
        with pytest.raises(ValueError):
            validate_key(bad_key)

    # Writer with optional stream allowlist rejects unlisted streams.
    with RawWriter(raw, state, clock, seq_block=100, streams=["alpha_1", "beta-2"]) as w:
        w.append("alpha_1", "unit.1", {"v": 1})
        w.append("beta-2", "unit.2", {"v": 2})
        with pytest.raises(ValueError, match="not in allowed_streams"):
            w.append("gamma_3", "unit.3", {"v": 3})
        w.close_all()

    # Without allowlist, arbitrary valid streams can be added and auto-discovered.
    with RawWriter(raw, state, clock, seq_block=100) as w:
        w.append("gamma_3", "unit.3", control_payload("custom_boot"))
        w.append("gamma_3", "unit.3", {"v": 3})
        w.close_all()

    assert discover_streams(raw) == ["alpha_1", "beta-2", "gamma_3"]
    assert days_present(raw) == ["2026-01-15"]
    assert len(readable_files(raw)) == 3

    # Non-stream directories and malformed paths are ignored by parse_path / discover_streams.
    (raw / "INVALID_UPPER").mkdir()
    assert discover_streams(raw) == ["alpha_1", "beta-2", "gamma_3"]
    assert parse_path(raw / "alpha_1" / "unit.1" / "2026-01-15" / "25.jsonl") is None

    rep = seal_pending(raw, level=3, window_log=20)
    assert not rep.errors and len(rep.sealed) == 3

    # Custom restart_event + required_streams in manifest without any hardcoded "sys" stream.
    m = build_manifest(
        raw,
        man,
        "2026-01-15",
        FakeClock(T0 + DAY_MS),
        write=False,
        required_streams=["gamma_3"],
        restart_stream="gamma_3",
        restart_event="custom_boot",
    )
    assert m["completeness"]["complete"], m["completeness"]
    assert len(m["completeness"]["restarts"]) == 1
    assert len(m["completeness"]["restart_skips"]) == 1
    assert set(m["stats"]) == {"alpha_1", "beta-2", "gamma_3"}

    # Requiring a stream missing from hour 00 marks manifest incomplete.
    m_missing = build_manifest(
        raw,
        man,
        "2026-01-15",
        FakeClock(T0 + DAY_MS),
        write=False,
        required_streams=["heartbeat"],
        restart_event="custom_boot",
    )
    assert not m_missing["completeness"]["complete"]
    assert m_missing["completeness"]["missing_required_hours"] == {"heartbeat": ["00"]}


def test_manifest_reports_record_limit_separately(tmp_path: Path, clock: FakeClock) -> None:
    from rawseal.manifest import _scan, _ScannedFile

    raw = tmp_path / "raw"
    with RawWriter(raw, tmp_path / "state", clock, seq_block=100) as writer:
        writer.append("telemetry", "s1", "x" * 256)
        writer.close_all()
    fid = RawFileId("2026-01-15", "00", "telemetry", "s1")
    seal_file(raw, fid, level=3, window_log=20, clock=clock)
    problems: list[str] = []
    list(_scan(fid, fid.sealed_path(raw), lambda *_: False, _ScannedFile(), problems, 128))
    assert len(problems) == 1
    assert "record exceeds the 128-byte limit" in problems[0]
    assert "decompression failed" not in problems[0]


def test_seal_uses_size_of_open_file(
    tmp_path: Path, clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "raw"
    with RawWriter(raw, tmp_path / "state", clock, seq_block=100) as writer:
        writer.append("telemetry", "s1", {"v": 1})
        writer.close_all()
    fid = RawFileId("2026-01-15", "00", "telemetry", "s1")
    closed = fid.closed_path(raw)
    size = closed.stat().st_size
    getsize = os.path.getsize
    monkeypatch.setattr(os.path, "getsize", lambda path: size + 1 if path == closed else getsize(path))
    result = seal_file(raw, fid, level=3, window_log=20, clock=clock)
    assert result["content_bytes"] == size


def test_oldest_pending_age_uses_day_and_hour(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    pending = [
        SimpleNamespace(day="2026-01-16", hour="00", stream="beta"),
        SimpleNamespace(day="2026-01-15", hour="23", stream="alpha"),
        SimpleNamespace(day="2026-01-15", hour="21", stream="zeta"),
        SimpleNamespace(day="2026-01-15", hour="22", stream="delta"),
    ]
    monkeypatch.setattr("rawseal.sealer.pending_hours", lambda raw_dir, streams=None: pending)

    assert oldest_pending_age_ms(tmp_path, T0 + DAY_MS + HOUR_MS) == 3 * HOUR_MS
    assert oldest_pending_age_ms(tmp_path, T0) == 0
    pending.clear()
    assert oldest_pending_age_ms(tmp_path, T0) is None


def test_sealer_crash_repair_and_status(tmp_path: Path, clock: FakeClock) -> None:
    raw, state = tmp_path / "raw", tmp_path / "state"
    with RawWriter(raw, state, clock, seq_block=100) as w:
        w.append("telemetry", "s1", {"v": 1})
        w.append("telemetry", "s2", {"v": 2})
        w.close_all()

    assert len(pending_hours(raw)) == 2
    assert oldest_pending_age_ms(raw, T0 + 2 * HOUR_MS) == HOUR_MS

    # Create a leftover .tmp file and verify seal_pending cleans it up.
    fid1 = RawFileId("2026-01-15", "00", "telemetry", "s1")
    tmp_file = fid1.sealed_path(raw).with_name("00.jsonl.zst.tmp")
    tmp_file.write_bytes(b"partial")

    # Seal only 1 file with max_files=1.
    rep1 = seal_pending(raw, level=3, window_log=20, clock=clock, max_files=1)
    assert not rep1.errors
    assert len(rep1.sealed) == 1
    assert any("removed 00.jsonl.zst.tmp" in r for r in rep1.repaired)
    assert not tmp_file.exists()

    # Simulate crash after writing sealed + seal.json but before unlinking closed.
    fid2 = RawFileId("2026-01-15", "00", "telemetry", "s2")
    closed2_bytes = fid2.closed_path(raw).read_bytes()
    seal_file(raw, fid2, level=3, window_log=20, clock=clock)
    fid2.closed_path(raw).write_bytes(closed2_bytes)  # restore closed copy
    rep2 = seal_pending(raw, level=3, window_log=20, clock=clock)
    assert not rep2.errors
    assert any("removed verified closed copy" in r for r in rep2.repaired)
    assert not fid2.closed_path(raw).exists()

    # Simulate unverified sealed file without seal.json alongside closed copy -> redone.
    fid3 = RawFileId("2026-01-15", "01", "telemetry", "s1")
    fid3.dir(raw).mkdir(parents=True, exist_ok=True)
    ev3 = RawEvent(seq=10, t=T0 + HOUR_MS, stream="telemetry", key="s1", payload={"v": 3})
    fid3.closed_path(raw).write_bytes(encode(ev3))
    fid3.sealed_path(raw).write_bytes(b"stale")
    rep3 = seal_pending(raw, level=3, window_log=20, clock=clock)
    assert not rep3.errors
    assert any("unverified sealed copy redone" in r for r in rep3.repaired)
    assert len(rep3.sealed) == 1
    assert count_lines_bytes(fid3.sealed_path(raw), SEALED) == (1, len(encode(ev3)))

    st = status_dict(rep3, raw, clock.now_ms(), {})
    assert st["sealed"] == 1 and st["pending"] == 0 and st["oldest_pending_age_ms"] is None

    # Closed file without trailing newline fails with SealError.
    fid_bad = RawFileId("2026-01-15", "02", "telemetry", "s1")
    fid_bad.closed_path(raw).write_bytes(b'{"seq":11,"t":1}')
    with pytest.raises(SealError):
        seal_file(raw, fid_bad, level=3, window_log=20, clock=clock)


def test_iter_lines_and_fsutil_edge_cases(tmp_path: Path) -> None:
    p = tmp_path / "sample.bin"
    atomic_write_bytes(p, b"hello\n", mode=0o644)
    digest, size = sha256_file(p)
    assert size == 6 and len(digest) == 64

    # Closed file missing trailing newline raises ValueError in iter_lines.
    bad_closed = tmp_path / "00.jsonl"
    bad_closed.write_bytes(b'{"seq":1,"t":1}')
    with pytest.raises(ValueError):
        list(iter_lines(bad_closed, CLOSED))

    # Open part file silently ignores trailing incomplete line.
    part = tmp_path / "00.jsonl.part"
    part.write_bytes(b'{"seq":1,"t":1}\n{"seq":2,"t":')
    assert list(iter_lines(part, PART)) == [b'{"seq":1,"t":1}']


def test_sha256_file_refuses_symlinks(tmp_path: Path) -> None:
    target = tmp_path / "target.bin"
    target.write_bytes(b"sealed bytes")
    link = tmp_path / "linked.zst"
    link.symlink_to(target)
    with pytest.raises(OSError, match="symlink"):
        sha256_file(link)
    assert sha256_file(target)[1] == len(b"sealed bytes")


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="FIFOs are POSIX-only")
def test_sha256_file_refuses_fifo_without_blocking(tmp_path: Path) -> None:
    fifo = tmp_path / "pipe.zst"
    os.mkfifo(fifo)
    with pytest.raises(OSError, match="not a regular file"):
        sha256_file(fifo)


def test_second_writer_on_the_same_raw_dir_is_refused_with_another_state_dir(
    tmp_path: Path, clock: FakeClock
) -> None:
    """Two writers must not share a raw directory, even with separate state directories."""
    raw = tmp_path / "raw"
    w = RawWriter(raw, tmp_path / "state-a", clock, seq_block=4)
    w.append("logs", ALL, {"n": 1})
    w.flush()
    part_before = sorted(p.read_bytes() for p in raw.rglob("*.part"))
    with pytest.raises(InstanceLocked):
        RawWriter(raw, tmp_path / "state-b", clock, seq_block=4)
    # The refused writer must not have touched the first writer's files or kept a lock.
    assert sorted(p.read_bytes() for p in raw.rglob("*.part")) == part_before
    w.append("logs", ALL, {"n": 2})
    w.close()
    RawWriter(raw, tmp_path / "state-b", clock, seq_block=4).close()


def test_refused_raw_lock_does_not_leave_the_state_lock_held(
    tmp_path: Path, clock: FakeClock
) -> None:
    w = RawWriter(tmp_path / "raw-a", tmp_path / "state", clock, seq_block=4)
    with pytest.raises(InstanceLocked):
        RawWriter(tmp_path / "raw-a", tmp_path / "state", clock, seq_block=4)
    w.close()
    # After a refusal on the state lock, the raw lock of the refused writer is released too.
    w2 = RawWriter(tmp_path / "raw-b", tmp_path / "state-2", clock, seq_block=4)
    with pytest.raises(InstanceLocked):
        RawWriter(tmp_path / "raw-c", tmp_path / "state-2", clock, seq_block=4)
    RawWriter(tmp_path / "raw-c", tmp_path / "state-3", clock, seq_block=4).close()
    w2.close()


def _sealed_with_closed_copy(tmp_path: Path) -> tuple[Path, RawFileId, bytes, FakeClock]:
    raw = tmp_path / "raw"
    clock = FakeClock(T0 + 2 * HOUR_MS)
    fid = RawFileId("2026-01-15", "00", "telemetry", "s1")
    fid.dir(raw).mkdir(parents=True)
    ev = RawEvent(seq=1, t=T0, stream="telemetry", key="s1", payload={"v": 1})
    fid.closed_path(raw).write_bytes(encode(ev))
    closed = fid.closed_path(raw).read_bytes()
    seal_file(raw, fid, level=3, window_log=20, clock=clock)
    fid.closed_path(raw).write_bytes(closed)  # crash before the closed copy was removed
    return raw, fid, closed, clock


def test_damaged_sealed_copy_is_redone_from_a_matching_closed_file(tmp_path: Path) -> None:
    raw, fid, closed, clock = _sealed_with_closed_copy(tmp_path)
    sealed = fid.sealed_path(raw)
    damaged = sealed.read_bytes()[:-4]
    sealed.chmod(0o644)
    sealed.write_bytes(damaged)
    rep = seal_pending(raw, level=3, window_log=20, clock=clock)
    assert not rep.errors
    assert any("damaged sealed copy redone" in r for r in rep.repaired)
    assert rep.sealed == [fid.rel_sealed()]
    assert not fid.closed_path(raw).exists()
    assert count_lines_bytes(sealed, SEALED) == (1, len(closed))


def test_closed_file_that_differs_from_seal_meta_keeps_both(tmp_path: Path) -> None:
    raw, fid, closed, clock = _sealed_with_closed_copy(tmp_path)
    fid.closed_path(raw).write_bytes(closed.replace(b'"v":1', b'"v":2'))
    rep = seal_pending(raw, level=3, window_log=20, clock=clock)
    assert any("both kept" in e for e in rep.errors)
    assert fid.closed_path(raw).exists() and fid.sealed_path(raw).exists()


def test_open_part_counts_blank_lines_without_changing_reader_results(
    tmp_path: Path, clock: FakeClock
) -> None:
    raw, state = tmp_path / "raw", tmp_path / "state"
    fid = RawFileId("2026-01-15", "00", "telemetry", "s1")
    path = fid.part_path(raw)
    with RawWriter(raw, state, clock) as writer:
        first = writer.append("telemetry", "s1", {"n": 1})
        writer.flush()
        second = RawEvent(seq=first.seq + 1, t=first.t, stream="telemetry", key="s1", payload={"n": 2})
        first_line, second_line = encode(first), encode(second)
        complete = first_line + b"\n" + second_line
        path.write_bytes(complete + b'{"partial":')

        assert count_lines_bytes(path, PART) == (3, len(complete))
        assert list(iter_lines(path, PART)) == [first_line[:-1], second_line[:-1]]
        assert list(iter_events(raw)) == [first, second]
        assert list(iter_events(raw, state_dir=state)) == [first]
        with TailReader(raw, state, start_ms=0) as tail:
            assert tail.poll() == [first]


def test_open_part_reports_damaged_record_on_its_physical_line(tmp_path: Path) -> None:
    raw = tmp_path / "raw"
    path = RawFileId("2026-01-15", "00", "telemetry", "s1").part_path(raw)
    path.parent.mkdir(parents=True)
    path.write_bytes(b"\n\nnot JSON\n")

    with pytest.raises(DamagedRecord) as error:
        list(iter_events(raw))
    assert error.value.source == path
    assert error.value.line_number == 3
