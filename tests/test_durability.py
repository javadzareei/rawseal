"""Regression checks for terminal writer errors, finalized manifests, and bounded reads."""

from __future__ import annotations

import errno
import json
import os
import stat
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event

import pytest

import rawseal.reader as reader_module
import rawseal.seq as seq_module
import rawseal.writer as writer_module
from rawseal import FakeClock, RawWriter, build_manifest, iter_events, seal_pending, verify_chain
from rawseal.cli import main
from rawseal.manifest import NotReady
from rawseal.seq import SeqAllocator
from rawseal.timeutil import DAY_MS, HOUR_MS, day_start_ms

DAY = "2026-01-15"
START = day_start_ms(DAY)


@pytest.mark.parametrize("method", ["close", "close_all"])
def test_shutdown_closes_append_gate(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, method: str) -> None:
    writer = RawWriter(tmp_path / "raw", tmp_path / "state", FakeClock(START))
    first = writer.append("telemetry", "sensor", 1)
    started, resume = Event(), Event()
    original = writer._write_locked

    def write(work, marker):
        started.set()
        assert resume.wait(5)
        original(work, marker)

    with monkeypatch.context() as patches, ThreadPoolExecutor() as pool:
        patches.setattr(writer, "_write_locked", write)
        future = pool.submit(getattr(writer, method))
        assert started.wait(5)
        try:
            with pytest.raises(ValueError, match="clos"):
                writer.append("telemetry", "sensor", 2)
        finally:
            resume.set()
        future.result(timeout=5)
    writer.close()
    assert [e.seq for e in iter_events(tmp_path / "raw")] == [first.seq]


@pytest.mark.parametrize("failure", ["short_then_full", "full", "file_sync", "dir_sync"])
def test_event_io_failure_is_terminal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str,
) -> None:
    root = tmp_path / "raw"
    state = tmp_path / "state"
    writer = RawWriter(root, state, FakeClock(START))
    writer.append("telemetry", "sensor", {"sample": 1})
    event_fd = next(iter(writer._files.values())).fd
    real_write = os.write
    real_fsync = os.fsync
    partial = False

    def write(fd: int, data: bytes) -> int:
        nonlocal partial
        if fd != event_fd:
            return real_write(fd, data)
        if failure == "short_then_full" and not partial:
            partial = True
            return real_write(fd, data[:4])
        raise OSError(errno.ENOSPC, "fixture: disk full")

    def sync(fd: int) -> None:
        if fd == event_fd:
            raise OSError(errno.EIO, "fixture: sync failed")
        real_fsync(fd)

    with monkeypatch.context() as patches:
        if failure in ("short_then_full", "full"):
            patches.setattr(writer_module.os, "write", write)
        elif failure == "file_sync":
            patches.setattr(writer_module, "full_fsync", sync)
        else:
            def fail_dir(path: Path) -> None:
                raise OSError(errno.EIO, "fixture: directory sync failed")

            patches.setattr(writer_module, "fsync_dir", fail_dir)

        with pytest.raises(OSError):
            writer.close_all()
    try:
        with pytest.raises(ValueError, match="failed"):
            writer.append("telemetry", "sensor", {"sample": 2}, t=START + HOUR_MS)
        with pytest.raises(ValueError, match="failed"):
            writer.flush()
        if failure == "dir_sync":
            # The line was written and synced before the hour file was closed, so the
            # marker already covers it; only the rename of the closed hour failed.
            assert json.loads((state / "flushed.json").read_text(encoding="utf-8"))["seq"] == 1
        else:
            assert not (state / "flushed.json").exists()
    finally:
        with pytest.raises(ValueError, match="not written"):
            writer.close()
    with RawWriter(root, state, FakeClock(START + HOUR_MS)) as restarted:
        assert restarted.append("telemetry", "sensor", {"sample": 3}).seq > 1


def test_sequence_reservation_persists_before_issue(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "seq_hwm"
    allocator = SeqAllocator(path, 4)
    with monkeypatch.context() as patches:
        def fail(*args, **kwargs):
            raise OSError(errno.ENOSPC, "fixture: reservation full")

        patches.setattr(seq_module, "atomic_write_bytes", fail)
        with pytest.raises(OSError):
            allocator.next()
        writer = RawWriter(tmp_path / "raw", tmp_path / "state", FakeClock(START))
        try:
            with pytest.raises(OSError):
                writer.append("telemetry", "sensor", 1)
            with pytest.raises(ValueError, match="failed"):
                writer.append("telemetry", "sensor", 2)
        finally:
            with pytest.raises(ValueError, match="not written"):
                writer.close()
    number = allocator.next()
    assert SeqAllocator(path, 4).next() > number


def test_sequence_mismatch_stops_writer(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A mismatched allocation must never reach the buffer, even under python -O."""
    raw, state = tmp_path / "raw", tmp_path / "state"
    writer = RawWriter(raw, state, FakeClock(START))
    first = writer.append("telemetry", "sensor", 1)
    writer.flush()
    allocate = writer.seq.next
    monkeypatch.setattr(writer.seq, "next", lambda: allocate() + 1)

    try:
        with pytest.raises(RuntimeError, match="sequence mismatch"):
            writer.append("telemetry", "sensor", 2)
        assert writer.last_seq == first.seq
        assert writer.lines_written == 1
        with pytest.raises(ValueError, match="failed"):
            writer.flush()
    finally:
        with pytest.raises(ValueError, match="not written"):
            writer.close()

    assert [event.seq for event in iter_events(raw)] == [first.seq]


def record_day(root: Path, when: int = START) -> None:
    clock = FakeClock(when)
    with RawWriter(root / "raw", root / "state", clock) as writer:
        writer.append("telemetry", "sensor", {"temperature": 12})
        writer.close_all()
    assert not seal_pending(root / "raw", level=3, window_log=20).errors


def test_current_day_and_unsealed_files_require_provisional(tmp_path: Path) -> None:
    raw, manifests = tmp_path / "raw", tmp_path / "manifests"
    record_day(tmp_path)
    with pytest.raises(NotReady, match="UTC"):
        build_manifest(raw, manifests, DAY, FakeClock(START))
    path = manifests / f"{DAY}.provisional.json"
    assert build_manifest(raw, manifests, DAY, FakeClock(START), provisional=True)["provisional"]
    assert path.exists()
    sidecar = path.with_suffix(".json.sha256")
    sidecar.unlink()
    assert build_manifest(raw, manifests, DAY, FakeClock(START), provisional=True)["provisional"]
    assert sidecar.exists()
    assert not (manifests / f"{DAY}.json").exists()

    with RawWriter(raw, tmp_path / "state", FakeClock(START + HOUR_MS)) as writer:
        writer.append("telemetry", "sensor", 2)
    with pytest.raises(NotReady, match="unsealed"):
        build_manifest(raw, manifests, DAY, FakeClock(START + DAY_MS))
    assert build_manifest(raw, manifests, DAY, FakeClock(START + DAY_MS), provisional=True, write=False)


def test_strict_refuses_publication_and_verifies_coverage(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    assert main(["manifest", "--store", str(tmp_path), "--day", DAY,
                 "--required-stream", "telemetry", "--strict"]) == 1
    assert not (tmp_path / "manifests" / f"{DAY}.json").exists()
    record_day(tmp_path)
    build_manifest(tmp_path / "raw", tmp_path / "manifests", DAY, FakeClock(START + DAY_MS))
    separate = tmp_path / "separate"
    record_day(separate, START + HOUR_MS)
    for path in (separate / "raw" / "telemetry").rglob("01.*"):
        target = tmp_path / "raw" / path.relative_to(separate / "raw")
        target.write_bytes(path.read_bytes())
    capsys.readouterr()
    assert main(["verify", "--store", str(tmp_path), "--strict", "--json"]) == 1
    result = json.loads(capsys.readouterr().out)
    assert result["checksums_ok"] and not result["complete"]
    assert any("01.jsonl.zst" in issue for issue in result["coverage_problems"])


def test_missing_manifest_sidecar_is_recoverable_without_overwriting(tmp_path: Path) -> None:
    record_day(tmp_path)
    raw, manifests = tmp_path / "raw", tmp_path / "manifests"
    clock = FakeClock(START + DAY_MS)
    original = build_manifest(raw, manifests, DAY, clock)
    path = manifests / f"{DAY}.json"
    before = path.stat().st_ino
    sidecar = path.with_suffix(".json.sha256")
    sidecar.unlink()
    assert build_manifest(raw, manifests, DAY, clock) == original
    assert path.stat().st_ino == before
    assert verify_chain(manifests) == []
    with pytest.raises(FileExistsError):
        build_manifest(raw, manifests, DAY, clock)


def test_replay_reopens_hour_after_sealing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    raw = tmp_path / "raw"
    with RawWriter(raw, tmp_path / "state", FakeClock(START)) as writer:
        writer.append("telemetry", "sensor", 1)
        writer.close_all()
    original = reader_module.files_by_hour

    def seal_between_listing_and_open(*args, **kwargs):
        files = original(*args, **kwargs)
        assert not seal_pending(raw, level=3, window_log=20).errors
        return files

    monkeypatch.setattr(reader_module, "files_by_hour", seal_between_listing_and_open)
    assert [event.seq for event in iter_events(raw)] == [1]


def test_restart_repairs_read_only_current_part(tmp_path: Path) -> None:
    raw, state, clock = tmp_path / "raw", tmp_path / "state", FakeClock(START)
    with RawWriter(raw, state, clock) as writer:
        writer.append("telemetry", "sensor", 1)
    part = next(raw.rglob("*.part"))
    part.chmod(0o444)
    with RawWriter(raw, state, clock) as writer:
        assert stat.S_IMODE(part.stat().st_mode) & stat.S_IWUSR
        writer.append("telemetry", "sensor", 2)
    assert [event.payload for event in iter_events(raw)] == [1, 2]


def test_configurable_record_limit_for_reading_and_sealing(tmp_path: Path) -> None:
    raw = tmp_path / "raw"
    with RawWriter(raw, tmp_path / "state", FakeClock(START)) as writer:
        writer.append("telemetry", "sensor", "x" * 256)
        writer.close_all()
    with pytest.raises(ValueError, match="record.*limit"):
        list(iter_events(raw, max_record_bytes=128))
    report = seal_pending(raw, level=3, window_log=20, max_record_bytes=128)
    assert report.errors and "record" in report.errors[0]
    assert len(list(iter_events(raw, max_record_bytes=512))) == 1


def test_short_writes_finish_before_durable_marker(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    raw, state = tmp_path / "raw", tmp_path / "state"
    with RawWriter(raw, state, FakeClock(START)) as writer:
        event = writer.append("telemetry", "sensor", {"value": 1})
        fd = next(iter(writer._files.values())).fd
        real = os.write
        writes = 0

        def short_write(target, data):
            nonlocal writes
            if target == fd:
                writes += 1
                data = data[:7]
            return real(target, data)

        with monkeypatch.context() as patches:
            patches.setattr(writer_module.os, "write", short_write)
            writer.flush()
        assert writes > 1
        assert writer.flushed_seq == event.seq
    assert list(iter_events(raw)) == [event]


def test_finalization_rejects_a_later_append_to_the_same_day(tmp_path: Path) -> None:
    record_day(tmp_path)
    raw, state = tmp_path / "raw", tmp_path / "state"
    build_manifest(raw, tmp_path / "manifests", DAY, FakeClock(START + DAY_MS))
    with RawWriter(raw, state, FakeClock(START + HOUR_MS), max_future_ms=None) as writer:
        with pytest.raises(FileExistsError, match="finalized"):
            writer.append("telemetry", "sensor2", "old hour")
        writer.append("telemetry", "sensor2", "new day", t=START + DAY_MS)


def test_existing_ownership_user_can_change_group(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace

    import rawseal.sealer as sealer_module
    from rawseal.paths import file_id
    from rawseal.sealer import Ownership, lock_files

    record_day(tmp_path)
    raw = tmp_path / "raw"
    fid = file_id("telemetry", "sensor", START)
    real_fstat = os.fstat
    changes: list[tuple[int, int]] = []
    fake_groups = {}
    uid = os.geteuid()
    gid = os.getegid() + 1

    def fchown(fd: int, owner: int, group: int) -> None:
        changes.append((owner, group))
        st = real_fstat(fd)
        fake_groups[st.st_ino] = group

    def fstat(fd: int):
        st = real_fstat(fd)
        return SimpleNamespace(
            st_uid=st.st_uid, st_mode=st.st_mode, st_gid=fake_groups.get(st.st_ino, st.st_gid),
        )

    class FileSystem:
        def __getattr__(self, name: str):
            return getattr(os, name)

    filesystem = FileSystem()
    filesystem.fstat = fstat
    filesystem.fchown = fchown
    monkeypatch.setattr(sealer_module, "os", filesystem)
    lock_files(fid, raw, Ownership(uid, gid))
    assert changes.count((uid, gid)) == 5


def test_recovery_validates_content_before_restoring_sidecar(tmp_path: Path) -> None:
    record_day(tmp_path)
    raw, manifests = tmp_path / "raw", tmp_path / "manifests"
    clock = FakeClock(START + DAY_MS)
    build_manifest(raw, manifests, DAY, clock)
    path = manifests / f"{DAY}.json"
    sidecar = path.with_suffix(".json.sha256")
    sidecar.unlink()
    sealed = next(raw.rglob("*.zst"))
    sealed.chmod(0o644)
    with sealed.open("ab") as fh:
        fh.write(b"changed")
    with pytest.raises(NotReady, match="differs|verified"):
        build_manifest(raw, manifests, DAY, clock)
    assert not sidecar.exists()


def test_publishing_removes_temp_files_left_by_a_crashed_write(tmp_path: Path) -> None:
    record_day(tmp_path)
    raw, manifests = tmp_path / "raw", tmp_path / "manifests"
    manifests.mkdir()
    stale = manifests / f"{DAY}.json.k3j9x2.tmp"
    stale.write_bytes(b"partial")
    build_manifest(raw, manifests, DAY, FakeClock(START + DAY_MS))
    assert not stale.exists()
    assert verify_chain(manifests) == []
