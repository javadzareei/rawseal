"""Regression checks for file-handle checks, the durable read horizon, and seal repairs."""

from __future__ import annotations

import errno
import io
import json
import os
from pathlib import Path

import pytest
import zstandard

import rawseal.fsutil as fsutil_module
import rawseal.writer as writer_module
from rawseal import FakeClock, RawWriter, iter_events, seal_pending
from rawseal.cli import main
from rawseal.fsutil import full_fsync
from rawseal.paths import file_id
from rawseal.sealer import SEALER_LOCK_NAME, seal_file
from rawseal.timeutil import HOUR_MS, day_start_ms
from rawseal.writer import MARKER_NAME, check_marker, recover_parts, write_marker
from rawseal.zst import MAX_WINDOW_LOG, decompressor, seal_compressor

DAY = "2026-01-15"
START = day_start_ms(DAY)


def _closed_hour(tmp_path: Path) -> tuple[Path, Path]:
    raw, state = tmp_path / "raw", tmp_path / "state"
    with RawWriter(raw, state, FakeClock(START)) as writer:
        writer.append("telemetry", "sensor", {"n": 1})
        writer.append("telemetry", "sensor", {"n": 2})
        writer.close_all()
    return raw, state


def test_full_fsync_falls_back_to_fsync(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []
    monkeypatch.setattr(fsutil_module.fcntl, "F_FULLFSYNC", 51, raising=False)

    def refuse(fd: int, cmd: int, *args: object) -> int:
        calls.append("fcntl")
        raise OSError(errno.ENOTSUP, "fixture: not supported")

    real_fsync = os.fsync

    def fsync(fd: int) -> None:
        calls.append("fsync")
        real_fsync(fd)

    monkeypatch.setattr(fsutil_module.fcntl, "fcntl", refuse)
    monkeypatch.setattr(fsutil_module.os, "fsync", fsync)
    with open(tmp_path / "f", "wb") as fh:
        full_fsync(fh.fileno())
    assert calls == ["fcntl", "fsync"]


def test_writer_startup_refuses_a_symlinked_part_file(tmp_path: Path) -> None:
    raw, state = tmp_path / "raw", tmp_path / "state"
    target = tmp_path / "elsewhere.txt"
    target.write_bytes(b"")
    part = file_id("telemetry", "sensor", START).part_path(raw)
    part.parent.mkdir(parents=True)
    part.symlink_to(target)
    with pytest.raises(OSError, match="symlink"):
        RawWriter(raw, state, FakeClock(START))
    assert target.read_bytes() == b""


def test_recovery_refuses_a_symlinked_part_file(tmp_path: Path) -> None:
    raw = tmp_path / "raw"
    target = tmp_path / "elsewhere.jsonl"
    target.write_bytes(b'{"seq":1,"t":1}\npartial')
    part = file_id("telemetry", "sensor", START).part_path(raw)
    part.parent.mkdir(parents=True)
    part.symlink_to(target)
    with pytest.raises(OSError, match="symlink"):
        recover_parts(raw, START)
    assert target.read_bytes() == b'{"seq":1,"t":1}\npartial'


def test_far_future_timestamps_are_refused(tmp_path: Path) -> None:
    with RawWriter(tmp_path / "raw", tmp_path / "state", FakeClock(START)) as writer:
        with pytest.raises(ValueError, match="ahead of the clock"):
            writer.append("telemetry", "sensor", 1, t=START + 2 * HOUR_MS)
        ev = writer.append("telemetry", "sensor", 2, t=START + HOUR_MS)
        assert ev.seq == 1 and ev.t == START + HOUR_MS
    with pytest.raises(ValueError, match="max_future_ms"):
        RawWriter(tmp_path / "raw2", tmp_path / "state2", FakeClock(START), max_future_ms=-1)
    with RawWriter(tmp_path / "raw3", tmp_path / "state3", FakeClock(START), max_future_ms=None) as w:
        assert w.append("telemetry", "sensor", 3, t=START + 48 * HOUR_MS).t == START + 48 * HOUR_MS


def test_close_after_a_failed_write_raises_but_releases_locks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw, state = tmp_path / "raw", tmp_path / "state"
    writer = RawWriter(raw, state, FakeClock(START))
    writer.append("telemetry", "sensor", 1)

    def fail(fd: int) -> None:
        raise OSError(errno.EIO, "fixture: sync failed")

    with monkeypatch.context() as patches:
        patches.setattr(writer_module, "full_fsync", fail)
        with pytest.raises(OSError, match="sync failed"):
            writer.flush()
    with pytest.raises(ValueError, match="not written"):
        writer.close()
    writer.close()  # second call is a no-op
    RawWriter(raw, state, FakeClock(START)).close()  # locks were released


def test_context_exit_keeps_the_original_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def fail(fd: int) -> None:
        raise OSError(errno.EIO, "fixture: sync failed")

    with (
        pytest.raises(OSError, match="sync failed"),
        RawWriter(tmp_path / "raw", tmp_path / "state", FakeClock(START)) as writer,
    ):
        writer.append("telemetry", "sensor", 1)
        with monkeypatch.context() as patches:
            patches.setattr(writer_module, "full_fsync", fail)
            writer.flush()
    RawWriter(tmp_path / "raw", tmp_path / "state", FakeClock(START)).close()


@pytest.mark.parametrize(
    ("content", "reason"),
    [
        (b"{not json", "not valid JSON"),
        (b"[1, 2]", "not a JSON object"),
        (b'{"seq": "7", "t": 1}', "'seq' is not an integer"),
        (b'{"t": 1}', "no 'seq'"),
    ],
)
def test_a_corrupt_marker_is_reported(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, content: bytes, reason: str,
) -> None:
    raw, state = tmp_path / "raw", tmp_path / "state"
    with RawWriter(raw, state, FakeClock(START)) as writer:
        first = writer.append("telemetry", "sensor", 1)
    (state / MARKER_NAME).write_bytes(content)
    assert check_marker(state / MARKER_NAME) == ({}, reason)
    with (
        caplog.at_level("WARNING", logger="rawseal.writer"),
        RawWriter(raw, state, FakeClock(START)) as writer,
    ):
        assert writer.recovery.marker_error == reason
        assert writer.append("telemetry", "sensor", 2).seq > first.seq
    assert "flush marker" in caplog.text
    assert check_marker(state / MARKER_NAME)[1] is None


def test_a_missing_marker_is_not_an_error(tmp_path: Path) -> None:
    with RawWriter(tmp_path / "raw", tmp_path / "state", FakeClock(START)) as writer:
        assert writer.recovery.marker_error is None


def _archive_with_unflushed_tail(tmp_path: Path) -> tuple[Path, Path, int]:
    raw, state = tmp_path / "raw", tmp_path / "state"
    with RawWriter(raw, state, FakeClock(START)) as writer:
        first = writer.append("telemetry", "sensor", "flushed")
        writer.flush()
        writer.append("telemetry", "sensor", "written, not confirmed")
        writer.append("telemetry", "other", "written, not confirmed")
    # The writer confirmed only the first event: the rest is past the durable horizon.
    write_marker(state / MARKER_NAME, first.seq, first.t)
    return raw, state, first.seq


def test_iter_events_stops_at_the_durable_horizon(tmp_path: Path) -> None:
    raw, state, horizon = _archive_with_unflushed_tail(tmp_path)
    assert [e.seq for e in iter_events(raw, state_dir=state)] == [horizon]
    assert len(list(iter_events(raw))) == 3
    with pytest.raises(ValueError, match="no usable flush marker"):
        list(iter_events(raw, state_dir=tmp_path / "nowhere"))


def test_closed_files_are_read_in_full_past_the_horizon(tmp_path: Path) -> None:
    raw, state = tmp_path / "raw", tmp_path / "state"
    with RawWriter(raw, state, FakeClock(START)) as writer:
        first = writer.append("telemetry", "sensor", 1)
        writer.flush()
        writer.append("telemetry", "sensor", 2)
        writer.close_all()
    write_marker(state / MARKER_NAME, first.seq, first.t)
    assert len(list(iter_events(raw, state_dir=state))) == 2


def test_cat_stops_at_the_durable_horizon(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    raw, state, horizon = _archive_with_unflushed_tail(tmp_path)

    def cat(*extra: str) -> tuple[list[int], str]:
        out = io.BytesIO()
        monkeypatch.setattr("sys.stdout", io.TextIOWrapper(out, encoding="utf-8"))
        assert main(["cat", "--store", str(tmp_path), *extra]) == 0
        lines = out.getvalue().decode().splitlines()
        return [json.loads(line)["seq"] for line in lines], capsys.readouterr().err

    assert cat() == ([horizon], "")
    seqs, err = cat("--include-unflushed")
    assert len(seqs) == 3 and err == ""
    (state / MARKER_NAME).unlink()
    seqs, err = cat()
    assert len(seqs) == 3 and "no usable flush marker" in err


def test_unreadable_seal_json_is_repaired_once(tmp_path: Path) -> None:
    raw, _state = _closed_hour(tmp_path)
    fid = file_id("telemetry", "sensor", START)
    closed = fid.closed_path(raw)
    original = closed.read_bytes()
    seal_file(raw, fid, level=3, window_log=20)
    # Simulate a crash before the closed copy was removed, with a damaged seal.json.
    closed.write_bytes(original)
    meta_path = fid.seal_meta_path(raw)
    meta_path.chmod(0o644)
    meta_path.write_bytes(b"{truncated")
    report = seal_pending(raw, level=3, window_log=20)
    assert report.errors == []
    assert any("unreadable seal.json" in r for r in report.repaired)
    assert report.sealed == [fid.rel_sealed()]
    assert json.loads(meta_path.read_text())["lines"] == 2
    again = seal_pending(raw, level=3, window_log=20)
    assert (again.sealed, again.repaired, again.errors) == ([], [], [])


@pytest.mark.parametrize("level", [-131073, 99])
def test_seal_pending_rejects_invalid_level_before_locking(tmp_path: Path, level: int) -> None:
    """Invalid settings must raise once, not become per-file errors in the report."""
    raw, _state = _closed_hour(tmp_path)
    with pytest.raises(ValueError, match="level must be an integer"):
        seal_pending(raw, level=level)
    assert not (raw / SEALER_LOCK_NAME).exists()


def test_window_log_is_limited(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    for bad in (MAX_WINDOW_LOG + 1, 9, True):
        with pytest.raises(ValueError, match="window_log"):
            seal_compressor(3, bad)
    raw, _state = _closed_hour(tmp_path)
    with pytest.raises(ValueError, match="window_log"):
        seal_pending(raw, level=3, window_log=MAX_WINDOW_LOG + 1)
    with pytest.raises(SystemExit):
        main(["seal", "--store", str(tmp_path), "--window-log", "28"])
    assert "from 10 to 27" in capsys.readouterr().err


def test_decompressor_refuses_frames_with_a_larger_window() -> None:
    params = zstandard.ZstdCompressionParameters.from_level(3, window_log=MAX_WINDOW_LOG + 2)
    buf = io.BytesIO()
    with zstandard.ZstdCompressor(compression_params=params).stream_writer(buf, closefd=False) as w:
        w.write(b"x" * 1000)
    assert decompressor(1 << 31).decompressobj().decompress(buf.getvalue()) == b"x" * 1000
    with pytest.raises(zstandard.ZstdError, match="too much memory"):
        decompressor().decompressobj().decompress(buf.getvalue())
