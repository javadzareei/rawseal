"""Crash-safe append-only writer for a rawseal archive.

* Each ``(stream, key)`` has one open file per UTC hour, ``HH.jsonl.part``, written
  uncompressed. Lines are buffered and written + ``fsync``'d on each ``flush()``.
* After every flush, ``state/flushed.json`` records the highest ``seq`` that is durable
  across every file; live readers never read past that horizon.
* Once the receive clock moves into a later UTC hour, past-hour files are renamed to
  ``HH.jsonl`` and set read-only (``0444``) for the sealer.
* Receive time ``t`` never decreases along ``seq`` (a backward wall-clock jump is held
  at the previous floor), so every line of hour ``H`` precedes every line of hour ``H+1``.
* On startup, leftover ``.part`` files are repaired: incomplete trailing lines are
  truncated, past hours are closed, and current-hour files are reopened for appending.
"""

from __future__ import annotations

import asyncio
import contextlib
import errno
import os
import stat
import threading
import time
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .fsutil import atomic_write_json, ensure_directory, fsync_dir, read_json_dict, single_instance
from .paths import (
    CLOSED,
    PART,
    SEAL_META,
    RawFileId,
    day_lock_path,
    file_id,
    finalized_day_path,
    hour_key,
    list_files,
    validate_key,
    validate_stream,
)
from .record import (
    DEFAULT_MAX_RECORD_BYTES,
    RawEvent,
    check_record_size,
    encode,
    seq_t,
    validate_record_limit,
)
from .seq import SeqAllocator
from .timeutil import Clock

MARKER_NAME = "flushed.json"
READONLY = 0o444
_SCAN_CHUNK = 1 << 20


def _opt_int(val: Any) -> int | None:
    if isinstance(val, int) and not isinstance(val, bool):
        return val
    return None


@dataclass
class RecoveredFile:
    """Summary of startup recovery for one leftover ``.jsonl.part`` file."""

    path: str
    bytes_before: int
    bytes_after: int
    action: str  # closed | reopened | deleted-empty | orphaned
    lines_cut: int = 0


@dataclass
class RecoveryReport:
    """Summary of startup recovery across the archive."""

    max_seq: int = 0
    max_t: int = 0
    files: list[RecoveredFile] = field(default_factory=list)
    reopened: list[RawFileId] = field(default_factory=list)


def _last_line(
    path: Path, chunk_size: int = _SCAN_CHUNK, max_record_bytes: int = DEFAULT_MAX_RECORD_BYTES,
) -> bytes | None:
    """Return the last non-empty newline-terminated line of ``path`` regardless of line length."""
    try:
        size = os.path.getsize(path)
    except FileNotFoundError:
        return None
    if size == 0:
        return None
    with open(path, "rb") as fh:
        # Find the final newline in the file.
        pos = size
        end = -1
        while pos > 0:
            read_start = max(0, pos - chunk_size)
            fh.seek(read_start)
            data = fh.read(pos - read_start)
            idx = data.rfind(b"\n")
            if idx >= 0:
                end = read_start + idx
                break
            pos = read_start
        if end <= 0:
            return None
        # Skip any trailing empty lines (consecutive newlines) ending at `end`.
        pos = end
        while pos > 0:
            read_start = max(0, pos - chunk_size)
            fh.seek(read_start)
            data = fh.read(pos - read_start)
            stripped = data.rstrip(b"\n")
            if stripped:
                pos = read_start + len(stripped)
                break
            pos = read_start
        if pos == 0:
            return None
        # Scan backwards from `pos` to find the preceding newline (or start of file).
        end = pos
        parts: list[bytes] = []
        while pos > 0:
            read_start = max(0, pos - chunk_size)
            fh.seek(read_start)
            data = fh.read(pos - read_start)
            idx = data.rfind(b"\n")
            if idx >= 0:
                check_record_size(end - (read_start + idx + 1), max_record_bytes, path)
                parts.append(data[idx + 1 :])
                break
            check_record_size(end - read_start, max_record_bytes, path)
            parts.append(data)
            pos = read_start
    parts.reverse()
    line = b"".join(parts)
    return line or None


def _truncate_partial_line(path: Path, chunk_size: int = _SCAN_CHUNK) -> tuple[int, int]:
    """Truncate bytes after the last newline; return ``(size_before, size_after)``."""
    size = os.path.getsize(path)
    if size == 0:
        return 0, 0
    nl_pos = -1
    pos = size
    with open(path, "rb") as fh:
        while pos > 0:
            read_start = max(0, pos - chunk_size)
            fh.seek(read_start)
            data = fh.read(pos - read_start)
            idx = data.rfind(b"\n")
            if idx >= 0:
                nl_pos = read_start + idx
                break
            pos = read_start
    new_size = nl_pos + 1 if nl_pos >= 0 else 0
    if new_size != size:
        os.truncate(path, new_size)
        with open(path, "rb+") as fh:
            os.fsync(fh.fileno())
    return size, new_size


def close_hour_file(part: Path, closed: Path) -> None:
    """Mark ``part`` read-only, move it to ``closed`` without overwriting, and fsync the dir."""
    if closed.exists():
        raise FileExistsError(f"closed file already exists: {closed}")
    with open(part, "rb+") as fh:
        os.fchmod(fh.fileno(), READONLY)
        os.fsync(fh.fileno())
    try:
        os.link(part, closed)
    except FileExistsError:
        raise FileExistsError(f"closed file already exists: {closed}") from None
    fsync_dir(closed.parent)
    os.unlink(part)
    fsync_dir(closed.parent)


def recover_parts(
    raw_dir: Path,
    now_ms: int,
    marker_t: int = 0,
    streams: Iterable[str] | None = None,
    *,
    max_record_bytes: int = DEFAULT_MAX_RECORD_BYTES,
) -> RecoveryReport:
    """Repair leftover ``.jsonl.part`` files and recover high-water ``seq`` and ``t``."""
    raw_dir = Path(raw_dir)
    report = RecoveryReport()
    parts = list_files(raw_dir, streams=streams, states=(PART,))
    for fid, path, _state in parts:
        closed = fid.closed_path(raw_dir)
        sealed = fid.sealed_path(raw_dir)
        if not closed.exists() and not sealed.exists():
            mode = stat.S_IMODE(path.stat().st_mode)
            if not mode & stat.S_IWUSR:
                path.chmod(mode | stat.S_IWUSR)
            before, after = _truncate_partial_line(path)
            with open(path, "rb+") as part_file:
                os.fsync(part_file.fileno())
            fsync_dir(path.parent)
        else:
            # The remaining link may share its inode with a committed closed file.
            before = after = path.stat().st_size
        line = _last_line(path, max_record_bytes=max_record_bytes)
        if line:
            seq_val, t_val = seq_t(line)
            report.max_seq = max(report.max_seq, seq_val)
            report.max_t = max(report.max_t, t_val)
        report.files.append(
            RecoveredFile(str(path), before, after, "pending", int(before != after))
        )
    days = sorted(
        {fid.day for fid, _p, _s in list_files(raw_dir, streams=streams, states=(CLOSED, SEAL_META))}
    )[-2:]
    for _fid, path, state in list_files(
        raw_dir, days=days, streams=streams, states=(CLOSED, SEAL_META)
    ):
        if state == CLOSED:
            line = _last_line(path, max_record_bytes=max_record_bytes)
            if line:
                seq_val, t_val = seq_t(line)
                report.max_seq = max(report.max_seq, seq_val)
                report.max_t = max(report.max_t, t_val)
        else:
            meta = read_json_dict(path)
            report.max_seq = max(report.max_seq, _opt_int(meta.get("last_seq")) or 0)
            report.max_t = max(report.max_t, _opt_int(meta.get("last_t")) or 0)
    floor_t = max(now_ms, report.max_t, marker_t)
    current = hour_key(floor_t)
    for (fid, path, _state), rec in zip(parts, report.files, strict=True):
        closed = fid.closed_path(raw_dir)
        sealed = fid.sealed_path(raw_dir)
        if rec.bytes_after == 0:
            path.unlink()
            fsync_dir(path.parent)
            rec.action = "deleted-empty"
        elif fid.hour_key >= current and not closed.exists() and not sealed.exists():
            rec.action = "reopened"
            report.reopened.append(fid)
        elif closed.exists() and path.samefile(closed):
            path.unlink()
            fsync_dir(path.parent)
            rec.action = "closed"
        elif closed.exists() or sealed.exists():
            orphan = path.with_name(path.name + ".orphan")
            os.rename(path, orphan)
            fsync_dir(path.parent)
            rec.action = "orphaned"
        else:
            close_hour_file(path, closed)
            rec.action = "closed"
    return report


class _HourFile:
    __slots__ = ("fid", "part", "closed", "fd", "buf")

    def __init__(self, raw_dir: Path, fid: RawFileId, known_dirs: set[Path]) -> None:
        self.fid = fid
        self.part = fid.part_path(raw_dir)
        self.closed = fid.closed_path(raw_dir)
        if self.closed.exists() or fid.sealed_path(raw_dir).exists():
            raise FileExistsError(
                f"hour already closed or sealed: {fid.stream}/{fid.key}/{fid.day}/{fid.hour}"
            )
        parent = self.part.parent
        if parent not in known_dirs:
            ensure_directory(parent)
            known_dirs.add(parent)
        created = not self.part.exists()
        self.fd = os.open(self.part, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
        if created:
            fsync_dir(parent)
        self.buf = bytearray()


class RawWriter:
    """Single-instance crash-safe append-only writer for a rawseal archive."""

    def __init__(
        self,
        raw_dir: Path,
        state_dir: Path,
        clock: Clock | None = None,
        seq_block: int = 100_000,
        streams: Iterable[str] | None = None,
        *,
        max_record_bytes: int = DEFAULT_MAX_RECORD_BYTES,
    ) -> None:
        """Open the archive for appending, acquiring ``state_dir/writer.lock`` and repairing parts."""
        validate_record_limit(max_record_bytes)
        self.max_record_bytes = max_record_bytes
        self.raw_dir = Path(raw_dir)
        self.state_dir = Path(state_dir)
        self.allowed_streams: frozenset[str] | None = (
            frozenset(validate_stream(s) for s in streams) if streams is not None else None
        )
        ensure_directory(self.raw_dir)
        ensure_directory(self.state_dir)
        self._files: dict[tuple[str, str], _HourFile] = {}
        self._retired: list[_HourFile] = []
        self._retiring: dict[RawFileId, _HourFile] = {}
        self._dirs: set[Path] = set()
        self._lock = threading.Lock()
        self._flush_lock = threading.Lock()
        self._closed = False
        self._closing = False
        self._failed = False
        # Single writer per archive: lock before repairing leftover .part files.
        self._instance = single_instance(self.state_dir / "writer.lock")
        try:
            self.clock = clock or Clock()
            self.marker_path = self.state_dir / MARKER_NAME
            prev = read_marker(self.marker_path)
            prev_seq = _opt_int(prev.get("seq"))
            prev_t = _opt_int(prev.get("t")) or 0
            self.recovery = recover_parts(
                self.raw_dir, self.clock.now_ms(), prev_t, max_record_bytes=max_record_bytes,
            )
            self.seq = SeqAllocator(
                self.state_dir / "seq_hwm",
                seq_block,
                floor=max(self.recovery.max_seq, prev_seq or 0) + 1,
            )
            self.t_floor = max(self.clock.now_ms(), self.recovery.max_t, prev_t)
            # Reopened hour files still close at the end of their hour even without new lines.
            for fid in self.recovery.reopened:
                self._files[(fid.stream, fid.key)] = _HourFile(self.raw_dir, fid, self._dirs)
            self.last_seq: int | None = None
            self.last_t: int = self.t_floor
            self.flushed_seq: int | None = prev_seq
            self._flushed_hour = hour_key(prev_t)
            prev_ends = prev.get("file_ends")
            self._file_ends: dict[str, int] = prev_ends if isinstance(prev_ends, dict) else {}
            self.bytes_written = 0
            self.lines_written = 0
            self.fsync_ms: list[float] = []
            self.flushes = 0
            self.max_buffered = 0
        except BaseException:
            self._close_handles_and_lock()
            raise

    def _close_handles_and_lock(self) -> None:
        self._closed = True
        for hf in [*self._files.values(), *self._retired, *self._retiring.values()]:
            if hf.fd != -1:
                with contextlib.suppress(OSError):
                    os.close(hf.fd)
                hf.fd = -1
        self._files.clear()
        self._retired.clear()
        self._retiring.clear()
        if self._instance is not None:
            try:
                self._instance.close()
            finally:
                self._instance = None

    def __enter__(self) -> RawWriter:
        """Enter context manager."""
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        """Flush and release the instance lock on context exit."""
        self.close()

    def append(
        self,
        stream: str,
        key: str,
        payload: Any,
        *,
        meta: dict[str, Any] | None = None,
        t: int | None = None,
    ) -> RawEvent:
        """Buffer one event in ``(stream, key)`` with monotonic ``seq`` and non-decreasing ``t``."""
        validate_stream(stream)
        if self.allowed_streams is not None and stream not in self.allowed_streams:
            raise ValueError(f"stream {stream!r} is not in allowed_streams")
        validate_key(key)
        if meta is not None and not isinstance(meta, dict):
            raise TypeError("meta must be a dict or None")
        if t is not None and (isinstance(t, bool) or not isinstance(t, int)):
            raise TypeError("t must be an integer millisecond timestamp or None")
        with self._lock:
            self._check_usable()
            if self._closing:
                raise ValueError("writer is closing hour files")
            now = self.clock.now_ms() if t is None else t
            if now < self.t_floor:
                now = self.t_floor
            # Validate timestamp range, payload serialization, and target hour file
            # BEFORE mutating seq or t_floor.
            fid = file_id(stream, key, now)
            upcoming_seq = self.seq.upcoming
            ev = RawEvent(seq=upcoming_seq, t=now, stream=stream, key=key, payload=payload, meta=meta)
            encoded = encode(ev)
            check_record_size(len(encoded) - 1, self.max_record_bytes, fid)
            try:
                hf = self._file_for_id(fid)
            except FileExistsError:
                raise
            except OSError:
                self._failed = True
                raise
            try:
                allocated = self.seq.next()
            except OSError:
                self._failed = True
                raise
            assert allocated == upcoming_seq
            self.t_floor = now
            hf.buf += encoded
            self.last_seq = allocated
            self.last_t = now
            self.lines_written += 1
        return ev

    def _check_usable(self) -> None:
        if self._failed:
            raise ValueError("writer failed during I/O; close and restart it")
        if self._closed:
            raise ValueError("writer is closed")

    def _file_for_id(self, fid: RawFileId) -> _HourFile:
        pair = (fid.stream, fid.key)
        hf = self._files.get(pair)
        if hf is not None and hf.fid == fid:
            return hf
        if fid.closed_path(self.raw_dir).exists() or fid.sealed_path(self.raw_dir).exists():
            raise FileExistsError(
                f"hour already closed or sealed: {fid.stream}/{fid.key}/{fid.day}/{fid.hour}"
            )
        if fid in self._retiring:
            raise FileExistsError(f"hour is being retired: {fid}")
        with single_instance(day_lock_path(self.raw_dir, fid.day)):
            if finalized_day_path(self.raw_dir, fid.day).exists():
                raise FileExistsError(f"day is finalized: {fid.day}")
            new_hf = _HourFile(self.raw_dir, fid, self._dirs)
        if hf is not None:
            self._retired.append(hf)
        self._files[pair] = new_hf
        return new_hf

    def _file_for(self, stream: str, key: str, t_ms: int) -> _HourFile:
        return self._file_for_id(file_id(stream, key, t_ms))

    def _take(
        self,
        close_all: bool = False,
    ) -> tuple[list[tuple[_HourFile, bytes, bool]], tuple[int | None, int]]:
        """Swap out pending buffers and retire past-hour files under the buffer lock."""
        with self._lock:
            self._check_usable()
            now = self.clock.now_ms()
            if now > self.t_floor:
                self.t_floor = now
            current = hour_key(self.t_floor)
            for pair, hf in list(self._files.items()):
                if close_all or hf.fid.hour_key < current:
                    self._retired.append(hf)
                    del self._files[pair]
            work: list[tuple[_HourFile, bytes, bool]] = []
            for hf in self._retired:
                self._retiring[hf.fid] = hf
                work.append((hf, bytes(hf.buf), True))
                hf.buf.clear()
            self._retired = []
            pending = 0
            for hf in self._files.values():
                pending += len(hf.buf)
                work.append((hf, bytes(hf.buf), False))
                hf.buf.clear()
            self.max_buffered = max(self.max_buffered, pending)
            marker = (self.last_seq, self.last_t)
        return work, marker

    def _write_locked(
        self,
        work: list[tuple[_HourFile, bytes, bool]],
        marker: tuple[int | None, int],
    ) -> None:
        try:
            seq_val, t_val = marker
            publish = seq_val is not None and (self.flushed_seq is None or seq_val > self.flushed_seq)
            flushed_hour = hour_key(t_val)
            file_ends = self._file_ends.copy() if flushed_hour == self._flushed_hour else {}
            for hf, data, retire in work:
                if data:
                    remaining = memoryview(data)
                    while remaining:
                        written = os.write(hf.fd, remaining)
                        if written == 0:
                            raise OSError(errno.EIO, "event write made no progress")
                        remaining = remaining[written:]
                    t0 = time.perf_counter()
                    os.fsync(hf.fd)
                    self.fsync_ms.append((time.perf_counter() - t0) * 1000.0)
                    self.bytes_written += len(data)
                if publish and hf.fid.hour_key == flushed_hour:
                    file_ends[hf.fid.part_path(Path()).as_posix()] = os.fstat(hf.fd).st_size
                if retire:
                    os.close(hf.fd)
                    hf.fd = -1
                    close_hour_file(hf.part, hf.closed)
                    with self._lock:
                        del self._retiring[hf.fid]
            self.flushes += 1
            if publish:
                assert seq_val is not None
                write_marker(self.marker_path, seq_val, t_val, file_ends=file_ends)
                self.flushed_seq = seq_val
                self._flushed_hour, self._file_ends = flushed_hour, file_ends
        except BaseException:
            # A failed sync may have discarded dirty pages. Never retry this writer.
            with self._lock:
                self._failed = True
            raise

    def _write(
        self,
        work: list[tuple[_HourFile, bytes, bool]],
        marker: tuple[int | None, int],
    ) -> None:
        with self._flush_lock:
            self._write_locked(work, marker)

    def _flush_locked(self, *, close_all: bool = False) -> None:
        with self._flush_lock:
            with self._lock:
                self._check_usable()
                self._closing = close_all
            try:
                work, marker = self._take(close_all=close_all)
                self._write_locked(work, marker)
            finally:
                with self._lock:
                    self._closing = False

    def flush(self) -> None:
        """Write and fsync buffered events, close past hours, and advance the flush horizon."""
        self._flush_locked(close_all=False)

    async def flush_async(self) -> None:
        """Run ``flush()`` on a worker thread without blocking an asyncio event loop."""
        with self._lock:
            self._check_usable()
        await asyncio.to_thread(self._flush_locked, close_all=False)

    def close(self) -> None:
        """Flush buffered data, close file descriptors, and release the writer lock.

        Past hours are closed to ``.jsonl``; the current hour remains ``.jsonl.part``.
        Safe to call more than once (subsequent calls are no-ops).
        """
        with self._flush_lock:
            with self._lock:
                if self._closed:
                    return
                if self._failed:
                    self._close_handles_and_lock()
                    return
                self._closing = True
            try:
                work, marker = self._take(close_all=False)
                self._write_locked(work, marker)
            finally:
                with self._lock:
                    self._close_handles_and_lock()

    def close_all(self) -> None:
        """Flush and close every open file, including the current hour (tests and batch tools)."""
        self._flush_locked(close_all=True)

    def take_io_stats(self) -> dict[str, Any]:
        """Return and reset flush and fsync latency statistics since the previous call."""
        with self._flush_lock:
            vals = sorted(self.fsync_ms)
            self.fsync_ms = []
            flushes, self.flushes = self.flushes, 0
            maxbuf, self.max_buffered = self.max_buffered, 0

        def pct(p: float) -> float | None:
            if not vals:
                return None
            idx = min(len(vals) - 1, int(round(p / 100.0 * (len(vals) - 1))))
            return round(vals[idx], 3)

        return {
            "flushes": flushes,
            "fsyncs": len(vals),
            "fsync_p50_ms": pct(50),
            "fsync_p99_ms": pct(99),
            "fsync_max_ms": round(vals[-1], 3) if vals else None,
            "bytes_total": self.bytes_written,
            "lines_total": self.lines_written,
            "max_buffered_bytes": maxbuf,
        }


def write_marker(path: Path, seq: int, t: int, *, file_ends: dict[str, int] | None = None) -> None:
    """Atomically persist the durable sequence, time, and optional per-file byte bounds."""
    marker: dict[str, Any] = {"seq": seq, "t": t}
    if file_ends is not None:
        marker["file_ends"] = file_ends
    atomic_write_json(path, marker, indent=None)


def read_marker(path: Path) -> dict[str, Any]:
    """Read the flush horizon marker JSON object, or return an empty dict if absent or invalid."""
    return read_json_dict(path)
