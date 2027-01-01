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
import logging
import os
import stat
import threading
import time
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO, Any

from .fsutil import (
    atomic_write_json,
    ensure_directory,
    fsync_dir,
    full_fsync,
    open_regular,
    read_json,
    read_json_dict,
    sha256_file,
    single_instance,
)
from .paths import (
    CLOSED,
    PART,
    SEAL_META,
    RawFileId,
    crash_gaps_path,
    day_lock_path,
    file_id,
    finalized_day_path,
    hour_key,
    list_files,
    newest_files,
    raw_writer_lock_path,
    read_crash_gaps,
    read_restart_skips,
    restart_skips_path,
    validate_key,
    validate_stream,
)
from .record import (
    DEFAULT_MAX_RECORD_BYTES,
    DamagedRecord,
    RawEvent,
    RecordTooLong,
    check_record_size,
    encode,
    parse_record_line,
    seq_t,
    validate_record_limit,
)
from .seq import SeqAllocator
from .timeutil import Clock

MARKER_NAME = "flushed.json"
READONLY = 0o444
_SCAN_CHUNK = 1 << 20
_HEAD_BYTES = 256  # holds the "seq" and "t" that every record the writer wrote starts with
DEFAULT_MAX_FUTURE_MS = 3_600_000

log = logging.getLogger("rawseal.writer")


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
    above_horizon: int = 0  # whole lines past the flush horizon cut in "trim" mode
    damaged_bytes: int = 0  # cut because a line past the last confirmed flush was unreadable


@dataclass
class RecoveryReport:
    """Summary of startup recovery across the archive."""

    max_seq: int = 0
    max_t: int = 0
    files: list[RecoveredFile] = field(default_factory=list)
    reopened: list[RawFileId] = field(default_factory=list)
    marker_error: str | None = None
    trimmed_records: int = 0
    crash_gap: list[int] | None = None  # [first, last] seq kept past the horizon in "keep" mode


def _same_inode(path: Path, st: os.stat_result) -> bool:
    try:
        cur = os.lstat(path)
    except FileNotFoundError:
        return False
    return (cur.st_dev, cur.st_ino) == (st.st_dev, st.st_ino)


def _require_same(path: Path, st: os.stat_result) -> None:
    if not _same_inode(path, st):
        raise OSError(errno.ESTALE, f"file changed while it was being repaired: {path}")


def _last_line(
    path: Path, chunk_size: int = _SCAN_CHUNK, max_record_bytes: int = DEFAULT_MAX_RECORD_BYTES,
    *, first_bytes: int | None = None,
) -> bytes | None:
    """Return the last non-empty newline-terminated line of ``path`` regardless of line length.

    With ``first_bytes``, the rest of the file is left out.
    """
    try:
        size = os.path.getsize(path)
    except FileNotFoundError:
        return None
    if first_bytes is not None:
        size = min(size, first_bytes)
    if size == 0:
        return None
    fd, _st = open_regular(Path(path), os.O_RDONLY)
    with os.fdopen(fd, "rb") as fh:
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


@contextlib.contextmanager
def _open_for_repair(path: Path) -> Iterator[tuple[int, int]]:
    """Yield ``(fd, size)`` for truncating ``path`` in place.

    The file is opened without following symlinks, made owner-writable through the open
    handle, and truncated through a handle that is checked to be the same file.
    """
    fd, st = open_regular(path, os.O_RDONLY)
    try:
        mode = stat.S_IMODE(st.st_mode)
        if not mode & stat.S_IWUSR:
            os.fchmod(fd, mode | stat.S_IWUSR)
        wfd, wst = open_regular(path, os.O_RDWR)
    finally:
        os.close(fd)
    try:
        if (wst.st_dev, wst.st_ino) != (st.st_dev, st.st_ino):
            raise OSError(errno.ESTALE, f"file changed while it was being repaired: {path}")
        yield wfd, wst.st_size
    finally:
        os.close(wfd)


def _truncate_partial_line(path: Path, chunk_size: int = _SCAN_CHUNK) -> tuple[int, int]:
    """Truncate bytes after the last newline; return ``(size_before, size_after)``."""
    with _open_for_repair(path) as (wfd, size):
        return _truncate_partial_fd(wfd, size, chunk_size)


def _damaged_line(path: Path, offset: int, reason: object) -> DamagedRecord:
    """Build the error for the unreadable line of ``path`` that holds the byte at ``offset``."""
    line_number = 1
    with path.open("rb") as fh:
        while offset > 0 and (data := fh.read(min(offset, _SCAN_CHUNK))):
            line_number += data.count(b"\n")
            offset -= len(data)
    return DamagedRecord(path, line_number, f"damaged, cannot recover the file: {reason}")


def _order_fields(line: bytes, path: Path) -> tuple[int, int]:
    """Return ``(seq, t)`` of the last line of ``path``, or say which line is unreadable."""
    try:
        return seq_t(line)
    except ValueError as exc:
        end = path.stat().st_size
        with path.open("rb") as fh:
            while end > 0:
                fh.seek(end - 1)
                if fh.read(1) != b"\n":
                    break
                end -= 1
        raise _damaged_line(path, max(end - 1, 0), exc) from exc


def _line_start(fd: int, end: int, chunk_size: int = _SCAN_CHUNK) -> int:
    """Return where the line that ends before byte ``end`` starts, without keeping the line."""
    while end > 0:
        read_start = max(0, end - chunk_size)
        idx = os.pread(fd, end - read_start, read_start).rfind(b"\n")
        if idx >= 0:
            return read_start + idx + 1
        end = read_start
    return 0


def _long_line_order(fd: int, start: int, path: Path, max_record_bytes: int) -> tuple[int, int]:
    """Return ``(seq, t)`` of a line over ``max_record_bytes`` from its first bytes alone.

    A writer with a larger limit can have written it. Only its start is read, so a damaged
    file without newlines cannot fill the memory.
    """
    try:
        return seq_t(os.pread(fd, _HEAD_BYTES, start))
    except ValueError:
        raise RecordTooLong(
            f"{path}: the record at byte {start} exceeds the {max_record_bytes}-byte limit and does "
            "not start like a record of this writer; if it is intact, open RawWriter with a larger "
            "max_record_bytes, otherwise move the file out of the archive"
        ) from None


def _last_order(path: Path, max_record_bytes: int) -> tuple[int, int] | None:
    """Return ``(seq, t)`` of the last line of ``path``, or None without one."""
    try:
        line = _last_line(path, max_record_bytes=max_record_bytes)
    except RecordTooLong:
        fd, st = open_regular(path, os.O_RDONLY)
        try:
            start = end = _line_start(fd, st.st_size)
            while end > 0 and start == end:  # step over blank lines at the end
                end -= 1
                start = _line_start(fd, end)
            return _long_line_order(fd, start, path, max_record_bytes)
        finally:
            os.close(fd)
    return _order_fields(line, path) if line else None


def _confirmed_size(marker: dict[str, Any], fid: RawFileId) -> int | None:
    """Return the size of ``fid``'s part file at the last confirmed flush, or None if unknown.

    The marker lists the files of its own UTC hour. Nothing in a later hour was confirmed.
    Everything in an earlier hour was, but the marker does not say how much that is.
    """
    ends, t = marker.get("file_ends"), _opt_int(marker.get("t"))
    if not isinstance(ends, dict) or t is None or fid.hour_key < hour_key(t):
        return None
    if fid.hour_key > hour_key(t):
        return 0
    size = _opt_int(ends.get(fid.part_path(Path()).as_posix(), 0))
    return size if size is not None and size >= 0 else None


def _cut_damaged_tail(
    path: Path, confirmed: int, fid: RawFileId, max_record_bytes: int = DEFAULT_MAX_RECORD_BYTES,
) -> int:
    """Cut ``path`` before its first unreadable line past ``confirmed``; return the bytes cut.

    ``confirmed`` is the size of the file at its last confirmed flush. A power cut can leave
    any bytes after it, also bytes that end in a newline and look like a whole line. A last
    line without a newline is left for ``_truncate_partial_line``.
    """
    with _open_for_repair(path) as (fd, size):
        if size < confirmed:
            log.warning(
                "%s has %d bytes, but the last flush confirmed %d: confirmed lines are missing",
                path, size, confirmed,
            )
            return 0
        if confirmed and os.pread(fd, 1, confirmed - 1) != b"\n":
            raise _damaged_line(path, confirmed - 1, "a flush had confirmed this line")
        good = confirmed
        with os.fdopen(os.dup(fd), "rb") as fh:
            fh.seek(confirmed)
            while good < size:
                line = fh.readline(max_record_bytes + 1)
                if not line.endswith(b"\n"):
                    if good + len(line) == size:
                        return 0
                    break
                if line != b"\n":
                    try:
                        parse_record_line(line, stream=fid.stream, key=fid.key)
                    except (ValueError, RecursionError):
                        break
                good += len(line)
        if good == size:
            return 0
        os.ftruncate(fd, good)
        full_fsync(fd)
    log.warning(
        "cut %d bytes from the end of %s: the line at byte %d is damaged, and no flush had "
        "confirmed it", size - good, path, good,
    )
    return size - good


def _trim_above_horizon(
    path: Path,
    horizon: int,
    chunk_size: int = _SCAN_CHUNK,
    max_record_bytes: int = DEFAULT_MAX_RECORD_BYTES,
) -> tuple[int, int]:
    """Cut whole trailing lines whose ``seq`` is above ``horizon``; return ``(size_after, cut)``.

    ``path`` must already end with a newline (``_truncate_partial_line`` ran first). Lines
    in one hour file are in ``seq`` order, so only the tail past the horizon is read. A line
    over ``max_record_bytes`` is judged by its first bytes, like every other line.
    """
    with _open_for_repair(path) as (fd, size):
        end = size
        cut = 0
        # ``buf`` holds the bytes ``[buf_start, ...)`` read so far. Each byte is read once:
        # a new chunk is only fetched when the line being scanned starts before ``buf``,
        # and then only that unfinished line is kept from the old buffer.
        buf = b""
        buf_start = size
        while end > 0:
            nl = end - 1  # this line's newline
            while True:
                held = max(nl - buf_start, 0)  # bytes of this line already in ``buf``
                idx = buf.rfind(b"\n", 0, held)
                if idx >= 0:
                    start = buf_start + idx + 1
                    break
                if buf_start == 0:
                    start = 0
                    break
                if held > max_record_bytes:
                    start = _line_start(fd, buf_start, chunk_size)
                    break
                read_start = max(0, buf_start - chunk_size)
                buf = os.pread(fd, buf_start - read_start, read_start) + buf[:held]
                buf_start = read_start
            if nl - start > max_record_bytes:
                if _long_line_order(fd, start, path, max_record_bytes)[0] <= horizon:
                    break
                buf, buf_start = b"", start
            elif nl > start:
                try:
                    seq_val = seq_t(buf[start - buf_start : nl - buf_start])[0]
                except ValueError as exc:
                    raise _damaged_line(path, start, exc) from exc
                if seq_val <= horizon:
                    break
            cut += int(nl > start)
            end = start
        if end != size:
            os.ftruncate(fd, end)
            full_fsync(fd)
        return end, cut


def _truncate_partial_fd(fd: int, size: int, chunk_size: int = _SCAN_CHUNK) -> tuple[int, int]:
    if size == 0:
        return 0, 0
    nl_pos = -1
    pos = size
    while pos > 0:
        read_start = max(0, pos - chunk_size)
        data = os.pread(fd, pos - read_start, read_start)
        idx = data.rfind(b"\n")
        if idx >= 0:
            nl_pos = read_start + idx
            break
        pos = read_start
    new_size = nl_pos + 1 if nl_pos >= 0 else 0
    if new_size != size:
        os.ftruncate(fd, new_size)
    full_fsync(fd)
    return size, new_size


def close_hour_file(part: Path, closed: Path) -> None:
    """Mark ``part`` read-only, move it to ``closed`` without overwriting, and fsync the dir.

    ``part`` is opened without following symlinks, and the new link is checked to be the
    file that was synced before the old name is removed.
    """
    if closed.exists():
        raise FileExistsError(f"closed file already exists: {closed}")
    fd, st = open_regular(part, os.O_RDONLY)
    try:
        os.fchmod(fd, READONLY)
        full_fsync(fd)
        _require_same(part, st)
        try:
            if os.link in os.supports_follow_symlinks:
                os.link(part, closed, follow_symlinks=False)
            else:
                os.link(part, closed)
        except FileExistsError:
            raise FileExistsError(f"closed file already exists: {closed}") from None
        _require_same(closed, st)
    finally:
        os.close(fd)
    fsync_dir(closed.parent)
    os.unlink(part)
    fsync_dir(closed.parent)


def _same_file(path: Path, closed: Path) -> bool:
    """Whether both names are one file. A sealer may remove ``closed`` at any moment."""
    try:
        return path.samefile(closed)
    except FileNotFoundError:
        return False


def _is_sealed_copy(path: Path, fid: RawFileId, raw_dir: Path) -> bool:
    """Whether ``path`` holds exactly the bytes that were sealed for its hour.

    A crash between the link and the unlink in ``close_hour_file`` leaves both names. If a
    sealer archives the closed one before the writer restarts, only the open name is left.
    """
    meta = read_json_dict(fid.seal_meta_path(raw_dir))
    if (meta.get("content_sha256"), meta.get("content_bytes")) != sha256_file(path):
        return False
    try:
        sealed = sha256_file(fid.sealed_path(raw_dir))
    except FileNotFoundError:
        return False
    return (meta.get("zst_sha256"), meta.get("zst_bytes")) == sealed


def recover_parts(
    raw_dir: Path,
    now_ms: int,
    marker_t: int = 0,
    streams: Iterable[str] | None = None,
    *,
    max_record_bytes: int = DEFAULT_MAX_RECORD_BYTES,
    horizon_seq: int | None = None,
    marker: dict[str, Any] | None = None,
    before_close: Callable[[RecoveryReport], None] | None = None,
) -> RecoveryReport:
    """Repair leftover ``.jsonl.part`` files and recover high-water ``seq`` and ``t``.

    With ``horizon_seq`` (the ``seq`` in a usable ``state/flushed.json``), whole lines with
    a larger ``seq`` are also cut from open ``.part`` files: they reached the disk but no
    flush ever confirmed them, and a crash in the middle of a flush can leave some of them
    without the lines of other keys that came before them.

    ``marker`` is the usable marker itself. Its ``file_ends`` say how many bytes of each file
    a flush confirmed. If a line after that point is unreadable, the file is cut before it. An
    unreadable line anywhere else raises ``DamagedRecord``, which names the file and the line.

    ``before_close`` is called with the report once every file is repaired and ``max_seq``
    is known, before any recovered hour file is closed and so becomes eligible for sealing.
    """
    raw_dir = Path(raw_dir)
    report = RecoveryReport()
    parts = list_files(raw_dir, streams=streams, states=(PART,))
    stats: list[os.stat_result] = []
    for fid, path, _state in parts:
        closed = fid.closed_path(raw_dir)
        sealed = fid.sealed_path(raw_dir)
        cut = lines_cut = damaged = 0
        if not closed.exists() and not sealed.exists():
            confirmed = None if marker is None else _confirmed_size(marker, fid)
            if confirmed is not None:
                damaged = _cut_damaged_tail(path, confirmed, fid, max_record_bytes)
            before, after = _truncate_partial_line(path)
            lines_cut = int(before != after)
            before += damaged
            if horizon_seq is not None:
                after, cut = _trim_above_horizon(
                    path, horizon_seq, max_record_bytes=max_record_bytes
                )
                report.trimmed_records += cut
            fsync_dir(path.parent)
            st = os.lstat(path)
        else:
            # The remaining link may share its inode with a committed closed file.
            st = os.lstat(path)
            if not stat.S_ISREG(st.st_mode):
                raise OSError(errno.EINVAL, f"not a regular file: {path}")
            before = after = st.st_size
        stats.append(st)
        order = _last_order(path, max_record_bytes)
        if order is not None:
            report.max_seq = max(report.max_seq, order[0])
            report.max_t = max(report.max_t, order[1])
        report.files.append(
            RecoveredFile(str(path), before, after, "pending", lines_cut, cut, damaged)
        )
    for _fid, path, state in newest_files(raw_dir, 2, streams=streams, states=(CLOSED, SEAL_META)):
        if state == CLOSED:
            order = _last_order(path, max_record_bytes)
            if order is not None:
                report.max_seq = max(report.max_seq, order[0])
                report.max_t = max(report.max_t, order[1])
        else:
            meta = read_json_dict(path)
            report.max_seq = max(report.max_seq, _opt_int(meta.get("last_seq")) or 0)
            report.max_t = max(report.max_t, _opt_int(meta.get("last_t")) or 0)
    if before_close is not None:
        before_close(report)
    floor_t = max(now_ms, report.max_t, marker_t)
    current = hour_key(floor_t)
    for (fid, path, _state), rec, st in zip(parts, report.files, stats, strict=True):
        closed = fid.closed_path(raw_dir)
        sealed = fid.sealed_path(raw_dir)
        _require_same(path, st)
        if rec.bytes_after == 0:
            path.unlink()
            fsync_dir(path.parent)
            rec.action = "deleted-empty"
        elif fid.hour_key >= current and not closed.exists() and not sealed.exists():
            rec.action = "reopened"
            report.reopened.append(fid)
        elif _same_file(path, closed) or (
            sealed.exists() and not closed.exists() and _is_sealed_copy(path, fid, raw_dir)
        ):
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
        flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW
        try:
            self.fd = os.open(self.part, flags, 0o644)
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                raise FileExistsError(f"refusing to open symlink: {self.part}") from exc
            raise
        if created:
            fsync_dir(parent)
        self.buf = bytearray()


def _remove_stale_tmp_leftovers(raw_dir: Path, state_dir: Path) -> list[str]:
    """Remove orphaned ``<name>.<rand>.tmp`` files of the four atomic-write state files.

    ``atomic_write_bytes()`` writes to ``<name>.<random>.tmp`` before ``os.replace()``;
    a process killed in between leaves the temporary file behind. The sealer cleans its
    own hour-file leftovers and ``build_manifest()`` the manifest leftovers, but nothing
    removed the leftovers of ``raw/.restart_skips.json``, ``raw/.crash_gaps.json``,
    ``state/flushed.json`` and ``state/seq_hwm``, so they stayed in the store for good.
    A starting writer holds both writer locks, so no other process can be writing these
    files through this store and every leftover is orphaned. Only regular files and
    symlinks (the link itself, never its target) are removed; directories and files of
    any other name are left alone.
    """
    removed: list[str] = []
    for directory, bases in (
        (Path(raw_dir), (".restart_skips.json", ".crash_gaps.json")),
        (Path(state_dir), ("flushed.json", "seq_hwm")),
    ):
        try:
            entries = list(os.scandir(directory))
        except OSError:
            continue
        for entry in entries:
            if not entry.name.endswith(".tmp") or not any(
                entry.name.startswith(base + ".") for base in bases
            ):
                continue
            try:
                st = os.lstat(entry.path)
            except OSError:
                continue
            if not (stat.S_ISREG(st.st_mode) or stat.S_ISLNK(st.st_mode)):
                continue
            try:
                os.unlink(entry.path)
            except OSError:
                continue
            removed.append(entry.name)
    return removed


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
        max_future_ms: int | None = DEFAULT_MAX_FUTURE_MS,
        unflushed: str = "trim",
    ) -> None:
        """Open the archive for appending and repair leftover parts.

        Two locks are taken first: ``raw_dir/.writer.lock`` and ``state_dir/writer.lock``.
        Either one held by another writer raises ``InstanceLocked``, so two writers can share
        neither a raw directory nor a state directory.

        ``max_future_ms`` bounds how far an explicit ``t`` passed to ``append()`` may run
        ahead of the clock (one hour by default; ``None`` turns the check off). Receive time
        never goes back, so one far-future ``t`` would otherwise pin every later event to it.

        ``unflushed`` chooses what happens on startup to lines a crashed writer left on disk
        past the last flush horizon (``state/flushed.json``). A crash in the middle of a flush
        can leave later lines of one key without earlier lines of another key.

        - ``"trim"`` (default): cut those lines from the open ``.part`` files, so the archive
          holds exactly what flushes confirmed and every day's ``seq`` stays gap-free.
        - ``"keep"``: keep them and record the ``seq`` range in ``raw_dir/.crash_gaps.json``;
          daily manifests then report holes inside that range as ``crash_skips`` instead of
          ``missing_seq``.

        Without a usable marker nothing is trimmed or recorded.

        With a usable marker, the numbers that the previous writer reserved and never confirmed
        are recorded in ``raw_dir/.restart_skips.json``. Daily manifests then report the jump
        in ``seq`` as ``restart_skips``, also when no restart event such as ``writer_start``
        follows. Only that event gives a manifest the time of the restart (``restarts`` and
        ``downtime``), so appending one first is still recommended.

        A record longer than ``max_record_bytes`` that an earlier writer stored with a larger
        limit is kept if a flush confirmed it. Past the last confirmed flush it counts as
        damaged and is cut with every line after it, also with ``unflushed="keep"``. Give
        readers, sealers and manifests the larger limit.
        """
        if unflushed not in ("trim", "keep"):
            raise ValueError('unflushed must be "trim" or "keep"')
        self.unflushed = unflushed
        validate_record_limit(max_record_bytes)
        if max_future_ms is not None and (
            isinstance(max_future_ms, bool) or not isinstance(max_future_ms, int) or max_future_ms < 0
        ):
            raise ValueError("max_future_ms must be a non-negative integer or None")
        self.max_future_ms = max_future_ms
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
        # Single writer per archive: lock before repairing leftover .part files. The raw
        # directory has its own lock, so a second writer with a different state directory
        # cannot reopen (and truncate) the first writer's part files.
        self._instance: IO[str] | None = None
        self._raw_instance: IO[str] | None = single_instance(raw_writer_lock_path(self.raw_dir))
        try:
            self._instance = single_instance(self.state_dir / "writer.lock")
        except BaseException:
            self._raw_instance.close()
            self._raw_instance = None
            raise
        try:
            # Both writer locks are held: no other process can be writing the four state
            # files, so every leftover ``<name>.<rand>.tmp`` of a killed process is orphaned.
            # Inside the try block: a failure here (e.g. a logging handler raising) must
            # release both locks like any other startup failure.
            for _stale in _remove_stale_tmp_leftovers(self.raw_dir, self.state_dir):
                log.info("removed leftover temporary file %s", _stale)
            self.clock = clock or Clock()
            self.marker_path = self.state_dir / MARKER_NAME
            prev, marker_error = check_marker(self.marker_path)
            prev_seq = _opt_int(prev.get("seq"))
            prev_t = _opt_int(prev.get("t")) or 0
            usable_seq = prev_seq if marker_error is None else None

            def keep_crash_gap(report: RecoveryReport) -> None:
                # Recorded before recovered hour files close: a closed file can be sealed
                # and put in a manifest, which must already know why its seq skip.
                if usable_seq is not None and report.max_seq > usable_seq:
                    report.crash_gap = [usable_seq + 1, report.max_seq]
                    record_crash_gap(self.raw_dir, usable_seq + 1, report.max_seq)

            self.recovery = recover_parts(
                self.raw_dir, self.clock.now_ms(), prev_t, max_record_bytes=max_record_bytes,
                horizon_seq=usable_seq if unflushed == "trim" else None,
                marker=prev,
                before_close=keep_crash_gap if unflushed == "keep" else None,
            )
            if marker_error is not None:
                self.recovery.marker_error = marker_error
                log.warning(
                    "flush marker %s is unusable (%s); recovered from the archive files instead",
                    self.marker_path, marker_error,
                )
            self.seq = SeqAllocator(
                self.state_dir / "seq_hwm",
                seq_block,
                floor=max(self.recovery.max_seq, prev_seq or 0) + 1,
            )
            # Lost state files can bring back numbers that a range holds. From here on they
            # stand for events, so a manifest must not explain them away.
            forget_restart_skips(self.raw_dir, self.seq.upcoming)
            if usable_seq is not None:
                # Written before this writer can store an event, so a manifest that sees the
                # jump in seq also knows that the numbers before it were never confirmed.
                known = max(self.recovery.max_seq, usable_seq)
                record_restart_skip(self.raw_dir, known + 1, self.seq.upcoming - 1)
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
        try:
            if self._instance is not None:
                try:
                    self._instance.close()
                finally:
                    self._instance = None
        finally:
            if self._raw_instance is not None:
                try:
                    self._raw_instance.close()
                finally:
                    self._raw_instance = None

    def __enter__(self) -> RawWriter:
        """Enter context manager."""
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        """Flush and release the instance lock on context exit.

        If the block is already raising, an error from ``close()`` is not raised over it.
        """
        if exc_type is None:
            self.close()
            return
        with contextlib.suppress(Exception):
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
            clock_now = self.clock.now_ms()
            if t is not None and self.max_future_ms is not None and t > clock_now + self.max_future_ms:
                raise ValueError(
                    f"t={t} is more than {self.max_future_ms} ms ahead of the clock ({clock_now})"
                )
            now = clock_now if t is None else t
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
            if allocated != upcoming_seq:
                self._failed = True
                raise RuntimeError(f"sequence mismatch: encoded {upcoming_seq}, allocated {allocated}")
            self.t_floor = now
            hf.buf += encoded
            self.last_seq = allocated
            self.last_t = now
            self.lines_written += 1
        return ev

    def _check_usable(self) -> None:
        if self._failed:
            raise ValueError("writer failed; close and restart it")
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
            # Every buffer is durable before the marker moves, and the marker moves before any
            # hour file is closed: a crash at any point leaves lines past the horizon only in
            # open .part files, where recovery can see them (and trim them in "trim" mode).
            for hf, data, _retire in work:
                if data:
                    remaining = memoryview(data)
                    while remaining:
                        written = os.write(hf.fd, remaining)
                        if written == 0:
                            raise OSError(errno.EIO, "event write made no progress")
                        remaining = remaining[written:]
                    t0 = time.perf_counter()
                    full_fsync(hf.fd)
                    self.fsync_ms.append((time.perf_counter() - t0) * 1000.0)
                    self.bytes_written += len(data)
                if publish and hf.fid.hour_key == flushed_hour:
                    file_ends[hf.fid.part_path(Path()).as_posix()] = os.fstat(hf.fd).st_size
            self.flushes += 1
            if publish:
                assert seq_val is not None
                write_marker(self.marker_path, seq_val, t_val, file_ends=file_ends)
                self.flushed_seq = seq_val
                self._flushed_hour, self._file_ends = flushed_hour, file_ends
            for hf, _data, retire in work:
                if retire:
                    os.close(hf.fd)
                    hf.fd = -1
                    close_hour_file(hf.part, hf.closed)
                    with self._lock:
                        del self._retiring[hf.fid]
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
        Safe to call more than once (subsequent calls are no-ops). If an earlier write failed,
        the handles and locks are still released and ``ValueError`` is raised, because events
        buffered since the last good flush were not written.
        """
        with self._flush_lock:
            with self._lock:
                if self._closed:
                    return
                if self._failed:
                    self._close_handles_and_lock()
                    raise ValueError(
                        "writer failed; events after the last good flush were not written"
                    )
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


def record_crash_gap(raw_dir: Path, first: int, last: int) -> None:
    """Durably add ``[first, last]`` to ``raw_dir/.crash_gaps.json`` (``unflushed="keep"``)."""
    ranges = read_crash_gaps(raw_dir)
    if [first, last] not in ranges:
        ranges.append([first, last])
    atomic_write_json(crash_gaps_path(raw_dir), {"ranges": sorted(ranges)}, indent=None)


def record_restart_skip(raw_dir: Path, first: int, last: int) -> None:
    """Durably add ``[first, last]``, if it holds a number, to ``raw_dir/.restart_skips.json``.

    A writer that stopped before it confirmed an event leaves a range that the next one
    extends, so ranges inside the new one are replaced.
    """
    ranges = read_restart_skips(raw_dir)
    if first > last or [first, last] in ranges:
        return
    ranges = [r for r in ranges if r[0] < first or r[1] > last]
    ranges.append([first, last])
    atomic_write_json(restart_skips_path(raw_dir), {"ranges": sorted(ranges)}, indent=None)


def forget_restart_skips(raw_dir: Path, first: int) -> None:
    """Durably drop the numbers from ``first`` on from ``raw_dir/.restart_skips.json``."""
    ranges = read_restart_skips(raw_dir)
    kept = [[lo, min(hi, first - 1)] for lo, hi in ranges if lo < first]
    if kept != ranges:
        atomic_write_json(restart_skips_path(raw_dir), {"ranges": kept}, indent=None)


def write_marker(path: Path, seq: int, t: int, *, file_ends: dict[str, int] | None = None) -> None:
    """Atomically persist the durable sequence, time, and optional per-file byte bounds."""
    marker: dict[str, Any] = {"seq": seq, "t": t}
    if file_ends is not None:
        marker["file_ends"] = file_ends
    atomic_write_json(path, marker, indent=None)


def read_marker(path: Path) -> dict[str, Any]:
    """Read the flush horizon marker JSON object, or return an empty dict if absent or invalid."""
    return read_json_dict(path)


def check_marker(path: Path) -> tuple[dict[str, Any], str | None]:
    """Read the flush marker and say what is wrong with it, if anything.

    Returns ``(marker, None)`` when the marker is absent or sound, and ``({}, reason)`` when
    the file exists but cannot be used.
    """
    if not os.path.lexists(path):
        return {}, None
    missing = object()
    val = read_json(path, missing)
    if val is missing:
        return {}, "not valid JSON"
    if not isinstance(val, dict):
        return {}, "not a JSON object"
    for name in ("seq", "t"):
        if name in val and _opt_int(val[name]) is None:
            return {}, f"{name!r} is not an integer"
    if "seq" not in val:
        return {}, "no 'seq'"
    ends = val.get("file_ends")
    if ends is not None and not isinstance(ends, dict):
        return {}, "'file_ends' is not an object"
    return val, None
