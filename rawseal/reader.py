"""Readers of a rawseal archive.

Both readers yield events in global ``seq`` order. Receive time ``t`` never decreases
along ``seq``, so every line of hour ``H`` precedes every line of hour ``H+1``: readers
merge the files of one hour by ``seq`` and then advance to the next hour.

* ``iter_events``: batch reader for a UTC millisecond window ``[start_ms, end_ms)``.
* ``TailReader``: incremental reader for live consumers; reads complete lines only,
  streams sealed ``.jsonl.zst`` files in bounded chunks, and never reads past the
  durable flush horizon recorded in ``state/flushed.json``.
"""

from __future__ import annotations

import heapq
import json
import os
from collections import deque
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import Any, BinaryIO, NoReturn

from .fsutil import read_json_dict
from .paths import (
    ALL,
    CLOSED,
    PART,
    SEALED,
    RawFileId,
    days_present,
    discover_streams,
    parse_path,
    readable_files,
    validate_stream,
)
from .record import (
    DEFAULT_MAX_RECORD_BYTES,
    DamagedFile,
    DamagedRecord,
    RawEvent,
    RecordTooLong,
    decode,
    seq_t,
    split_record_chunk,
    validate_record_limit,
)
from .timeutil import day_str, hour_str, is_valid_day
from .writer import MARKER_NAME, check_marker, read_marker
from .zst import SealedReader

_CHUNK = 1 << 20
_DEFAULT_FILL_BYTES = 4 << 20
_MAX_DATETIME_MS = 253_402_300_799_999  # 9999-12-31T23:59:59.999Z


def iter_lines(
    path: Path, state: str, *, max_record_bytes: int = DEFAULT_MAX_RECORD_BYTES,
) -> Iterator[bytes]:
    """Yield bounded complete lines from an hour file in any readable state."""
    yield from (
        line for _number, line in _iter_numbered_lines(path, state, max_record_bytes=max_record_bytes)
    )


def _iter_numbered_lines(
    path: Path, state: str, *, max_record_bytes: int = DEFAULT_MAX_RECORD_BYTES,
    include_blank: bool = False,
) -> Iterator[tuple[int, bytes]]:
    """Yield complete lines and their physical line numbers, skipping blanks by default."""
    validate_record_limit(max_record_bytes)
    path = Path(path)
    with open(path, "rb") as fh:
        if state == SEALED:
            chunks = _iter_chunks(
                SealedReader(fh, path), path, max_record_bytes, require_newline=True, keep_blank=True
            )
        else:
            chunks = _iter_chunks(
                fh, path, max_record_bytes, require_newline=state == CLOSED, keep_blank=True
            )
        yield from _numbered(chunks, include_blank=include_blank)


def _numbered(lines: Iterator[bytes], *, include_blank: bool = False) -> Iterator[tuple[int, bytes]]:
    for line_number, line in enumerate(lines, start=1):
        if include_blank or line:
            yield line_number, line


def _iter_chunks(
    fh: BinaryIO | SealedReader, path: Path, limit: int, *, require_newline: bool, keep_blank: bool = False,
) -> Iterator[bytes]:
    rest = b""
    while chunk := fh.read(_CHUNK):
        lines, rest = split_record_chunk(rest, chunk, limit, path)
        yield from lines if keep_blank else (line for line in lines if line)
    if rest and require_newline:
        raise DamagedFile(f"{path}: file does not end with a newline")


def _decode_record(
    line: bytes, *, stream: str, key: str, path: Path, line_number: int,
) -> RawEvent:
    """Decode one complete line, naming the file and physical line on failure."""
    try:
        return decode(line, stream=stream, key=key)
    except json.JSONDecodeError:
        raise DamagedRecord(path, line_number, "not valid JSON") from None
    except ValueError as exc:
        raise DamagedRecord(path, line_number, str(exc)) from exc


def iter_file(
    fid: RawFileId, path: Path, state: str, *, max_record_bytes: int = DEFAULT_MAX_RECORD_BYTES,
) -> Iterator[RawEvent]:
    """Decode one hour, retrying lifecycle lookup if its selected path vanished before opening."""
    paths = (
        (path, state),
        (path.with_name(f"{fid.hour}.jsonl"), CLOSED),
        (path.with_name(f"{fid.hour}.jsonl.zst"), SEALED),
    )
    last_error: FileNotFoundError | None = None
    for candidate, state in paths:
        emitted = False
        try:
            lines = _iter_numbered_lines(candidate, state, max_record_bytes=max_record_bytes)
            for line_number, line in lines:
                emitted = True
                yield _decode_record(
                    line,
                    stream=fid.stream,
                    key=fid.key,
                    path=candidate,
                    line_number=line_number,
                )
            return
        except FileNotFoundError as exc:
            if emitted:
                raise
            last_error = exc
    assert last_error is not None
    raise last_error


def files_by_hour(
    raw_dir: Path,
    start_ms: int,
    end_ms: int | None = None,
    streams: Iterable[str] | None = None,
    keys: Iterable[str] | None = None,
    *,
    include_all_key: bool = False,
) -> list[tuple[tuple[str, str], list[tuple[RawFileId, Path, str]]]]:
    """Return ``[(hour_key, [(fid, path, state), ...]), ...]`` overlapping ``[start_ms, end_ms)``."""
    raw_dir = Path(raw_dir)
    if end_ms is not None and end_ms <= start_ms:
        return []
    start_ms = max(0, start_ms)
    if start_ms > _MAX_DATETIME_MS:
        return []
    lo = (day_str(start_ms), hour_str(start_ms))
    if end_ms is None or end_ms - 1 > _MAX_DATETIME_MS:
        hi: tuple[str, str] | None = None
    else:
        last = max(start_ms, end_ms - 1)
        hi = (day_str(last), hour_str(last))
    stream_list = (
        list(dict.fromkeys(validate_stream(s) for s in streams)) if streams is not None else None
    )
    days = [
        d
        for d in days_present(raw_dir, streams=stream_list)
        if d >= lo[0] and (hi is None or d <= hi[0])
    ]
    groups: dict[tuple[str, str], list[tuple[RawFileId, Path, str]]] = {}
    for fid, (path, state) in readable_files(
        raw_dir,
        days=days,
        streams=stream_list,
        keys=keys,
        include_all_key=include_all_key,
    ).items():
        if fid.hour_key >= lo and (hi is None or fid.hour_key <= hi):
            groups.setdefault(fid.hour_key, []).append((fid, path, state))
    return [(hk, sorted(groups[hk])) for hk in sorted(groups)]


def iter_events(
    raw_dir: Path,
    start_ms: int = 0,
    end_ms: int | None = None,
    streams: Iterable[str] | None = None,
    keys: Iterable[str] | None = None,
    *,
    include_all_key: bool = False,
    max_record_bytes: int = DEFAULT_MAX_RECORD_BYTES,
    state_dir: Path | None = None,
) -> Iterator[RawEvent]:
    """Yield events with ``start_ms <= t < end_ms`` (unbounded if ``end_ms`` is ``None``).

    With ``state_dir``, lines in open ``.jsonl.part`` files are read only up to the durable
    flush horizon in ``state_dir/flushed.json``: lines a running writer has written but not
    yet confirmed are left out, so two reads of a live archive agree on what they share.
    Closed and sealed files are always read in full. Without ``state_dir`` every complete
    line is read, which is right for an archive no writer is using.
    """
    validate_record_limit(max_record_bytes)
    horizon: int | None = None
    if state_dir is not None:
        marker_path = Path(state_dir) / MARKER_NAME
        marker, problem = check_marker(marker_path)
        if problem is not None or not marker:
            raise ValueError(
                f"no usable flush marker at {marker_path} ({problem or 'missing'}); "
                "pass state_dir=None to read open files in full"
            )
        horizon = marker["seq"]
    for _hk, files in files_by_hour(
        raw_dir,
        start_ms,
        end_ms,
        streams=streams,
        keys=keys,
        include_all_key=include_all_key,
    ):
        iters = [
            _below(iter_file(fid, path, state, max_record_bytes=max_record_bytes), horizon)
            if horizon is not None and state == PART
            else iter_file(fid, path, state, max_record_bytes=max_record_bytes)
            for fid, path, state in files
        ]
        for ev in heapq.merge(*iters, key=lambda event: event.seq):
            if ev.t >= start_ms and (end_ms is None or ev.t < end_ms):
                yield ev


def _below(events: Iterator[RawEvent], horizon: int) -> Iterator[RawEvent]:
    for ev in events:
        if ev.seq > horizon:
            return
        yield ev


class _TailFile:
    """Incremental reader for one hour file in ``part``, ``closed``, or ``sealed`` state."""

    def __init__(
        self, raw_dir: Path, fid: RawFileId, max_record_bytes: int = DEFAULT_MAX_RECORD_BYTES,
    ) -> None:
        self.fid = fid
        self.max_record_bytes = max_record_bytes
        self.part = fid.part_path(raw_dir)
        self.closed = fid.closed_path(raw_dir)
        self.sealed = fid.sealed_path(raw_dir)
        self.seal_meta = fid.seal_meta_path(raw_dir)
        self.fd: int | None = None
        self._zst_fh: BinaryIO | None = None
        self._zst_reader: SealedReader | None = None
        self.state: str | None = None
        self.path: Path | None = None
        self.offset = 0
        self.line_number = 0
        self.rest = b""
        # A sealed stream cannot be read again, so its lines wait here until they decode,
        # and an error that no later read would find again is remembered: both raise on
        # every later fill.
        self._lines: deque[bytes] = deque()
        self._too_long: str | None = None
        self._bad_end: str | None = None
        self.error: Exception | None = None  # met by a fill and not reported yet
        self.events: deque[RawEvent] = deque()
        self.finished = False

    def _open(self) -> bool:
        for path, state in ((self.part, PART), (self.closed, CLOSED), (self.sealed, SEALED)):
            try:
                if state == SEALED:
                    self._zst_fh = open(path, "rb")  # noqa: SIM115
                    self._zst_reader = SealedReader(self._zst_fh, path)
                    self.state = SEALED
                    self.path = path
                    return True
                self.fd = os.open(path, os.O_RDONLY)
                self.state = state
                self.path = path
                return True
            except FileNotFoundError:
                continue
        return False

    def _reopen_sealed(self) -> None:
        """Open the sealed file again after a failed read and skip the content already taken."""
        path = self._current_path()
        self._zst_fh = open(path, "rb")  # noqa: SIM115
        reader = SealedReader(self._zst_fh, path)
        left = self.offset
        try:
            while left:
                chunk = reader.read(min(left, _CHUNK))
                if not chunk:
                    raise DamagedFile(f"{path}: the file is shorter than before")
                left -= len(chunk)
        except BaseException:
            self.close()
            raise
        self._zst_reader = reader

    def _current_path(self) -> Path:
        assert self.path is not None
        return self.path

    def _refuse_end(self, message: str) -> NoReturn:
        """Close the file, whose end is damaged, and raise ``DamagedFile`` now and on every later fill."""
        self._bad_end = message
        self.close()
        raise DamagedFile(message)

    def _take_lines(self, data: bytes) -> None:
        """Split one chunk of a sealed file into lines and decode them."""
        path = self._current_path()
        try:
            lines, self.rest = split_record_chunk(self.rest, data, self.max_record_bytes, path)
        except RecordTooLong as exc:
            self._too_long = str(exc)
            raise
        self._lines.extend(lines)
        self._decode_lines()

    def _decode_lines(self) -> None:
        """Decode waiting sealed lines; a damaged one stays first and raises again next time."""
        path = self._current_path()
        while self._lines:
            line = self._lines[0]
            line_number = self.line_number + 1
            if line:
                self.events.append(
                    _decode_record(
                        line,
                        stream=self.fid.stream,
                        key=self.fid.key,
                        path=path,
                        line_number=line_number,
                    )
                )
            self._lines.popleft()
            self.line_number = line_number

    def close(self) -> None:
        """Close any open file descriptor or zstd streaming reader."""
        if self.fd is not None:
            os.close(self.fd)
            self.fd = None
        self._zst_reader = None
        if self._zst_fh is not None:
            try:
                self._zst_fh.close()
            finally:
                self._zst_fh = None

    def refill(
        self, max_bytes: int, horizon: int, file_ends: dict[str, Any] | None,
    ) -> Exception | None:
        """Fill ``events``; return an error only once no good event before it is left.

        The error stays until the caller has reported it and sets ``error`` to ``None``.
        """
        if self.error is None:
            try:
                self.fill(max_bytes, horizon, file_ends)
            except Exception as exc:
                self.error = exc
                if self.state == SEALED and isinstance(exc, OSError):
                    # Not damage: the disk or the network may answer again. The zstd stream
                    # cannot go on after it, so the next fill opens the file again.
                    self.close()
        return None if self.events else self.error

    def fill(
        self, max_bytes: int, horizon: int, file_ends: dict[str, Any] | None,
    ) -> None:
        """Read up to ``max_bytes`` (or until at least one complete line is decoded) into ``events``."""
        if self.finished:
            return
        if self._bad_end is not None:
            raise DamagedFile(self._bad_end)
        # Recovery can unlink and recreate a part that never contained a durable line.
        if self.state == PART and self.offset == 0:
            self.close()
            self.state = None
        if self.state is None and not self._open():
            self.finished = True
            return
        path = self._current_path()

        end = None
        if file_ends is not None:
            value = file_ends.get(self.fid.part_path(Path()).as_posix(), 0 if self.state == PART else None)
            if type(value) is int and value >= 0:
                end = value

        if self.state == SEALED:
            if self._too_long is not None:
                raise RecordTooLong(self._too_long)
            self._decode_lines()
            if self._zst_reader is None:
                self._reopen_sealed()
            budget = max_bytes
            while self._zst_reader is not None and (budget > 0 or not self.events):
                step = min(_CHUNK, budget) if budget > 0 else _CHUNK
                if end is not None:
                    step = min(step, end - self.offset)
                    if step <= 0:
                        # A sealed file may have been published before the writer's
                        # marker. Only probe EOF once the entire frame is durable.
                        if read_json_dict(self.seal_meta).get("content_bytes") == self.offset:
                            if self.rest or self._zst_reader.read(1):
                                self._refuse_end(f"{path}: sealed file disagrees with its metadata")
                            self.finished = True
                            self.close()
                        break
                chunk = self._zst_reader.read(step)
                if not chunk:
                    if self.rest:
                        self._refuse_end(f"{path}: file does not end with a newline")
                    self.finished = True
                    self.close()
                    break
                self.offset += len(chunk)
                budget -= len(chunk)
                self._take_lines(chunk)
            return

        assert self.fd is not None
        # Check closed-ness BEFORE reading: rename happens only after the final write.
        is_closed = self.state == CLOSED or not self.part.exists()
        size = os.fstat(self.fd).st_size
        limit = size if end is None else min(size, end)
        budget = max_bytes
        cursor = self.offset
        pending = b""
        while cursor < limit and (budget > 0 or not self.events):
            step = min(_CHUNK, budget) if budget > 0 else _CHUNK
            data = os.pread(self.fd, min(limit - cursor, step), cursor)
            if not data:
                break
            cursor += len(data)
            budget -= len(data)
            lines, pending = split_record_chunk(pending, data, self.max_record_bytes, path)
            for line in lines:
                line_number = self.line_number + 1
                if line:
                    # Legacy markers lack byte bounds. Probe the sequence without
                    # advancing the committed position or buffering the event.
                    if end is None:
                        try:
                            first_seq = seq_t(line)[0]
                        except json.JSONDecodeError:
                            raise DamagedRecord(path, line_number, "not valid JSON") from None
                        except ValueError as exc:
                            raise DamagedRecord(path, line_number, str(exc)) from exc
                        if first_seq > horizon:
                            return
                    self.events.append(
                        _decode_record(
                            line,
                            stream=self.fid.stream,
                            key=self.fid.key,
                            path=path,
                            line_number=line_number,
                        )
                    )
                self.offset += len(line) + 1
                self.line_number = line_number
        if is_closed and cursor >= size:
            if pending:
                self._refuse_end(f"{path}: file does not end with a newline")
            if self.state == CLOSED or self.offset:
                self.finished = True
                self.close()


class TailReader:
    """Follows a rawseal archive from ``start_ms`` (inclusive) in exact global ``seq`` order.

    A ``TailReader`` keeps open file handles and read positions and takes no locks of its
    own: use each instance from one thread at a time. Several readers, in any threads or
    processes, can follow the same archive side by side.
    """

    def __init__(
        self,
        raw_dir: Path,
        state_dir: Path,
        start_ms: int = 0,
        streams: Iterable[str] | None = None,
        keys: Iterable[str] | None = None,
        *,
        include_all_key: bool = False,
        fill_bytes: int = _DEFAULT_FILL_BYTES,
        max_record_bytes: int = DEFAULT_MAX_RECORD_BYTES,
    ) -> None:
        """Create an incremental tail reader bounded by ``state_dir/flushed.json``."""
        if fill_bytes <= 0:
            raise ValueError("fill_bytes must be positive")
        self.raw_dir = Path(raw_dir)
        self.marker_path = Path(state_dir) / MARKER_NAME
        self.start_ms = max(0, int(start_ms))
        self.streams: list[str] | None = (
            list(dict.fromkeys(validate_stream(s) for s in streams))
            if streams is not None
            else None
        )
        if keys is not None:
            key_set = set(keys)
            if include_all_key:
                key_set.add(ALL)
            self.keys: set[str] | None = key_set
        else:
            self.keys = None
        validate_record_limit(max_record_bytes)
        self.max_record_bytes = max_record_bytes
        self.fill_bytes = fill_bytes
        self.cur_hour = (day_str(self.start_ms), hour_str(self.start_ms))
        self._files: dict[RawFileId, _TailFile] = {}
        self._done: set[RawFileId] = set()
        self._error: Exception | None = None
        self.last_seq: int | None = None
        self.last_t: int | None = None
        self.horizon: int | None = None

    def __enter__(self) -> TailReader:
        """Enter context manager."""
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        """Close all open files on context exit."""
        self.close()

    def _discover(self, horizon_t: int) -> None:
        stream_list = (
            self.streams if self.streams is not None else discover_streams(self.raw_dir)
        )
        allowed_streams = set(stream_list)
        min_day = self.cur_hour[0]
        last_day = max(day_str(max(horizon_t, self.start_ms)), min_day)
        for stream in stream_list:
            sdir = self.raw_dir / stream
            try:
                key_entries = list(os.scandir(sdir))
            except (FileNotFoundError, NotADirectoryError):
                continue
            for key_entry in key_entries:
                if not key_entry.is_dir():
                    continue
                if self.keys is not None and key_entry.name not in self.keys:
                    continue
                try:
                    day_entries = list(os.scandir(key_entry.path))
                except (FileNotFoundError, NotADirectoryError):
                    continue
                for day_entry in day_entries:
                    if not day_entry.is_dir():
                        continue
                    day_name = day_entry.name
                    if not is_valid_day(day_name) or not (min_day <= day_name <= last_day):
                        continue
                    try:
                        entries = list(os.scandir(day_entry.path))
                    except (FileNotFoundError, NotADirectoryError):
                        continue
                    for entry in entries:
                        parsed = parse_path(Path(entry.path), streams=allowed_streams)
                        if parsed is None or parsed[1] not in (PART, CLOSED, SEALED):
                            continue
                        fid = parsed[0]
                        if fid.hour_key < self.cur_hour or fid in self._files or fid in self._done:
                            continue
                        self._files[fid] = _TailFile(self.raw_dir, fid, self.max_record_bytes)

    def poll(self, max_events: int = 100_000) -> list[RawEvent]:
        """Return up to ``max_events`` newly durable events in global ``seq`` order.

        A damaged record raises ``DamagedRecord``, a record over the size limit
        ``RecordTooLong`` and a file with a damaged end ``DamagedFile``, on every call from
        then on, in closed and sealed files alike. The events before it are returned first:
        those of earlier hours, and those of its own hour up to the last good one of its file.
        """
        if self._error is not None:
            error, self._error = self._error, None
            raise error
        marker = read_marker(self.marker_path)  # read horizon BEFORE scanning files
        horizon = marker.get("seq")
        if isinstance(horizon, bool) or not isinstance(horizon, int):
            return []
        self.horizon = horizon
        marker_t = marker.get("t")
        horizon_t = (
            marker_t
            if isinstance(marker_t, int) and not isinstance(marker_t, bool)
            else self.start_ms
        )
        horizon_hour = (day_str(horizon_t), hour_str(horizon_t))
        file_ends = marker.get("file_ends")
        if not isinstance(file_ends, dict):
            file_ends = None
        self._discover(horizon_t)
        heap: list[tuple[int, int, RawFileId]] = []
        # The first error in a file that has no good event left. Its hour is where the
        # reader stops: where in that hour the unreadable record belongs is not known.
        blocked: RawFileId | None = None
        for idx, (fid, tf) in enumerate(sorted(self._files.items())):
            if file_ends is not None and fid.hour_key > horizon_hour:
                continue
            if not tf.events:
                error = tf.refill(
                    self.fill_bytes, horizon, file_ends if fid.hour_key == horizon_hour else None,
                )
                if error is not None:
                    blocked = fid
                    break  # files are sorted by hour
            if tf.events:
                heapq.heappush(heap, (tf.events[0].seq, idx, fid))
        out: list[RawEvent] = []
        while heap and len(out) < max_events:
            seq_val, idx, fid = heap[0]
            if seq_val > self.horizon or (blocked is not None and fid.hour_key >= blocked.hour_key):
                break
            heapq.heappop(heap)
            tf = self._files[fid]
            ev = tf.events.popleft()
            if ev.t >= self.start_ms:
                out.append(ev)
            if not tf.events:
                error = tf.refill(
                    self.fill_bytes, horizon, file_ends if fid.hour_key == horizon_hour else None,
                )
                if error is not None:
                    blocked = fid
                    break
            if tf.events:
                heapq.heappush(heap, (tf.events[0].seq, idx, fid))
        if blocked is not None and len(out) < max_events:
            tf = self._files[blocked]
            error, tf.error = tf.error, None
            assert error is not None
            if not out:
                raise error
            # Return the events before the damage; the error comes with the next call.
            self._error = error
        for fid, tf in list(self._files.items()):
            if tf.finished and not tf.events:
                if tf.state is not None:
                    self._done.add(fid)
                del self._files[fid]
        if out:
            self.last_seq = out[-1].seq
            self.last_t = out[-1].t
            hk = (day_str(out[-1].t), hour_str(out[-1].t))
            if hk > self.cur_hour and not any(f.hour_key < hk for f in self._files):
                self.cur_hour = hk
                self._done = {f for f in self._done if f.hour_key >= hk}
        return out

    def close(self) -> None:
        """Close all open file handles held by this reader."""
        for tf in self._files.values():
            tf.close()
        self._files.clear()


def count_lines_bytes(
    path: Path, state: str, *, max_record_bytes: int = DEFAULT_MAX_RECORD_BYTES,
) -> tuple[int, int]:
    """Count complete lines and bytes, including blank lines in open part files."""
    lines = 0
    size = 0
    for _, line in _iter_numbered_lines(
        path, state, max_record_bytes=max_record_bytes, include_blank=state == PART,
    ):
        lines += 1
        size += len(line) + 1
    return lines, size
