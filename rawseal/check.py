"""Read-only checks of JSON Lines files that another recorder wrote.

``check_files`` reads plain, gzip and Zstandard files as a stream and reports lines that are not
JSON, a cut-off end, gaps and steps back in a number field or a time field, and files that hold
much less than the ones before them. It needs no rawseal store and never writes.
"""

from __future__ import annotations

import datetime as dt
import gzip
import json
import re
import statistics
import zlib
from collections import Counter, deque
from collections.abc import Collection, Iterable, Iterator
from dataclasses import dataclass, field
from decimal import Decimal, DecimalException
from io import BytesIO
from pathlib import Path
from typing import Any, BinaryIO

import zstandard as zstd

from .record import DEFAULT_MAX_RECORD_BYTES, RecordTooLong, check_record_size, validate_record_limit
from .timeutil import EPOCH
from .zst import CutOff, frame_chunks

NS_PER_UNIT = {"s": 1_000_000_000, "ms": 1_000_000, "us": 1_000, "ns": 1}
TIME_UNITS = (*NS_PER_UNIT, "iso")

_READ_BYTES = 1 << 20
_GZIP_MAGIC = b"\x1f\x8b"
_ZSTD_MAGICS = (b"\x28\xb5\x2f\xfd", *(bytes([n, 0x2A, 0x4D, 0x18]) for n in range(0x50, 0x60)))
_BOM = b"\xef\xbb\xbf"
_WHOLE = re.compile(r"-?[0-9]{1,100}", re.ASCII)
_DECIMAL = re.compile(r"-?[0-9]{1,100}(\.[0-9]{1,100})?([eE][+-]?[0-9]{1,3})?", re.ASCII)
_MIN_NS = (dt.datetime(1, 1, 2, tzinfo=dt.UTC) - EPOCH).days * 86_400 * NS_PER_UNIT["s"]
_MAX_NS = (dt.datetime(9999, 12, 31, tzinfo=dt.UTC) - EPOCH).days * 86_400 * NS_PER_UNIT["s"]
_VOLUME_BY_MAX_VALUES = 100_000


@dataclass(frozen=True, slots=True)
class Problem:
    """One finding. ``line`` is the 1-based line, or ``None`` when the whole file is meant."""

    kind: str
    line: int | None
    message: str


@dataclass(slots=True)
class FileReport:
    """What one file holds. ``counts`` has every problem by kind, ``problems`` the first of each.

    ``lines`` leaves out blank lines. ``complete`` says that the file was read to its end.
    """

    path: Path
    lines: int = 0
    earliest_ns: int | None = None
    latest_ns: int | None = None
    problems: list[Problem] = field(default_factory=list)
    counts: Counter[str] = field(default_factory=Counter)
    complete: bool = False
    fields_found: set[str] = field(default_factory=set)

    @property
    def problem_count(self) -> int:
        """Return the number of problems, including those that are not in ``problems``."""
        return sum(self.counts.values())


@dataclass(slots=True)
class _Last:
    """The number and the time to compare the next line with."""

    seq: int | None = None
    time: int | None = None


def check_files(
    paths: Iterable[Path],
    *,
    seq_field: str | None = None,
    time_field: str | None = None,
    time_unit: str = "ms",
    max_back_ns: int = 0,
    min_volume_ratio: float | None = None,
    baseline_files: int = 7,
    per_file: bool = False,
    max_problems: int = 10,
    max_record_bytes: int = DEFAULT_MAX_RECORD_BYTES,
    volume_by: str | None = None,
    volume_min_median: int = 10,
) -> Iterator[FileReport]:
    """Check files in the given order and yield one report after each file.

    ``seq_field`` and ``time_field`` name fields, with dots for nested ones (``data.u``). A number
    is compared with the one in the line before, a time with the latest one so far; both go on
    from one file to the next unless ``per_file`` is set. ``min_volume_ratio`` compares the lines
    of a file with the median of up to ``baseline_files`` complete, non-empty files before it.
    ``volume_by`` names a field whose values are counted per line: each value is compared with its
    own median over the earlier files that hold it, values whose median is below
    ``volume_min_median`` are left out, and a value that was in the previous complete file but is
    missing now is reported as not seen today. A report lists the first ``max_problems`` problems
    of each kind and counts all of them.
    """
    validate_record_limit(max_record_bytes)
    if time_unit not in TIME_UNITS:
        raise ValueError(f"time_unit must be one of {', '.join(TIME_UNITS)}")
    if max_back_ns < 0:
        raise ValueError("max_back_ns must not be negative")
    if min_volume_ratio is not None and not 0 < min_volume_ratio <= 1:
        raise ValueError("min_volume_ratio must be greater than 0 and at most 1")
    if baseline_files < 1:
        raise ValueError("baseline_files must be at least 1")
    if max_problems < 1:
        raise ValueError("max_problems must be at least 1")
    if volume_by is not None and min_volume_ratio is None:
        raise ValueError("volume_by needs min_volume_ratio")
    if volume_min_median < 0:
        raise ValueError("volume_min_median must not be negative")

    last = _Last()
    baseline: deque[int] = deque(maxlen=baseline_files)
    volume_baseline: deque[Counter[str]] = deque(maxlen=baseline_files)
    volume_gone: set[str] = set()
    for path in paths:
        if per_file:
            last = _Last()
        checker = _FileChecker(
            FileReport(Path(path)), last, max_problems, seq_field, time_field, time_unit, max_back_ns,
            volume_by=volume_by,
        )
        report = checker.run(max_record_bytes)
        if report.complete:
            if min_volume_ratio is not None and baseline:
                checker.check_volume(baseline, min_volume_ratio)
            if volume_by is not None and min_volume_ratio is not None and volume_baseline:
                checker.check_volume_by(volume_baseline, min_volume_ratio, volume_min_median, volume_gone)
            if report.lines:
                baseline.append(report.lines)
                counts = checker.volume_counts
                if volume_by is not None and counts is not None and not checker.volume_overflow:
                    volume_baseline.append(counts)
        yield report


class _FileChecker:
    def __init__(
        self, report: FileReport, last: _Last, max_problems: int,
        seq_field: str | None, time_field: str | None, time_unit: str, max_back_ns: int,
        volume_by: str | None = None,
    ) -> None:
        self.report = report
        self.last = last
        self.max_problems = max_problems
        self.seq_field = seq_field
        self.time_field = time_field
        self.time_unit = time_unit
        self.max_back_ns = max_back_ns
        self.volume_by = volume_by
        self.volume_counts: Counter[str] | None = None
        self.volume_overflow = False
        self.number = 0
        self.seq_from_earlier_file = last.seq is not None
        self.time_from_earlier_file = last.time is not None

    def add(self, kind: str, line: int | None, message: str) -> None:
        self.report.counts[kind] += 1
        if self.report.counts[kind] <= self.max_problems:
            self.report.problems.append(Problem(kind, line, message))

    def run(self, max_record_bytes: int) -> FileReport:
        report = self.report
        try:
            with open(report.path, "rb") as fh:
                for line, ended in _split(_chunks(fh), max_record_bytes, report.path):
                    self.number += 1
                    self.check(line.removeprefix(_BOM) if self.number == 1 else line, ended)
                report.complete = True
        except CutOff:
            self.add("cut-off", None, f"the compressed data is cut off after line {self.number:,}")
        except (zlib.error, zstd.ZstdError, gzip.BadGzipFile) as exc:
            self.add("damaged", None, f"the compressed data is damaged after line {self.number:,} ({exc})")
        except RecordTooLong:
            self.add(
                "too-long", self.number + 1,
                f"longer than {max_record_bytes:,} bytes; the rest of the file was not read",
            )
        except OSError as exc:
            self.add("unreadable", None, f"cannot be read: {exc.strerror or exc}")
        return report

    def check(self, line: bytes, ended: bool) -> None:
        if not line.strip():
            return
        self.report.lines += 1
        try:
            obj = _DECODER.decode(line.decode("utf-8"))
        except (ValueError, RecursionError) as exc:
            if ended:
                self.add("not-json", self.number, f"not valid JSON ({_reason(exc)})")
            else:
                self.add("cut-off", self.number, "the last line is cut off")
            return
        if self.seq_field:
            self.check_seq(obj, self.seq_field)
        if self.time_field:
            self.check_time(obj, self.time_field)
        if self.volume_by:
            self.count_volume(obj)
        if not ended:
            self.add("cut-off", self.number, "the last line has no newline at its end")

    def count_volume(self, obj: Any) -> None:
        """Count one line under the value of the ``--volume-by`` field."""
        if self.volume_overflow:
            return
        if self.volume_counts is None:
            self.volume_counts = Counter()
        text = self.value(obj, self.volume_by)
        if text is None:
            return
        self.volume_counts[text] += 1
        if len(self.volume_counts) > _VOLUME_BY_MAX_VALUES:
            self.volume_overflow = True
            self.add(
                "volume-by", None,
                f"field {self.volume_by!r} has more than {_VOLUME_BY_MAX_VALUES:,} values in this "
                "file; the count per value stops here, and the file is left out of the per-value "
                "baseline",
            )

    def value(self, obj: Any, name: str) -> str | None:
        """Return a number or string field as text, or report what is there instead."""
        raw = obj
        for part in name.split("."):
            if not isinstance(raw, dict) or part not in raw:
                self.add("no-field", self.number, f"no field {name!r}")
                return None
            raw = raw[part]
        self.report.fields_found.add(name)
        if isinstance(raw, str):
            return raw
        shown = {dict: "an object", list: "a list"}.get(type(raw)) or json.dumps(raw)
        self.add("bad-value", self.number, f"field {name!r} is {shown}")
        return None

    def check_seq(self, obj: Any, name: str) -> None:
        text = self.value(obj, name)
        if text is None:
            return
        if not _WHOLE.fullmatch(text):
            self.add("bad-value", self.number, f"field {name!r} is not a whole number: {_short(text)}")
            return
        seq = int(text)
        before = self.last.seq
        since = " since the file before" if self.seq_from_earlier_file else ""
        self.last.seq = seq
        self.seq_from_earlier_file = False
        if before is None or seq == before + 1:
            return
        if seq > before:
            missing = seq - before - 1
            what = f"1 number missing ({before + 1})" if missing == 1 else (
                f"{missing:,} numbers missing ({before + 1} to {seq - 1})"
            )
            self.add("gap", self.number, what + since)
        elif seq == before:
            self.add("repeat", self.number, f"number {seq} is repeated" + since)
        else:
            self.add("back", self.number, f"number goes back from {before} to {seq}" + since)

    def check_time(self, obj: Any, name: str) -> None:
        text = self.value(obj, name)
        if text is None:
            return
        t = _parse_iso(text) if self.time_unit == "iso" else _parse_number(text, self.time_unit)
        if t is None:
            what = "an ISO 8601 time" if self.time_unit == "iso" else f"a time in {self.time_unit}"
            self.add("bad-value", self.number, f"field {name!r} is not {what}: {_short(text)}")
            return
        report = self.report
        report.earliest_ns = t if report.earliest_ns is None else min(report.earliest_ns, t)
        report.latest_ns = t if report.latest_ns is None else max(report.latest_ns, t)
        latest = self.last.time
        if latest is not None and latest - t > self.max_back_ns:
            since = " since the file before" if self.time_from_earlier_file else ""
            self.add(
                "time-back", self.number,
                f"time goes back by {seconds(latest - t)} s, from {iso_ns(latest)} to {iso_ns(t)}{since}",
            )
            latest = None
        if latest is None or t > latest:
            self.last.time = t
            self.time_from_earlier_file = False


    def check_volume(self, baseline: Collection[int], min_ratio: float) -> None:
        median = statistics.median(baseline)
        if self.report.lines < min_ratio * median:
            shown = f"{median:,.1f}".removesuffix(".0")
            files = "1 earlier file" if len(baseline) == 1 else f"{len(baseline)} earlier files"
            self.add(
                "low-volume", None,
                f"{self.report.lines:,} lines, below {min_ratio:g} x the median {shown} of the {files}",
            )

    def check_volume_by(
        self, baseline: Collection[Counter[str]], min_ratio: float, min_median: int,
        gone_reported: set[str],
    ) -> None:
        """Compare each value of the ``--volume-by`` field with its own earlier counts.

        The baseline holds one counter per earlier complete, non-empty file. A value is compared
        when it appears in at least half of them and its median there is at least ``min_median``;
        a value that was in the most recent file but is missing now is reported once as gone.
        """
        counts = self.volume_counts
        if counts is None:
            return
        name = self.volume_by
        for value in sorted(counts):
            earlier = [counter[value] for counter in baseline if value in counter]
            if len(earlier) * 2 < len(baseline):
                continue  # too new to have a baseline of its own
            median = statistics.median(earlier)
            if median < min_median:
                continue
            if counts[value] < min_ratio * median:
                shown = f"{median:,.1f}".removesuffix(".0")
                files = "1 earlier file" if len(earlier) == 1 else f"{len(earlier)} earlier files"
                self.add(
                    "volume-low", None,
                    f"{name} {value} has {counts[value]:,} lines, "
                    f"below {min_ratio:g} x the median {shown} of the {files}",
                )
        previous = baseline[-1]
        for value in sorted(set(previous) - set(counts)):
            if value in gone_reported:
                continue
            gone_reported.add(value)
            self.add(
                "volume-gone", None,
                f"{name} {value} is not seen today; it was in the previous file",
            )


def _reject_constant(name: str) -> None:
    raise ValueError(f"{name} is not JSON")


# Numbers stay text: exact at any size, and the same as a number that was written as a string.
_DECODER = json.JSONDecoder(parse_float=str, parse_int=str, parse_constant=_reject_constant)


def _reason(exc: Exception) -> str:
    if isinstance(exc, json.JSONDecodeError):
        return f"{exc.msg} at character {exc.pos + 1}"
    if isinstance(exc, UnicodeDecodeError):
        return f"not UTF-8 at byte {exc.start + 1}"
    return "nested too deeply" if isinstance(exc, RecursionError) else str(exc)


def _short(text: str) -> str:
    return repr(text if len(text) <= 40 else text[:37] + "...")


def _parse_number(text: str, unit: str) -> int | None:
    if not _DECIMAL.fullmatch(text):
        return None
    try:
        ns = Decimal(text) * NS_PER_UNIT[unit]
    except DecimalException:
        return None
    return int(ns) if _MIN_NS <= ns <= _MAX_NS else None


def _parse_iso(text: str) -> int | None:
    try:
        moment = dt.datetime.fromisoformat(text)
        moment = moment.replace(tzinfo=dt.UTC) if moment.tzinfo is None else moment.astimezone(dt.UTC)
    except (ValueError, OverflowError):
        return None
    delta = moment - EPOCH
    return ((delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds) * 1_000


def seconds(ns: int) -> str:
    """Format nanoseconds as seconds without trailing zeros."""
    whole, rest = divmod(ns, NS_PER_UNIT["s"])
    return f"{whole:,}" + (f".{rest:09d}".rstrip("0") if rest else "")


def iso_ns(ns: int) -> str:
    """Format UTC epoch nanoseconds as an ISO 8601 UTC time without trailing zeros."""
    whole, rest = divmod(ns, NS_PER_UNIT["s"])
    text = (EPOCH + dt.timedelta(seconds=whole)).replace(tzinfo=None).isoformat()
    return text + (f".{rest:09d}".rstrip("0") if rest else "") + "Z"


def _split(chunks: Iterable[bytes], limit: int, source: Path) -> Iterator[tuple[bytes, bool]]:
    """Yield ``(line, ended)`` without the newline; only a last line without one has not ended."""
    pending: list[bytes] = []
    size = 0
    for chunk in chunks:
        for piece in BytesIO(chunk):
            ended = piece.endswith(b"\n")
            size += len(piece) - ended
            check_record_size(size, limit, source)
            pending.append(piece[:-1] if ended else piece)
            if ended:
                yield b"".join(pending), True
                pending.clear()
                size = 0
    if pending:
        yield b"".join(pending), False


def _chunks(fh: BinaryIO) -> Iterator[bytes]:
    """Yield the content in bounded pieces. The first bytes decide the format, not the name."""
    start = fh.peek(4)[:4]  # type: ignore[attr-defined]
    if start.startswith(_GZIP_MAGIC):
        return _gzip_chunks(fh)
    if start in _ZSTD_MAGICS:
        return frame_chunks(fh)
    return iter(lambda: fh.read(_READ_BYTES), b"")


def _gzip_chunks(fh: BinaryIO) -> Iterator[bytes]:
    with gzip.GzipFile(fileobj=fh) as reader:
        try:
            # read1 hands over what was decompressed before it meets a cut-off end.
            while chunk := reader.read1(_READ_BYTES):
                yield chunk
        except EOFError:
            raise CutOff from None
