"""Layout and lifecycle of a rawseal archive.

Files are organized under ``raw_dir`` by stream, partition key, UTC day, and UTC hour::

    raw/{stream}/{key}/{YYYY-MM-DD}/{HH}.jsonl.part   open: uncompressed, append-only
    raw/{stream}/{key}/{YYYY-MM-DD}/{HH}.jsonl        closed: read-only, awaiting sealing
    raw/{stream}/{key}/{YYYY-MM-DD}/{HH}.jsonl.zst    sealed: compressed once, immutable
    raw/{stream}/{key}/{YYYY-MM-DD}/{HH}.seal.json    per-hour hashes written by the sealer

Stream names are data, not a fixed list: any name matching ``[a-z0-9_-]{1,64}`` is valid,
and callers may optionally supply an allowlist of stream names.
"""

from __future__ import annotations

import json
import os
import re
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import NamedTuple

from .timeutil import DAY_RE as DAY_RE
from .timeutil import day_str, hour_str, is_valid_day, validate_day

ALL = "ALL"

PART = "part"
CLOSED = "closed"
SEALED = "sealed"
SEAL_META = "seal_meta"
TMP = "tmp"

STREAM_RE = re.compile(r"^[a-z0-9_-]{1,64}$", re.ASCII)
KEY_RE = re.compile(r"^[A-Za-z0-9._:@+-]{1,128}$", re.ASCII)
HOUR_RE = re.compile(r"^(?:[01]\d|2[0-3])$", re.ASCII)
_TMP_RE = re.compile(r"^(?P<hour>[01]\d|2[0-3])\.(?:jsonl\.zst|seal\.json)(?:\.[^/]+)?\.tmp$", re.ASCII)

_SUFFIXES = (  # longest first
    (".jsonl.part", PART),
    (".jsonl.zst", SEALED),
    (".seal.json", SEAL_META),
    (".jsonl", CLOSED),
)
_ENDINGS = {state: suffix for suffix, state in _SUFFIXES} | {TMP: ".tmp"}
_SEALED_HOUR = {"jsonl.zst", "seal.json"}  # what is left of an hour that needs no more work


def validate_stream(stream: str) -> str:
    """Validate that ``stream`` matches ``[a-z0-9_-]{1,64}`` and return it."""
    if not isinstance(stream, str) or not STREAM_RE.fullmatch(stream):
        raise ValueError(f"invalid stream name {stream!r}: expected [a-z0-9_-]{{1,64}}")
    return stream


def validate_key(key: str) -> str:
    """Validate that ``key`` is a safe single path segment and return it."""
    if not isinstance(key, str) or key in {".", ".."} or not KEY_RE.fullmatch(key):
        raise ValueError(
            f"invalid partition key {key!r}: expected [A-Za-z0-9._:@+-]{{1,128}} (not '.' or '..')"
        )
    return key


@dataclass(frozen=True, order=True)
class RawFileId:
    """Identifier of one hourly archive file across all lifecycle states."""

    day: str
    hour: str
    stream: str
    key: str

    def __post_init__(self) -> None:
        """Validate ``day``, ``hour``, ``stream``, and ``key`` to prevent unsafe paths."""
        validate_day(self.day)
        if not isinstance(self.hour, str) or not HOUR_RE.fullmatch(self.hour):
            raise ValueError(f"invalid UTC hour {self.hour!r}: expected 00..23")
        validate_stream(self.stream)
        validate_key(self.key)

    def dir(self, raw_dir: Path) -> Path:
        """Return the directory holding this hour file under ``raw_dir``."""
        return Path(raw_dir) / self.stream / self.key / self.day

    def part_path(self, raw_dir: Path) -> Path:
        """Return the open ``.jsonl.part`` path."""
        return self.dir(raw_dir) / f"{self.hour}.jsonl.part"

    def closed_path(self, raw_dir: Path) -> Path:
        """Return the closed ``.jsonl`` path."""
        return self.dir(raw_dir) / f"{self.hour}.jsonl"

    def sealed_path(self, raw_dir: Path) -> Path:
        """Return the sealed ``.jsonl.zst`` path."""
        return self.dir(raw_dir) / f"{self.hour}.jsonl.zst"

    def seal_meta_path(self, raw_dir: Path) -> Path:
        """Return the per-hour ``.seal.json`` metadata path."""
        return self.dir(raw_dir) / f"{self.hour}.seal.json"

    def path(self, raw_dir: Path, state: str) -> Path:
        """Return the file path corresponding to lifecycle ``state``."""
        mapping = {
            PART: self.part_path,
            CLOSED: self.closed_path,
            SEALED: self.sealed_path,
            SEAL_META: self.seal_meta_path,
        }
        return mapping[state](raw_dir)

    def rel_sealed(self) -> str:
        """Return the store-relative path of the sealed ``.jsonl.zst`` file."""
        return f"raw/{self.stream}/{self.key}/{self.day}/{self.hour}.jsonl.zst"

    def rel_seal_meta(self) -> str:
        """Return the store-relative path of the ``.seal.json`` sidecar."""
        return f"raw/{self.stream}/{self.key}/{self.day}/{self.hour}.seal.json"

    @property
    def hour_key(self) -> tuple[str, str]:
        """Return ``(day, hour)`` for chronological comparisons."""
        return (self.day, self.hour)


def raw_writer_lock_path(raw_dir: Path) -> Path:
    """Return the lock that allows one ``RawWriter`` per raw directory, whatever its state directory."""
    return Path(raw_dir) / ".writer.lock"


def crash_gaps_path(raw_dir: Path) -> Path:
    """Return the record of ``seq`` ranges a ``RawWriter(unflushed="keep")`` kept after a crash."""
    return Path(raw_dir) / ".crash_gaps.json"


def restart_skips_path(raw_dir: Path) -> Path:
    """Return the record of ``seq`` ranges that earlier writers reserved and never confirmed."""
    return Path(raw_dir) / ".restart_skips.json"


def read_crash_gaps(raw_dir: Path) -> list[list[int]]:
    """Return the valid ``[first, last]`` seq ranges in ``raw_dir/.crash_gaps.json``, sorted."""
    return _read_ranges(crash_gaps_path(raw_dir))


def read_restart_skips(raw_dir: Path) -> list[list[int]]:
    """Return the valid ``[first, last]`` seq ranges in ``raw_dir/.restart_skips.json``, sorted."""
    return _read_ranges(restart_skips_path(raw_dir))


def _read_ranges(path: Path) -> list[list[int]]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    ranges = data.get("ranges") if isinstance(data, dict) else None
    if not isinstance(ranges, list):
        return []
    return sorted(
        [r[0], r[1]]
        for r in ranges
        if isinstance(r, list) and len(r) == 2
        and all(isinstance(v, int) and not isinstance(v, bool) for v in r) and 0 < r[0] <= r[1]
    )


def day_lock_path(raw_dir: Path, day: str) -> Path:
    """Return the lock shared by final publication and new hour files for this UTC day."""
    validate_day(day)
    return raw_dir / f".{day}.publication.lock"


def finalized_day_path(raw_dir: Path, day: str) -> Path:
    """Return the durable writer fence for an immutable UTC daily manifest."""
    validate_day(day)
    return raw_dir / f".{day}.finalized"


def file_id(stream: str, key: str, t_ms: int) -> RawFileId:
    """Build the ``RawFileId`` for ``(stream, key)`` at UTC millisecond timestamp ``t_ms``."""
    return RawFileId(day_str(t_ms), hour_str(t_ms), validate_stream(stream), validate_key(key))


def hour_key(t_ms: int) -> tuple[str, str]:
    """Return the UTC ``(YYYY-MM-DD, HH)`` key for ``t_ms``."""
    return (day_str(t_ms), hour_str(t_ms))


def discover_streams(raw_dir: Path) -> list[str]:
    """Discover valid stream directory names directly under ``raw_dir``, sorted alphabetically."""
    raw_dir = Path(raw_dir)
    if not raw_dir.is_dir():
        return []
    found: list[str] = []
    for entry in os.scandir(raw_dir):
        if entry.is_dir() and STREAM_RE.fullmatch(entry.name):
            found.append(entry.name)
    found.sort()
    return found


def _parse_name(name: str) -> tuple[str, str] | None:
    """Return ``(hour, state)`` of a raw file's name, or ``None`` if it is not one."""
    if name.endswith(".tmp"):
        tmp_match = _TMP_RE.fullmatch(name)
        return None if tmp_match is None else (tmp_match.group("hour"), TMP)
    for suffix, state in _SUFFIXES:
        if name.endswith(suffix):
            hour = name[: -len(suffix)]
            return (hour, state) if HOUR_RE.fullmatch(hour) else None
    return None


def parse_path(
    path: Path,
    streams: Iterable[str] | None = None,
) -> tuple[RawFileId, str] | None:
    """Parse ``path`` into ``(RawFileId, state)``, or return ``None`` if it is not a raw file."""
    path = Path(path)
    parsed = _parse_name(path.name)
    if parsed is None:
        return None
    hour, state = parsed
    day = path.parent.name
    key = path.parent.parent.name
    stream = path.parent.parent.parent.name
    if not is_valid_day(day):
        return None
    if key in {".", ".."} or not KEY_RE.fullmatch(key):
        return None
    if not STREAM_RE.fullmatch(stream):
        return None
    if streams is not None and stream not in streams:
        return None
    return RawFileId(day, hour, stream, key), state


class _DayDir(NamedTuple):
    stream: str
    key: str
    day: str
    path: str

    def files(self, names: Iterable[str]) -> Iterator[tuple[RawFileId, Path, str]]:
        """Yield the raw files among ``names`` in this directory."""
        for name in names:
            parsed = _parse_name(name)
            if parsed is not None:
                fid = RawFileId(self.day, parsed[0], self.stream, self.key)
                yield fid, Path(self.path, name), parsed[1]


def _day_dirs(
    raw_dir: Path,
    streams: Iterable[str] | None = None,
    keys: set[str] | None = None,
    days: set[str] | None = None,
) -> Iterator[_DayDir]:
    """Yield every directory whose name is a UTC day, whatever the name of its key directory."""
    raw_dir = Path(raw_dir)
    if streams is not None:
        stream_list = list(dict.fromkeys(validate_stream(s) for s in streams))
    else:
        stream_list = discover_streams(raw_dir)
    for stream in stream_list:
        sdir = raw_dir / stream
        if not sdir.is_dir():
            continue
        for key_entry in os.scandir(sdir):
            key = key_entry.name
            if (keys is not None and key not in keys) or not key_entry.is_dir():
                continue
            for day_entry in os.scandir(key_entry.path):
                day = day_entry.name
                if days is not None and day not in days:
                    continue
                if day_entry.is_dir() and is_valid_day(day):
                    yield _DayDir(stream, key, day, day_entry.path)


def _sort_files(files: list[tuple[RawFileId, Path, str]]) -> list[tuple[RawFileId, Path, str]]:
    files.sort(key=lambda item: (item[0], item[2], str(item[1])))
    return files


def _files_in(
    day_dirs: Iterable[_DayDir], states: Iterable[str] | None = None
) -> list[tuple[RawFileId, Path, str]]:
    """List the raw files in ``day_dirs``. Names with another ending than wanted are not parsed."""
    wanted = _ENDINGS if states is None else set(states) & _ENDINGS.keys()
    endings = tuple(_ENDINGS[state] for state in wanted)
    out: list[tuple[RawFileId, Path, str]] = []
    for day_dir in day_dirs:
        if KEY_RE.fullmatch(day_dir.key):
            names = [f.name for f in os.scandir(day_dir.path) if f.name.endswith(endings)]
            out.extend(day_dir.files(names))
    return out


def list_files(
    raw_dir: Path,
    days: Iterable[str] | None = None,
    streams: Iterable[str] | None = None,
    keys: Iterable[str] | None = None,
    states: Iterable[str] | None = None,
    *,
    include_all_key: bool = False,
) -> list[tuple[RawFileId, Path, str]]:
    """List raw archive files matching optional filters, sorted by ``(id, state)``."""
    day_set = set(days) if days is not None else None
    key_set = set(keys) if keys is not None else None
    if key_set is not None and include_all_key:
        key_set.add(ALL)
    return _sort_files(_files_in(_day_dirs(raw_dir, streams, key_set, day_set), states))


def newest_files(
    raw_dir: Path,
    n_days: int,
    streams: Iterable[str] | None = None,
    states: Iterable[str] | None = None,
) -> list[tuple[RawFileId, Path, str]]:
    """Like :func:`list_files`, for the newest ``n_days`` days that have such files.

    Older days are not opened, so the time does not grow with the files of the whole history.
    """
    states = None if states is None else set(states)
    by_day: dict[str, list[_DayDir]] = {}
    for day_dir in _day_dirs(raw_dir, streams):
        by_day.setdefault(day_dir.day, []).append(day_dir)
    out: list[tuple[RawFileId, Path, str]] = []
    for day in sorted(by_day, reverse=True):
        if n_days <= 0:
            break
        found = _files_in(by_day[day], states)
        out.extend(found)
        n_days -= bool(found)
    return _sort_files(out)


def unfinished_files(
    raw_dir: Path, streams: Iterable[str] | None = None
) -> list[tuple[RawFileId, Path, str]]:
    """Like :func:`list_files`, without the hours that need no more work.

    Those have a sealed file, its ``seal.json`` and nothing else. In a store with a long
    history that is nearly every hour, so their names are only compared and not parsed.
    """
    out: list[tuple[RawFileId, Path, str]] = []
    for day_dir in _day_dirs(raw_dir, streams):
        if not KEY_RE.fullmatch(day_dir.key):
            continue
        endings: dict[str, set[str]] = {}
        for entry in os.scandir(day_dir.path):
            hour, _, ending = entry.name.partition(".")
            endings.setdefault(hour, set()).add(ending)
        for hour, found in endings.items():
            if found != _SEALED_HOUR:
                out.extend(day_dir.files(f"{hour}.{ending}" for ending in found))
    return _sort_files(out)


def readable_files(
    raw_dir: Path,
    days: Iterable[str] | None = None,
    streams: Iterable[str] | None = None,
    keys: Iterable[str] | None = None,
    *,
    include_all_key: bool = False,
) -> dict[RawFileId, tuple[Path, str]]:
    """Return one readable file per hour id, preferring ``closed > sealed > part``.

    A closed file is uncompressed and cheapest to read; while the sealer works on it, a
    sealed copy may also exist. An open ``part`` file is read only up to its last newline.
    """
    rank = {CLOSED: 0, SEALED: 1, PART: 2}
    best: dict[RawFileId, tuple[Path, str]] = {}
    for fid, path, state in list_files(
        raw_dir,
        days=days,
        streams=streams,
        keys=keys,
        states=(PART, CLOSED, SEALED),
        include_all_key=include_all_key,
    ):
        cur = best.get(fid)
        if cur is None or rank[state] < rank[cur[1]]:
            best[fid] = (path, state)
    return best


def days_present(raw_dir: Path, streams: Iterable[str] | None = None) -> list[str]:
    """Return all UTC ``YYYY-MM-DD`` dates that have directories under ``raw_dir``."""
    return sorted({day_dir.day for day_dir in _day_dirs(raw_dir, streams)})
