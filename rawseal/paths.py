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
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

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


def read_crash_gaps(raw_dir: Path) -> list[list[int]]:
    """Return the valid ``[first, last]`` seq ranges in ``raw_dir/.crash_gaps.json``, sorted."""
    try:
        data = json.loads(crash_gaps_path(raw_dir).read_text(encoding="utf-8"))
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


def parse_path(
    path: Path,
    streams: Iterable[str] | None = None,
) -> tuple[RawFileId, str] | None:
    """Parse ``path`` into ``(RawFileId, state)``, or return ``None`` if it is not a raw file."""
    path = Path(path)
    name = path.name
    state = ""
    hour = ""
    tmp_match = _TMP_RE.fullmatch(name)
    if tmp_match is not None:
        hour = tmp_match.group("hour")
        state = TMP
    else:
        for suffix, candidate in _SUFFIXES:
            if name.endswith(suffix):
                hour = name[: -len(suffix)]
                state = candidate
                break
        else:
            return None
        if not HOUR_RE.fullmatch(hour):
            return None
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
    raw_dir = Path(raw_dir)
    out: list[tuple[RawFileId, Path, str]] = []
    day_set = set(days) if days is not None else None
    if streams is not None:
        stream_list = list(dict.fromkeys(validate_stream(s) for s in streams))
        allowed_streams: set[str] | None = set(stream_list)
    else:
        stream_list = discover_streams(raw_dir)
        allowed_streams = None
    key_set = set(keys) if keys is not None else None
    state_set = set(states) if states is not None else None
    for stream in stream_list:
        sdir = raw_dir / stream
        if not sdir.is_dir():
            continue
        for key_entry in os.scandir(sdir):
            if not key_entry.is_dir():
                continue
            if key_set is not None and key_entry.name not in key_set and (
                not include_all_key or key_entry.name != ALL
            ):
                continue
            for day_entry in os.scandir(key_entry.path):
                if not day_entry.is_dir():
                    continue
                if day_set is not None and day_entry.name not in day_set:
                    continue
                if not is_valid_day(day_entry.name):
                    continue
                for f in os.scandir(day_entry.path):
                    parsed = parse_path(Path(f.path), streams=allowed_streams)
                    if parsed is None:
                        continue
                    fid, state = parsed
                    if state_set is not None and state not in state_set:
                        continue
                    out.append((fid, Path(f.path), state))
    out.sort(key=lambda item: (item[0], item[2], str(item[1])))
    return out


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
    raw_dir = Path(raw_dir)
    stream_list = (
        list(dict.fromkeys(validate_stream(s) for s in streams))
        if streams is not None
        else discover_streams(raw_dir)
    )
    days: set[str] = set()
    for stream in stream_list:
        sdir = raw_dir / stream
        if not sdir.is_dir():
            continue
        for key_entry in os.scandir(sdir):
            if not key_entry.is_dir():
                continue
            for day_entry in os.scandir(key_entry.path):
                if day_entry.is_dir() and is_valid_day(day_entry.name):
                    days.add(day_entry.name)
    return sorted(days)
