"""Daily manifest of sealed raw files with hash-chaining and completeness checks.

``manifests/{DAY}.json`` lists every sealed file for a UTC day (path, stream, key,
hour, line count, first/last ``seq`` and ``t``, sizes, content and compressed SHA-256
digests, compression settings) and carries the SHA-256 of the previous manifest, so an
edit to an earlier day breaks the chain unless every later manifest is rebuilt too.
``{DAY}.json.sha256`` stores the manifest's own SHA-256 digest. A copy of it outside the
store is what shows a rebuilt chain (``verify_anchors``).

Completeness:
* ``seq`` is contiguous within one writer run; jumps are permitted only immediately
  before a restart event and inside the ranges that a restarted writer recorded (unused
  numbers from a previous reserved sequence block).
* Receive time ``t`` must never decrease along ``seq``.
* Streams are discovered dynamically from the archive directory tree (or restricted via
  ``streams``). Callers may optionally pass ``required_streams`` to require at least one
  sealed file for those streams in every active hour of the day.
"""

from __future__ import annotations

import bisect
import errno
import hashlib
import heapq
import json
import re
import statistics
from array import array
from collections.abc import Callable, Collection, Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .fsutil import atomic_write_bytes, read_regular, sha256_file, single_instance
from .paths import (
    CLOSED,
    PART,
    SEAL_META,
    SEALED,
    TMP,
    RawFileId,
    day_lock_path,
    days_present,
    finalized_day_path,
    list_files,
    read_crash_gaps,
    read_restart_skips,
    validate_stream,
)
from .record import (
    DEFAULT_MAX_RECORD_BYTES,
    DamagedFile,
    RecordTooLong,
    parse_record_line,
    split_record_chunk,
    validate_record_limit,
)
from .timeutil import DAY_MS, Clock, day_start_ms, is_valid_day, validate_day
from .zst import SealedReader

MANIFEST_VERSION = 1
DEFAULT_RESTART_EVENT = "writer_start"
_SCAN_CHUNK = 1 << 20


class NotReady(RuntimeError):
    """Raised when an archive day cannot be finalized or verified for publication."""


def manifest_path(manifest_dir: Path, day: str) -> Path:
    """Return the manifest JSON path for UTC date ``day``."""
    validate_day(day)
    return Path(manifest_dir) / f"{day}.json"


def manifest_days(manifest_dir: Path) -> list[str]:
    """Return sorted UTC date strings for manifests present under ``manifest_dir``."""
    mdir = Path(manifest_dir)
    if not mdir.is_dir():
        return []
    return sorted(p.stem for p in mdir.glob("????-??-??.json") if is_valid_day(p.stem))


def latest_manifest_before(manifest_dir: Path, day: str) -> tuple[str, Path] | None:
    """Return ``(prev_day, path)`` for the latest manifest strictly earlier than ``day``."""
    validate_day(day)
    best: tuple[str, Path] | None = None
    for d in manifest_days(manifest_dir):
        if d < day:
            best = (d, manifest_path(manifest_dir, d))
    return best


def load_manifest(manifest_dir: Path, day: str) -> dict[str, Any] | None:
    """Load and return the manifest dict for ``day``, or ``None`` if absent or invalid.

    Raises ``OSError`` when the manifest exists but is not a regular file, so no caller
    ever reads manifest history through a symlink.
    """
    path = manifest_path(manifest_dir, day)
    try:
        data = read_regular(path)
    except FileNotFoundError:
        return None
    try:
        val = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return None
    return val if isinstance(val, dict) else None


def _percentile(sorted_vals: list[int], p: float) -> float:
    if not sorted_vals:
        return 0.0
    k = (len(sorted_vals) - 1) * p / 100.0
    lo = int(k)
    hi = min(lo + 1, len(sorted_vals) - 1)
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (k - lo)


def _make_restart_detector(
    restart_stream: str | None,
    restart_event: str | None,
    is_restart: Callable[[RawFileId, bytes], bool] | None,
) -> Callable[[RawFileId, bytes, dict[str, Any]], bool]:
    if is_restart is not None:
        return lambda fid, line, _obj: is_restart(fid, line)
    if not restart_event:
        return lambda _fid, _line, _obj: False
    target_stream = validate_stream(restart_stream) if restart_stream is not None else None

    def _detect(fid: RawFileId, _line: bytes, obj: dict[str, Any]) -> bool:
        if target_stream is not None and fid.stream != target_stream:
            return False
        payload = obj.get("payload")
        if isinstance(payload, dict):
            return payload.get("event") == restart_event
        if isinstance(payload, str):
            try:
                inner = json.loads(payload)
            except ValueError:
                return False
            return isinstance(inner, dict) and inner.get("event") == restart_event
        return False

    return _detect


@dataclass
class _ScannedFile:
    lines: int = 0
    content_bytes: int = 0
    content_sha256: str = ""
    first_seq: int | None = None
    last_seq: int | None = None
    first_t: int | None = None
    last_t: int | None = None


def _scan(
    fid: RawFileId,
    path: Path,
    restart_fn: Callable[[RawFileId, bytes, dict[str, Any]], bool],
    scanned: _ScannedFile,
    problems: list[str],
    max_record_bytes: int,
) -> Iterator[tuple[int, int, RawFileId, bool]]:
    digest = hashlib.sha256()
    total_bytes = 0
    rest = b""
    line_num = 0
    try:
        with open(path, "rb") as fh:
            reader = SealedReader(fh, path)
            while True:
                chunk = reader.read(_SCAN_CHUNK)
                if not chunk:
                    break
                digest.update(chunk)
                total_bytes += len(chunk)
                split_lines, rest = split_record_chunk(rest, chunk, max_record_bytes, path)
                for line in split_lines:
                    if not line:
                        continue
                    line_num += 1
                    try:
                        seq_val, t_val, obj = parse_record_line(line)
                    except (ValueError, UnicodeDecodeError) as exc:
                        problems.append(
                            f"{fid.rel_sealed()}: invalid JSON record at line {line_num}: {exc}"
                        )
                        continue
                    scanned.lines += 1
                    if scanned.first_seq is None:
                        scanned.first_seq, scanned.first_t = seq_val, t_val
                    scanned.last_seq, scanned.last_t = seq_val, t_val
                    yield seq_val, t_val, fid, restart_fn(fid, line, obj)
            if rest:
                problems.append(f"{fid.rel_sealed()}: sealed file does not end with a newline")
    except (DamagedFile, RecordTooLong) as exc:
        problems.append(str(exc))
    except Exception as exc:
        problems.append(f"{fid.rel_sealed()}: decompression failed: {type(exc).__name__}: {exc}")
    finally:
        scanned.content_bytes = total_bytes
        scanned.content_sha256 = digest.hexdigest()


def _split_gap(
    first: int,
    last: int,
    ranges: list[list[int]],
    inside: list[list[int]],
    outside: list[list[int]],
) -> None:
    """Split ``[first, last]``: parts within the recorded ``ranges`` go to ``inside``."""
    pos = first
    for lo, hi in ranges:
        if hi < pos or lo > last:
            continue
        if lo > pos:
            outside.append([pos, lo - 1])
        inside.append([max(pos, lo), min(hi, last)])
        pos = min(hi, last) + 1
        if pos > last:
            return
    if pos <= last:
        outside.append([pos, last])


def build_manifest(
    raw_dir: Path,
    manifest_dir: Path,
    day: str,
    clock: Clock | None = None,
    write: bool = True,
    *,
    streams: Iterable[str] | None = None,
    required_streams: Iterable[str] | None = None,
    restart_stream: str | None = None,
    restart_event: str | None = DEFAULT_RESTART_EVENT,
    is_restart: Callable[[RawFileId, bytes], bool] | None = None,
    provisional: bool = False,
    strict: bool = False,
    max_record_bytes: int = DEFAULT_MAX_RECORD_BYTES,
) -> dict[str, Any]:
    """Build (and optionally persist) the hash-chained daily manifest for UTC ``day``."""
    validate_day(day)
    validate_record_limit(max_record_bytes)
    clock = clock or Clock()
    raw_dir = Path(raw_dir)
    manifest_dir = Path(manifest_dir)
    if write and streams is not None:
        raise ValueError(
            "cannot write a daily manifest with a streams filter; "
            "use write=False (--dry-run) for filtered inspection"
        )
    target = (
        manifest_dir / f"{day}.provisional.json" if provisional else manifest_path(manifest_dir, day)
    )
    if write and not provisional:
        if target.exists() and _digest_path(target).exists():
            raise FileExistsError(f"manifest for {day} already exists; manifests never change")
        if not target.exists():
            _reject_later_manifest(manifest_dir, day)
    day_over = clock.now_ms() >= day_start_ms(day) + DAY_MS
    if not day_over and not provisional:
        raise NotReady(f"UTC day {day} has not ended; use provisional mode for a snapshot")
    stream_list = (
        list(dict.fromkeys(validate_stream(s) for s in streams)) if streams is not None else None
    )
    req_streams = (
        list(dict.fromkeys(validate_stream(s) for s in required_streams))
        if required_streams is not None
        else []
    )
    restart_fn = _make_restart_detector(restart_stream, restart_event, is_restart)

    files = list_files(raw_dir, days=[day], streams=stream_list)
    blocking = [str(p) for _f, p, s in files if s in (PART, CLOSED, TMP)]
    if blocking and not provisional:
        raise NotReady(f"{len(blocking)} unsealed file(s) for {day}, e.g. {blocking[0]}")

    metas = {fid: p for fid, p, s in files if s == SEAL_META}
    sealed = {fid: p for fid, p, s in files if s == SEALED}
    problems: list[str] = []
    if not day_over:
        problems.append(f"UTC day {day} has not ended")
    if blocking:
        problems.append(f"{len(blocking)} unsealed file(s) for {day}")
    for fid in sorted(set(metas) ^ set(sealed)):
        problems.append(f"{fid.rel_sealed()}: sealed file and seal.json do not match up")

    usable = sorted(set(metas) & set(sealed))
    day0 = day_start_ms(day)
    meta_of: dict[RawFileId, dict[str, Any]] = {}
    for fid in usable:
        try:
            raw_meta = json.loads(metas[fid].read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            problems.append(f"{fid.rel_seal_meta()}: invalid seal.json: {exc}")
            meta_of[fid] = {}
            continue
        if not isinstance(raw_meta, dict):
            problems.append(f"{fid.rel_seal_meta()}: seal.json must be a JSON object")
            meta_of[fid] = {}
        else:
            meta_of[fid] = raw_meta

    file_hash = {fid: sha256_file(sealed[fid]) for fid in usable}
    for fid in usable:
        expected_sha = meta_of[fid].get("zst_sha256")
        expected_bytes = meta_of[fid].get("zst_bytes")
        actual_sha, actual_bytes = file_hash[fid]
        if actual_sha != expected_sha or (
            expected_bytes is not None and actual_bytes != expected_bytes
        ):
            problems.append(f"{fid.rel_sealed()}: file hash or size differs from seal.json")

    # Previous manifest: chain link and cross-day sequence continuity.
    prev = latest_manifest_before(manifest_dir, day)
    prev_info: dict[str, str] | None = None
    prev_seq: int | None = None
    prev_t: int | None = None
    if prev is not None:
        pman: Any = None
        try:
            pdata = read_regular(prev[1])
            prev_info = {"day": prev[0], "sha256": hashlib.sha256(pdata).hexdigest()}
            pman = json.loads(pdata)
        except (OSError, ValueError) as exc:
            # A link (ELOOP) or another special file (EINVAL) is no manifest. Publishing refuses
            # it, so a dry run and a provisional manifest must not report the day as fine.
            if isinstance(exc, OSError) and exc.errno in (errno.ELOOP, errno.EINVAL):
                raise
            problems.append(f"{prev[0]}: previous manifest is unreadable or invalid JSON: {exc}")
        else:
            if not isinstance(pman, dict):
                problems.append(f"{prev[0]}: previous manifest JSON must be an object")
            else:
                # Continue from the newest earlier manifest that actually has a
                # sequence. An empty day writes a manifest with last_seq=null;
                # stopping there would hide events lost before this day's first
                # surviving event. Walk back further until a real last_seq is
                # found. The `prev` chain link still points at the adjacent day.
                # Load older manifests lazily, only while no sequence has been
                # found. Filling a list up front opened every older manifest on
                # every build, even when the previous day already had a last_seq.
                older_days = iter([d for d in reversed(manifest_days(manifest_dir)) if d < prev[0]])
                looked_at: str | None = prev[0]
                candidate: dict[str, Any] | None = pman
                while looked_at is not None:
                    totals = candidate.get("totals") if candidate is not None else None
                    ps = totals.get("last_seq", "missing") if isinstance(totals, dict) else "missing"
                    # Every version writes a number here, or null for a day without events.
                    if ps is not None and (not isinstance(ps, int) or isinstance(ps, bool)):
                        # Stop here: seen from a still older day, the events of this
                        # day would look missing although they are in the archive.
                        problems.append(
                            f"{looked_at}: earlier manifest is damaged and its last sequence number "
                            "is unknown, so events lost after that day cannot be ruled out"
                        )
                        break
                    prev_seq = ps
                    pt = totals.get("last_t")
                    if isinstance(pt, int) and not isinstance(pt, bool):
                        prev_t = pt
                    if prev_seq is not None:
                        break
                    looked_at = next(older_days, None)
                    if looked_at is not None:
                        try:
                            candidate = load_manifest(manifest_dir, looked_at)
                        except OSError:
                            problems.append(
                                f"{looked_at}: earlier manifest cannot be read as a regular "
                                "file, so events lost after that day cannot be ruled out"
                            )
                            break

    # Days between the previous manifest and this one that hold archive files but have no
    # manifest of their own. Publishing this day would leave them outside the chain for good.
    unmanifested = [
        other
        for other in days_present(raw_dir, streams=stream_list)
        if other < day
        and (prev is None or other > prev[0])
        and list_files(raw_dir, days=[other], streams=stream_list)
    ]
    for other in unmanifested:
        problems.append(f"{other}: archive files but no manifest; build that day first")

    # Single merged pass across each UTC hour, verifying JSON and content hashes/bounds.
    scanned_of = {fid: _ScannedFile() for fid in usable}
    per_stream_sec: dict[str, array] = {}
    duplicates = 0
    out_of_order = 0
    t_backwards = 0
    outside_day: dict[RawFileId, tuple[int, int, int]] = {}
    missing: list[list[int]] = []
    restart_skips: list[list[int]] = []
    crash_skips: list[list[int]] = []
    crash_ranges = read_crash_gaps(raw_dir)
    restart_ranges = read_restart_skips(raw_dir)
    restarts: list[int] = []
    downtime: list[dict[str, int]] = []
    first_seq: int | None = None
    last_seq: int | None = None
    first_t: int | None = None
    last_t: int | None = None
    hours = sorted({fid.hour for fid in usable})
    for hour in hours:
        hour_files = [fid for fid in usable if fid.hour == hour]
        merged = heapq.merge(
            *[
                _scan(fid, sealed[fid], restart_fn, scanned_of[fid], problems, max_record_bytes)
                for fid in hour_files
            ],
            key=lambda item: item[0],
        )
        for seq_val, t_val, fid, restart_flag in merged:
            sec = per_stream_sec.get(fid.stream)
            if sec is None:
                sec = per_stream_sec[fid.stream] = array("l", [0]) * 86400
            idx = (t_val - day0) // 1000
            if 0 <= idx < 86400:
                sec[idx] += 1
            else:
                count, first_outside, _ = outside_day.get(fid, (0, seq_val, seq_val))
                outside_day[fid] = (count + 1, first_outside, seq_val)
            if restart_flag:
                restarts.append(seq_val)
                if prev_t is not None and t_val > prev_t:
                    # Time between the last event before a writer start and the start itself:
                    # the recorder was not running then, so nothing was captured.
                    downtime.append({"from_t": prev_t, "to_t": t_val, "ms": t_val - prev_t})
            if prev_seq is not None:
                if seq_val == prev_seq:
                    duplicates += 1
                elif seq_val < prev_seq:
                    out_of_order += 1
                elif seq_val > prev_seq + 1:
                    if restart_flag:
                        restart_skips.append([prev_seq + 1, seq_val - 1])
                    else:
                        unexplained: list[list[int]] = []
                        _split_gap(prev_seq + 1, seq_val - 1, crash_ranges, crash_skips, unexplained)
                        for lo, hi in unexplained:
                            _split_gap(lo, hi, restart_ranges, restart_skips, missing)
            if prev_t is not None and t_val < prev_t:
                t_backwards += 1
            if first_seq is None:
                first_seq, first_t = seq_val, t_val
            prev_seq = max(seq_val, prev_seq if prev_seq is not None else seq_val)
            prev_t = max(t_val, prev_t if prev_t is not None else t_val)
            last_seq, last_t = prev_seq, prev_t

    # One line per file: a bad clock can put thousands of events outside the day.
    for fid, (count, first_outside, last_outside) in outside_day.items():
        problems.append(
            f"{fid.rel_sealed()}: {count} event(s) have t outside {day} "
            f"(seq {first_outside} to {last_outside})"
        )

    entries: list[dict[str, Any]] = []
    per_stream: dict[str, dict[str, Any]] = {}
    for fid in usable:
        meta = meta_of[fid]
        actual = scanned_of[fid]
        line_count = actual.lines
        if line_count != meta.get("lines"):
            problems.append(
                f"{fid.rel_sealed()}: {line_count} lines, seal.json says {meta.get('lines')}"
            )
        for field_name, actual_val in (
            ("content_bytes", actual.content_bytes),
            ("content_sha256", actual.content_sha256),
            ("first_seq", actual.first_seq),
            ("last_seq", actual.last_seq),
            ("first_t", actual.first_t),
            ("last_t", actual.last_t),
        ):
            if meta.get(field_name) != actual_val:
                problems.append(
                    f"{fid.rel_sealed()}: {field_name} mismatch "
                    f"(actual={actual_val!r}, seal.json={meta.get(field_name)!r})"
                )
        st = per_stream.setdefault(
            fid.stream,
            {
                "lines": 0,
                "content_bytes": 0,
                "zst_bytes": 0,
                "hour_lines": [0] * 24,
                "keys": {},
                "seal_cpu_s": 0.0,
            },
        )
        st["lines"] += line_count
        st["content_bytes"] += actual.content_bytes
        st["zst_bytes"] += file_hash[fid][1]
        st["hour_lines"][int(fid.hour)] += line_count
        st["keys"][fid.key] = st["keys"].get(fid.key, 0) + line_count
        cpu_val = meta.get("cpu_s")
        st["seal_cpu_s"] += float(cpu_val) if isinstance(cpu_val, (int, float)) else 0.0
        entries.append(
            {
                "path": fid.rel_sealed(),
                "stream": fid.stream,
                "key": fid.key,
                "hour": fid.hour,
                "lines": line_count,
                "first_seq": actual.first_seq,
                "last_seq": actual.last_seq,
                "first_t": actual.first_t,
                "last_t": actual.last_t,
                "bytes": file_hash[fid][1],
                "sha256": file_hash[fid][0],
                "content_bytes": actual.content_bytes,
                "content_sha256": actual.content_sha256,
                "level": meta.get("level"),
                "window_log": meta.get("window_log"),
                "seal_meta": fid.rel_seal_meta(),
                "seal_meta_sha256": sha256_file(metas[fid])[0],
            }
        )

    hours_any = {fid.hour for fid in usable}
    missing_required_hours: dict[str, list[str]] = {}
    if not usable and req_streams:
        for req in req_streams:
            problems.append(f"{day}: no sealed files found for required stream {req}")
    else:
        for req in req_streams:
            present = {fid.hour for fid in usable if fid.stream == req}
            absent = sorted(hours_any - present)
            if absent:
                missing_required_hours[req] = absent

    complete = not (
        duplicates
        or out_of_order
        or missing
        or t_backwards
        or missing_required_hours
        or problems
    )

    stats: dict[str, dict[str, Any]] = {}
    for stream_name, st in sorted(per_stream.items()):
        secs = sorted(per_stream_sec.get(stream_name, []))
        stats[stream_name] = {
            "lines": st["lines"],
            "content_bytes": st["content_bytes"],
            "zst_bytes": st["zst_bytes"],
            "ratio": round(st["content_bytes"] / st["zst_bytes"], 3) if st["zst_bytes"] else None,
            "events_per_s_avg": round(st["lines"] / 86400.0, 4),
            "events_per_s_peak_hour": round(max(st["hour_lines"]) / 3600.0, 4),
            "events_per_s_p99": round(_percentile(secs, 99.0), 3),
            "events_per_s_max": max(secs) if secs else 0,
            "lines_by_key": st["keys"],
            "seal_cpu_s": round(st["seal_cpu_s"], 3),
        }

    manifest: dict[str, Any] = {
        "version": MANIFEST_VERSION,
        "day": day,
        "created_at": clock.now_ms(),
        "provisional": provisional,
        "files": entries,
        "totals": {
            "files": len(entries),
            "lines": sum(e["lines"] for e in entries),
            "bytes": sum(e["bytes"] for e in entries),
            "content_bytes": sum(int(e["content_bytes"] or 0) for e in entries),
            "first_seq": first_seq,
            "last_seq": last_seq,
            "first_t": first_t,
            "last_t": last_t,
        },
        "completeness": {
            "complete": complete,
            "duplicates": duplicates,
            "out_of_order": out_of_order,
            "missing_seq": missing,
            "restart_skips": restart_skips,
            "crash_skips": crash_skips,
            "restarts": restarts,
            "downtime": downtime,
            "downtime_ms": sum(item["ms"] for item in downtime),
            "t_backwards": t_backwards,
            "missing_required_hours": missing_required_hours,
            "problems": problems,
        },
        "stats": stats,
        "prev": prev_info,
    }

    if write and not provisional and unmanifested and prev is not None:
        raise NotReady(
            f"cannot publish {day}: earlier day {unmanifested[0]} has archive files but no manifest; "
            "build the earlier days first"
        )
    if strict and not complete:
        raise NotReady(f"manifest for {day} is incomplete; use dry-run without strict to inspect")
    if write:
        return _publish_manifest(raw_dir, manifest_dir, target, day, manifest, provisional)
    return manifest


def _digest_path(path: Path) -> Path:
    return path.with_name(path.name + ".sha256")


def _reject_later_manifest(manifest_dir: Path, day: str) -> None:
    later = [existing for existing in manifest_days(manifest_dir) if existing > day]
    if later:
        raise ValueError(f"cannot write manifest for {day}: later manifest {later[0]} already exists")


def _publish_manifest(
    raw_dir: Path,
    manifest_dir: Path,
    path: Path,
    day: str,
    manifest: dict[str, Any],
    provisional: bool,
) -> dict[str, Any]:
    # Serialize the manifest chain and exclude new hour files for the day being published.
    with single_instance(manifest_dir / ".manifest.lock"):
        # Leftovers from a publish that crashed before its rename; the lock rules out a live writer.
        for stale in manifest_dir.glob("*.json*.tmp"):
            stale.unlink(missing_ok=True)
        if provisional:
            # A provisional manifest is a snapshot of a day that may still be growing, so a
            # new build replaces the previous snapshot and its digest.
            data = json.dumps(manifest, ensure_ascii=False, indent=1).encode("utf-8") + b"\n"
            atomic_write_bytes(path, data, mode=0o444)
            digest = hashlib.sha256(data).hexdigest()
            atomic_write_bytes(_digest_path(path), f"{digest}  {path.name}\n".encode("ascii"), mode=0o444)
            return manifest

        with single_instance(day_lock_path(raw_dir, day)):
            prev = latest_manifest_before(manifest_dir, day)
            expected = None if prev is None else {"day": prev[0], "sha256": sha256_file(prev[1])[0]}
            if expected != manifest["prev"]:
                raise NotReady(f"manifest chain changed while scanning {day}; rerun the build")
            inventory = inventory_problems(raw_dir, day, manifest)
            if inventory or verify_entries(raw_dir.parent, manifest["files"], raw_dir=raw_dir):
                raise NotReady(f"archive files changed or could not be verified for {day}; rerun the build")
            if path.exists():
                saved, data = _read_recoverable_manifest(path, day, manifest)
                later = [candidate for candidate in manifest_days(manifest_dir) if candidate > day]
                if later:
                    following = load_manifest(manifest_dir, later[0])
                    expected_link = {"day": day, "sha256": hashlib.sha256(data).hexdigest()}
                    if following is None or following.get("prev") != expected_link:
                        raise NotReady(f"cannot recover sidecar for {day}: next chain link differs")
                _fence_day(raw_dir, day)
                _write_digest(path, data)
                return saved
            _reject_later_manifest(manifest_dir, day)
            _fence_day(raw_dir, day)
            _write_manifest(path, manifest)
            return manifest


def _read_recoverable_manifest(
    path: Path, day: str, rebuilt: dict[str, Any],
) -> tuple[dict[str, Any], bytes]:
    if _digest_path(path).exists():
        raise FileExistsError(f"manifest for {day} already exists; manifests never change")
    data = path.read_bytes()
    saved = json.loads(data)
    if not isinstance(saved, dict):
        raise NotReady(f"cannot recover sidecar for invalid manifest {day}")
    snapshot = {"provisional": False, **saved}
    snapshot.pop("created_at", None)
    expected = {key: value for key, value in rebuilt.items() if key != "created_at"}
    saved_comp = saved.get("completeness")
    if isinstance(saved_comp, dict) and "downtime" not in saved_comp:
        # Written by a version that did not report downtime yet.
        expected["completeness"] = {
            k: v for k, v in expected["completeness"].items() if k not in ("downtime", "downtime_ms")
        }
    if snapshot != expected:
        raise NotReady(f"cannot recover sidecar for {day}: rebuilt manifest differs")
    return saved, data


def _fence_day(raw_dir: Path, day: str) -> None:
    fence = finalized_day_path(raw_dir, day)
    if not fence.exists():
        atomic_write_bytes(fence, b"", mode=0o444, exclusive=True)


def _write_manifest(path: Path, manifest: dict[str, Any]) -> None:
    if _digest_path(path).exists():
        raise FileExistsError(f"existing digest for {path.name}; inspect before publishing")
    data = json.dumps(manifest, ensure_ascii=False, indent=1).encode("utf-8") + b"\n"
    atomic_write_bytes(path, data, mode=0o444, exclusive=True)
    _write_digest(path, data)


def _write_digest(path: Path, data: bytes) -> None:
    digest = hashlib.sha256(data).hexdigest()
    atomic_write_bytes(
        _digest_path(path), f"{digest}  {path.name}\n".encode("ascii"), mode=0o444, exclusive=True,
    )


def manifest_sha256(manifest_dir: Path, day: str) -> str | None:
    """Return the hex SHA-256 digest of the manifest file for ``day``, or ``None`` if absent."""
    path = manifest_path(manifest_dir, day)
    if not path.exists():
        return None
    return sha256_file(path)[0]


def verify_chain(
    manifest_dir: Path,
    *,
    allow_truncated_head: bool = False,
) -> list[str]:
    """Verify every manifest sidecar hash and previous-day link under ``manifest_dir``.

    Returns a list of problem descriptions; an empty list means the chain is intact.
    Unless ``allow_truncated_head=True``, reports a problem if the earliest manifest in
    ``manifest_dir`` references a missing earlier manifest in its ``prev`` field.
    """
    return read_chain(manifest_dir, allow_truncated_head=allow_truncated_head)[0]


def read_chain(
    manifest_dir: Path, *, allow_truncated_head: bool = False
) -> tuple[list[str], dict[str, str | None]]:
    """Return the problems of ``verify_chain`` and the SHA-256 of each manifest it read.

    A manifest that cannot be read has ``None``. Later steps compare with these digests, so that
    a manifest that is replaced during a long check does not pass for the one that was checked.
    """
    problems: list[str] = []
    digests: dict[str, str | None] = {}
    prev_day_seen: str | None = None
    prev_sha: str | None = None
    for day in manifest_days(manifest_dir):
        path = manifest_path(manifest_dir, day)
        try:
            data = read_regular(path)
        except OSError as exc:
            problems.append(f"{day}: cannot read manifest: {exc}")
            digests[day] = None
            continue
        sha = digests[day] = hashlib.sha256(data).hexdigest()
        side = path.with_name(path.name + ".sha256")
        if not side.exists():
            problems.append(f"{day}: manifest hash file missing")
        elif side.is_symlink():
            problems.append(f"{day}: manifest hash file is a symlink, not a regular file")
        else:
            try:
                parts = side.read_text(encoding="utf-8").split()
            except (OSError, UnicodeDecodeError) as exc:
                problems.append(f"{day}: manifest hash file unreadable: {exc}")
            else:
                if not parts or parts[0] != sha:
                    problems.append(f"{day}: manifest hash file differs from manifest")
        try:
            man = json.loads(data)
        except ValueError as exc:
            problems.append(f"{day}: invalid manifest JSON: {exc}")
            prev_day_seen, prev_sha = day, sha
            continue
        if not isinstance(man, dict):
            problems.append(f"{day}: manifest JSON must be an object")
            prev_day_seen, prev_sha = day, sha
            continue
        prev = man.get("prev")
        if prev_day_seen is None:
            if prev is not None:
                if not allow_truncated_head:
                    ref = prev.get("day") if isinstance(prev, dict) else prev
                    problems.append(
                        f"{day}: earliest manifest references missing previous manifest {ref!r}"
                    )
                elif not (
                    isinstance(prev, dict)
                    and isinstance(prev.get("day"), str)
                    and isinstance(prev.get("sha256"), str)
                ):
                    problems.append(f"{day}: invalid prev link metadata")
        elif (
            not isinstance(prev, dict)
            or prev.get("day") != prev_day_seen
            or prev.get("sha256") != prev_sha
        ):
            problems.append(f"{day}: chain link to {prev_day_seen} broken")
        prev_day_seen, prev_sha = day, sha
    return problems, digests


def load_checked_manifest(manifest_dir: Path, day: str, digest: str | None) -> dict[str, Any] | None:
    """Load the manifest of ``day`` if it still has ``digest``, or return ``None``."""
    try:
        data = read_regular(manifest_path(manifest_dir, day))
        if digest is None or hashlib.sha256(data).hexdigest() != digest:
            return None
        manifest = json.loads(data)
    except (OSError, ValueError):
        return None
    return manifest if isinstance(manifest, dict) else None


_ANCHOR_LINE = re.compile(r"([0-9A-Fa-f]{64})[ \t]+\*?(?:.*/)?(\d{4}-\d{2}-\d{2})\.json", re.ASCII)


def parse_anchors(text: str) -> list[tuple[str, str]]:
    """Return ``(day, sha256)`` pairs from saved copies of ``manifests/{DAY}.json.sha256``.

    One line per manifest, in the format of ``sha256sum``. Blank lines and lines that start
    with ``#`` are left out. A day may occur more than once. Any other line, and a text
    without a single digest, raises ``ValueError``, so a damaged copy never counts as a check.
    """
    anchors: list[tuple[str, str]] = []
    for number, raw in enumerate(text.splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        match = _ANCHOR_LINE.fullmatch(line)
        if match is None or not is_valid_day(match[2]):
            raise ValueError(f"line {number}: expected '<sha256>  YYYY-MM-DD.json'")
        anchors.append((match[2], match[1].lower()))
    if not anchors:
        raise ValueError("no saved manifest digest found")
    return anchors


def verify_anchors(manifest_dir: Path, anchors: Iterable[tuple[str, str]]) -> list[str]:
    """Compare manifests with digests that were saved outside the store.

    ``verify_chain`` alone cannot notice a store that was rebuilt as a whole, because every
    digest it compares lies in the store. A manifest that still has its saved digest fixes
    itself and, when ``verify_chain`` reports nothing, every earlier manifest. Later ones are
    not covered. This compares manifests only: ``verify_files`` and ``verify_coverage`` compare
    the data files with them. Returns a list of problem descriptions; empty means that every
    digest matches.
    """
    return compare_anchors(read_chain(manifest_dir)[1], anchors)


def compare_anchors(digests: dict[str, str | None], anchors: Iterable[tuple[str, str]]) -> list[str]:
    """Compare saved digests with those that ``read_chain`` returned."""
    problems: list[str] = []
    for day, expected in anchors:
        actual = digests.get(day)
        if day not in digests:
            problems.append(f"{day}: manifest is missing, but a digest was saved for it")
        elif actual is None:
            problems.append(f"{day}: manifest cannot be compared with the saved digest")
        elif actual != expected.lower():
            problems.append(f"{day}: manifest differs from the saved digest")
    return problems


def _resolve_confined_entry(
    root_path: Path,
    raw_dir: Path | None,
    rel_path: Any,
) -> Path | None:
    if not isinstance(rel_path, str) or not rel_path or "\\" in rel_path:
        return None
    p = Path(rel_path)
    if p.is_absolute() or any(part in ("..", ".") for part in p.parts):
        return None
    if raw_dir is not None and len(p.parts) >= 2 and p.parts[0] == "raw":
        base = Path(raw_dir).resolve()
        sub = Path(*p.parts[1:])
    else:
        base = root_path.resolve()
        sub = p
    candidate = (base / sub).resolve()
    if not candidate.is_relative_to(base) or candidate == base:
        return None
    # Hand back the unresolved path: confinement is judged on the resolved
    # target above, but hashing must see the final component as it is, so
    # sha256_file() refuses a symlinked archive file instead of following it
    # to another file inside the store.
    return base / sub


def inventory_problems(raw_dir: Path, day: str, manifest: dict[str, Any]) -> list[str]:
    entries = manifest.get("files")
    if not isinstance(entries, list) or any(not isinstance(entry, dict) for entry in entries):
        return [f"{day}: manifest file list is invalid"]
    covered = {
        path for entry in entries for path in (entry.get("path"), entry.get("seal_meta"))
        if isinstance(path, str)
    }
    problems: list[str] = []
    found: set[str] = set()
    for fid, path, state in list_files(raw_dir, days=[day]):
        if state == SEALED:
            found.add(fid.rel_sealed())
            if fid.rel_sealed() not in covered:
                problems.append(f"{day}: unlisted sealed file {fid.rel_sealed()}")
        elif state == SEAL_META:
            found.add(fid.rel_seal_meta())
            if fid.rel_seal_meta() not in covered:
                problems.append(f"{day}: unlisted seal metadata {fid.rel_seal_meta()}")
        elif state in (PART, CLOSED, TMP):
            problems.append(f"{day}: unsealed file {path.relative_to(raw_dir)}")
    problems.extend(f"{day}: listed archive path missing {path}" for path in sorted(covered - found))
    return problems


def days_without_manifest(raw_dir: Path, manifest_days: Collection[str]) -> list[str]:
    """Return the days that hold archive files but are not in ``manifest_days``."""
    days = [day for day in days_present(raw_dir) if day not in manifest_days]
    return sorted({fid.day for fid, _path, _state in list_files(raw_dir, days=days)}) if days else []


def verify_coverage(raw_dir: Path, day: str, manifest: dict[str, Any]) -> list[str]:
    """Report completeness and archive inventory issues independently from checksum verification."""
    validate_day(day)
    return inventory_problems(Path(raw_dir), day, manifest) + record_problems(day, manifest)


def record_problems(day: str, manifest: dict[str, Any]) -> list[str]:
    """Report what the manifest itself says against the completeness of its day."""
    problems: list[str] = []
    completeness = manifest.get("completeness")
    if not isinstance(completeness, dict) or completeness.get("complete") is not True:
        problems.append(f"{day}: manifest records incomplete data")
    if manifest.get("provisional") is True:
        problems.append(f"{day}: manifest is provisional")
    if manifest.get("day") != day:
        problems.append(f"{day}: manifest day does not match its filename")
    return problems


def _stream_lines(manifest: dict[str, Any]) -> dict[str, int] | None:
    stats = manifest.get("stats")
    if not isinstance(stats, dict):
        return None
    out: dict[str, int] = {}
    for stream, st in stats.items():
        lines = st.get("lines") if isinstance(st, dict) else None
        if isinstance(lines, bool) or not isinstance(lines, int):
            return None
        out[str(stream)] = lines
    return out


def verify_volume(
    manifest_dir: Path,
    day: str,
    manifest: dict[str, Any],
    *,
    min_ratio: float,
    baseline_days: int = 7,
    days: list[str] | None = None,
    cache: dict[str, dict[str, int] | None] | None = None,
    expected_low_days: Collection[str] = (),
) -> list[str]:
    """Flag streams whose line count for ``day`` falls below ``min_ratio`` x their recent median.

    The baseline is up to ``baseline_days`` final manifests strictly before ``day``. A stream seen
    in the baseline but absent on ``day`` counts as 0 lines. Baseline days on which a stream had
    0 lines are left out of its median, so earlier outages do not hide a new one. A stream with no
    earlier lines (for example one first seen after the baseline window) is not compared, and with
    no earlier manifest nothing is compared. An unreadable baseline manifest is reported. This
    catches a day that is complete (no sequence gaps) but much thinner than usual, for example an
    upstream feed that silently returned less data.

    ``days`` may pass the sorted result of ``manifest_days(manifest_dir)`` and ``cache`` a dict
    shared across calls, so that checking many days does not re-read the same manifests.

    ``expected_low_days`` lists days known in advance to be quiet, such as a holiday or a short
    trading session. Such a day is not compared, and it is left out of every other day's
    baseline, which then reaches further back to find ``baseline_days`` ordinary days.
    """
    validate_day(day)
    if not 0 < min_ratio <= 1:
        raise ValueError("min_ratio must be greater than 0 and at most 1")
    if baseline_days < 1:
        raise ValueError("baseline_days must be at least 1")
    for expected in expected_low_days:
        validate_day(expected)
    if day in expected_low_days:
        return []
    today = _stream_lines(manifest)
    if today is None:
        return [f"{day}: manifest has no readable per-stream line counts"]
    all_days = manifest_days(manifest_dir) if days is None else days
    earlier = [
        d for d in all_days[: bisect.bisect_left(all_days, day)] if d not in expected_low_days
    ][-baseline_days:]
    problems: list[str] = []
    history: dict[str, list[int]] = {}
    for earlier_day in earlier:
        if cache is not None and earlier_day in cache:
            prev_lines = cache[earlier_day]
        else:
            try:
                prev = load_manifest(manifest_dir, earlier_day)
            except OSError:
                prev = None
            prev_lines = _stream_lines(prev) if prev is not None else None
            if cache is not None:
                cache[earlier_day] = prev_lines
        if prev_lines is None:
            problems.append(
                f"{day}: baseline manifest {earlier_day} is unreadable and was left out of the "
                "volume baseline"
            )
            continue
        for stream, lines in prev_lines.items():
            history.setdefault(stream, [])
            if lines > 0:
                history[stream].append(lines)
    for stream in sorted(history):
        if not history[stream]:
            continue
        median = statistics.median(history[stream])
        lines = today.get(stream, 0)
        if lines < min_ratio * median:
            problems.append(
                f"{day}: stream {stream} has {lines} lines, below {min_ratio:g} x the median "
                f"{median:g} of the {len(history[stream])} earlier day(s)"
            )
    return problems


def verify_files(
    root: Path,
    manifest: dict[str, Any],
    *,
    raw_dir: Path | None = None,
) -> list[str]:
    """Re-hash every sealed file and ``seal.json`` listed in ``manifest`` under ``root``."""
    files = manifest.get("files", [])
    if not isinstance(files, list):
        return ["manifest 'files' field must be a list"]
    return verify_entries(root, files, raw_dir=raw_dir)


def verify_entries(
    root: Path,
    entries: list[dict[str, Any]],
    *,
    raw_dir: Path | None = None,
) -> list[str]:
    """Re-hash the given manifest file ``entries`` confined to ``root`` (or ``raw_dir``)."""
    problems: list[str] = []
    root_path = Path(root)
    for entry in entries:
        if not isinstance(entry, dict) or "path" not in entry:
            problems.append("invalid manifest entry")
            continue
        rel_path = entry["path"]
        target = _resolve_confined_entry(root_path, raw_dir, rel_path)
        if target is None:
            problems.append(f"unsafe path {rel_path!r}")
            continue
        if not target.exists():
            problems.append(f"missing {rel_path}")
            continue
        try:
            sha, size = sha256_file(target)
        except OSError as exc:
            problems.append(f"unreadable {rel_path}: {exc}")
            continue
        if sha != entry.get("sha256") or size != entry.get("bytes"):
            problems.append(f"hash mismatch {rel_path}")
        if entry.get("seal_meta") and entry.get("seal_meta_sha256"):
            rel_meta = entry["seal_meta"]
            meta_file = _resolve_confined_entry(root_path, raw_dir, rel_meta)
            if meta_file is None:
                problems.append(f"unsafe path {rel_meta!r}")
            elif not meta_file.exists():
                problems.append(f"missing {rel_meta}")
            else:
                try:
                    meta_sha = sha256_file(meta_file)[0]
                except OSError as exc:
                    problems.append(f"unreadable {rel_meta}: {exc}")
                else:
                    if meta_sha != entry["seal_meta_sha256"]:
                        problems.append(f"hash mismatch {rel_meta}")
    return problems
