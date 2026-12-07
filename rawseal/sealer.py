"""Sealer: compresses each closed hour file once, verifies it, and locks it.

For every closed ``HH.jsonl`` file:

1. Compress to ``HH.jsonl.zst.tmp`` while hashing the original (SHA-256, lines, bytes).
2. Decompress the temporary file and verify identical SHA-256 and uncompressed byte size.
3. Set read-only permissions, rename to ``HH.jsonl.zst``, and fsync the parent directory.
4. Write ``HH.seal.json`` with both content and compressed hashes plus first/last ``seq``/``t``.
5. Optionally hand ownership of files and parent directories (with sticky bit) to a dedicated
   archive user so the writer user can no longer delete or rename sealed data.
6. Delete the uncompressed ``HH.jsonl`` only after verification and metadata persistence.

A crash at any step is repaired on the next ``seal_pending()`` pass.
"""

from __future__ import annotations

import contextlib
import errno
import grp
import hashlib
import logging
import os
import pwd
import stat
import tempfile
import threading
import time
from collections.abc import Iterable
from dataclasses import dataclass, field
from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as _pkg_version
from pathlib import Path
from typing import Any

from .fsutil import (
    InstanceLocked,
    atomic_write_json,
    fsync_dir,
    read_json_dict,
    sha256_file,
    single_instance,
)
from .paths import CLOSED, SEAL_META, SEALED, TMP, RawFileId, list_files
from .record import DEFAULT_MAX_RECORD_BYTES, parse_record_line, split_record_chunk, validate_record_limit
from .timeutil import Clock, day_start_ms
from .zst import DEFAULT_LEVEL, DEFAULT_WINDOW_LOG, decompressor, seal_compressor

log = logging.getLogger("rawseal.sealer")

SEALER_LOCK_NAME = ".sealer.lock"
_CHUNK = 1 << 20
_LINE_SCAN_CHUNK = 1 << 16
READONLY = 0o444
DIR_MODE = 0o1775  # rwx for owner and group, sticky bit prevents deletion by non-owners


class SealError(RuntimeError):
    """Raised when sealing or decompression verification fails."""


def _sealer_version() -> str:
    """Return the installed ``rawseal`` package version, falling back to ``__version__``."""
    try:
        return _pkg_version("rawseal")
    except PackageNotFoundError:
        from . import __version__

        return __version__


@dataclass
class Ownership:
    """Optional POSIX user/group ownership target for sealed files and parent directories."""

    uid: int | None = None
    gid: int | None = None

    @classmethod
    def from_names(cls, user: str, group: str = "") -> Ownership:
        """Resolve POSIX user and optional group names into numeric IDs."""
        if not user:
            return cls()
        uid = pwd.getpwnam(user).pw_uid
        gid = grp.getgrnam(group).gr_gid if group else os.getgid()
        return cls(uid, gid)

    @property
    def enabled(self) -> bool:
        """Return ``True`` when ownership handoff is configured."""
        return self.uid is not None


@dataclass
class SealPassReport:
    """Summary of one ``seal_pending()`` pass."""

    sealed: list[str] = field(default_factory=list)
    repaired: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    cpu_s: float = 0.0
    last_ts: list[int] = field(default_factory=list)


def _first_last(path: Path, chunk_size: int = _LINE_SCAN_CHUNK) -> tuple[bytes, bytes]:
    """Return ``(first_line, last_line)`` without newlines, skipping leading/trailing blank lines."""
    with open(path, "rb") as fh:
        size = os.fstat(fh.fileno()).st_size
        if size == 0:
            return b"", b""

        # Scan forward from byte 0, skipping any leading empty lines, until the first newline.
        first_parts: list[bytes] = []
        started = False
        while True:
            chunk = fh.read(chunk_size)
            if not chunk:
                break
            if not started:
                chunk = chunk.lstrip(b"\n")
                if not chunk:
                    continue
                started = True
            nl = chunk.find(b"\n")
            if nl >= 0:
                first_parts.append(chunk[:nl])
                break
            first_parts.append(chunk)
        first = b"".join(first_parts)
        if not first:
            return b"", b""

        # Skip trailing newline byte(s) at EOF.
        end = size
        while end > 0:
            read_start = max(0, end - chunk_size)
            fh.seek(read_start)
            chunk = fh.read(end - read_start)
            stripped = chunk.rstrip(b"\n")
            if stripped:
                end = read_start + len(stripped)
                break
            end = read_start
        if end == 0:
            return first, b""

        # Scan backwards from `end` until the preceding newline (or start of file).
        last_parts: list[bytes] = []
        pos = end
        while pos > 0:
            read_start = max(0, pos - chunk_size)
            fh.seek(read_start)
            chunk = fh.read(pos - read_start)
            nl = chunk.rfind(b"\n")
            if nl >= 0:
                last_parts.append(chunk[nl + 1 :])
                break
            last_parts.append(chunk)
            pos = read_start
        last_parts.reverse()
        last = b"".join(last_parts)
    return first, last


def seal_file(
    raw_dir: Path,
    fid: RawFileId,
    level: int = DEFAULT_LEVEL,
    window_log: int = DEFAULT_WINDOW_LOG,
    owner: Ownership | None = None,
    clock: Clock | None = None,
    *,
    max_record_bytes: int = DEFAULT_MAX_RECORD_BYTES,
) -> dict[str, Any]:
    """Compress, verify, lock, and record metadata for one closed hour file."""
    validate_record_limit(max_record_bytes)
    clock = clock or Clock()
    raw_dir = Path(raw_dir)
    closed = fid.closed_path(raw_dir)
    sealed = fid.sealed_path(raw_dir)
    meta_path = fid.seal_meta_path(raw_dir)
    cpu0 = time.process_time()
    wall0 = time.perf_counter()
    size = os.path.getsize(closed)
    tmp_fd, tmp_name = tempfile.mkstemp(prefix=f"{sealed.name}.", suffix=".tmp", dir=sealed.parent)
    tmp = Path(tmp_name)
    moved_tmp = False
    try:
        digest = hashlib.sha256()
        lines = 0
        last_byte = b""
        rest = b""
        first_seq: int | None = None
        first_t: int | None = None
        last_seq: int | None = None
        last_t: int | None = None
        with open(closed, "rb") as src, os.fdopen(tmp_fd, "wb") as dst:
            with seal_compressor(level, window_log).stream_writer(
                dst, size=size, closefd=False
            ) as writer:
                while True:
                    chunk = src.read(_CHUNK)
                    if not chunk:
                        break
                    digest.update(chunk)
                    last_byte = chunk[-1:]
                    writer.write(chunk)
                    split_lines, rest = split_record_chunk(rest, chunk, max_record_bytes, closed)
                    for raw_line in split_lines:
                        if not raw_line:
                            continue
                        try:
                            seq_val, t_val, _obj = parse_record_line(raw_line)
                        except (ValueError, UnicodeDecodeError) as exc:
                            raise SealError(
                                f"{closed}: invalid JSON record at line {lines + 1}: {exc}"
                            ) from exc
                        if first_seq is None:
                            first_seq, first_t = seq_val, t_val
                        last_seq, last_t = seq_val, t_val
                        lines += 1
            dst.flush()
            os.fsync(dst.fileno())
        if size and (last_byte != b"\n" or rest):
            raise SealError(f"{closed} does not end with a newline")
        content_sha = digest.hexdigest()

        # Verify by decompressing the temporary archive and comparing hash and size.
        verify_digest = hashlib.sha256()
        verify_size = 0
        with open(tmp, "rb") as fh:
            reader = decompressor().stream_reader(fh, read_across_frames=True)
            while True:
                chunk = reader.read(_CHUNK)
                if not chunk:
                    break
                verify_digest.update(chunk)
                verify_size += len(chunk)
        if verify_digest.hexdigest() != content_sha or verify_size != size:
            raise SealError(f"verification failed for {closed}")

        os.chmod(tmp, READONLY)
        os.replace(tmp, sealed)
        moved_tmp = True
        fsync_dir(sealed.parent)
    except BaseException:
        if not moved_tmp:
            with contextlib.suppress(OSError):
                tmp.unlink(missing_ok=True)
        raise

    sealed_st = os.lstat(sealed)
    zst_sha, zst_bytes = sha256_file(sealed)
    meta: dict[str, Any] = {
        "file": sealed.name,
        "stream": fid.stream,
        "key": fid.key,
        "day": fid.day,
        "hour": fid.hour,
        "lines": lines,
        "content_bytes": size,
        "content_sha256": content_sha,
        "zst_bytes": zst_bytes,
        "zst_sha256": zst_sha,
        "first_seq": first_seq,
        "last_seq": last_seq,
        "first_t": first_t,
        "last_t": last_t,
        "level": level,
        "window_log": window_log,
        "cpu_s": round(time.process_time() - cpu0, 3),
        "wall_s": round(time.perf_counter() - wall0, 3),
        "sealed_at": clock.now_ms(),
        "sealer": _sealer_version(),
    }
    atomic_write_json(meta_path, meta, mode=READONLY)
    lock_files(fid, raw_dir, owner)
    # Confirm the sealed file is still the exact inode and size we verified before unlinking closed.
    try:
        cur_st = os.lstat(sealed)
    except OSError as exc:
        raise SealError(f"sealed file missing before unlinking {closed}: {exc}") from exc
    if (
        stat.S_ISLNK(cur_st.st_mode)
        or cur_st.st_ino != sealed_st.st_ino
        or cur_st.st_dev != sealed_st.st_dev
        or cur_st.st_size != zst_bytes
    ):
        raise SealError(f"sealed file changed before unlinking {closed}")
    closed.unlink()
    fsync_dir(closed.parent)
    return meta


def _open_nofollow(path: Path, *, directory: bool = False) -> int:
    st = os.lstat(path)
    if stat.S_ISLNK(st.st_mode):
        raise SealError(f"refusing to lock symlink: {path}")
    if directory and not stat.S_ISDIR(st.st_mode):
        raise SealError(f"expected directory while locking: {path}")
    if not directory and not stat.S_ISREG(st.st_mode):
        raise SealError(f"expected regular file while locking: {path}")
    flags = os.O_RDONLY | os.O_NOFOLLOW
    if directory and hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    try:
        return os.open(path, flags)
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise SealError(f"refusing to lock symlink: {path}") from exc
        raise


def lock_files(fid: RawFileId, raw_dir: Path, owner: Ownership | None) -> None:
    """Set sealed files read-only and optionally transfer ownership with sticky parent dirs."""
    raw_dir = Path(raw_dir)
    sealed = fid.sealed_path(raw_dir)
    meta = fid.seal_meta_path(raw_dir)
    gid = owner.gid if (owner is not None and owner.gid is not None) else -1
    for path in (sealed, meta):
        fd = _open_nofollow(path, directory=False)
        try:
            os.fchmod(fd, READONLY)
            st = os.fstat(fd)
            if owner is not None and owner.uid is not None and (
                st.st_uid != owner.uid or (gid != -1 and st.st_gid != gid)
            ):
                os.fchown(fd, owner.uid, gid)
                _verify_owner(fd, owner.uid, gid, path)
        finally:
            os.close(fd)
    if owner is None or not owner.enabled or owner.uid is None:
        return
    # Apply sticky bit and ownership to day, key, and stream directories.
    cur_dir = sealed.parent
    for _ in range(3):
        dfd = _open_nofollow(cur_dir, directory=True)
        try:
            st = os.fstat(dfd)
            if (stat.S_IMODE(st.st_mode) != DIR_MODE or st.st_uid != owner.uid
                    or (gid != -1 and st.st_gid != gid)):
                if st.st_uid == os.geteuid():
                    os.fchmod(dfd, DIR_MODE)
                os.fchown(dfd, owner.uid, gid)
                if stat.S_IMODE(os.fstat(dfd).st_mode) != DIR_MODE:
                    os.fchmod(dfd, DIR_MODE)
                _verify_owner(dfd, owner.uid, gid, cur_dir)
        finally:
            os.close(dfd)
        cur_dir = cur_dir.parent


def _verify_owner(fd: int, uid: int, gid: int, path: Path) -> None:
    st = os.fstat(fd)
    if st.st_uid != uid or (gid != -1 and st.st_gid != gid):
        raise SealError(f"ownership handoff did not set the requested owner/group: {path}")


def _verify_existing(raw_dir: Path, fid: RawFileId) -> bool:
    """Return ``True`` if an existing sealed copy and meta match the still-present closed file."""
    meta = read_json_dict(fid.seal_meta_path(raw_dir))
    closed_sha, closed_size = sha256_file(fid.closed_path(raw_dir))
    if meta.get("content_sha256") != closed_sha or meta.get("content_bytes") != closed_size:
        return False
    zst_sha, zst_size = sha256_file(fid.sealed_path(raw_dir))
    return meta.get("zst_sha256") == zst_sha and meta.get("zst_bytes") == zst_size


def seal_pending(
    raw_dir: Path,
    level: int = DEFAULT_LEVEL,
    window_log: int = DEFAULT_WINDOW_LOG,
    owner: Ownership | None = None,
    clock: Clock | None = None,
    max_files: int | None = None,
    streams: Iterable[str] | None = None,
    *,
    max_record_bytes: int = DEFAULT_MAX_RECORD_BYTES,
) -> SealPassReport:
    """Repair interrupted seals and seal all pending closed ``.jsonl`` hour files.

    Acquires an exclusive non-blocking ``flock`` on ``raw_dir/.sealer.lock`` so
    concurrent sealer runs against the same store fail fast with ``InstanceLocked``.
    """
    validate_record_limit(max_record_bytes)
    if max_files is not None and max_files < 0:
        raise ValueError("max_files must be non-negative")
    raw_dir = Path(raw_dir)
    report = SealPassReport()
    if not raw_dir.is_dir():
        return report
    lock_fh = single_instance(raw_dir / SEALER_LOCK_NAME)
    try:
        files = list_files(raw_dir, streams=streams, states=(CLOSED, SEALED, SEAL_META, TMP))
        by_fid: dict[RawFileId, set[str]] = {}
        for fid, path, state in files:
            if state == TMP:
                try:
                    path.unlink()
                    fsync_dir(path.parent)
                    report.repaired.append(f"removed {path.name} in {fid.dir(raw_dir)}")
                except OSError as exc:
                    report.errors.append(f"{path}: {exc}")
                continue
            by_fid.setdefault(fid, set()).add(state)
        done = 0
        for fid in sorted(by_fid):
            if max_files is not None and done >= max_files:
                break
            states = by_fid[fid]
            if CLOSED not in states:
                if SEALED in states and SEAL_META not in states:
                    report.errors.append(
                        f"{fid.rel_sealed()}: sealed without seal.json and no closed copy to verify"
                    )
                elif SEAL_META in states and SEALED not in states:
                    report.errors.append(
                        f"{fid.rel_sealed()}: seal.json present but sealed file missing"
                    )
                continue
            try:
                if SEALED in states and SEAL_META in states:
                    if _verify_existing(raw_dir, fid):
                        lock_files(fid, raw_dir, owner)
                        fid.closed_path(raw_dir).unlink()
                        fsync_dir(fid.dir(raw_dir))
                        report.repaired.append(f"{fid.rel_sealed()}: removed verified closed copy")
                    else:
                        report.errors.append(
                            f"{fid.rel_sealed()}: sealed content differs from closed file; both kept"
                        )
                    continue
                if SEALED in states:
                    fid.sealed_path(raw_dir).unlink()
                    fsync_dir(fid.dir(raw_dir))
                    report.repaired.append(f"{fid.rel_sealed()}: unverified sealed copy redone")
                meta = seal_file(
                    raw_dir, fid, level, window_log, owner, clock, max_record_bytes=max_record_bytes,
                )
                report.sealed.append(fid.rel_sealed())
                report.cpu_s += meta["cpu_s"]
                if meta.get("last_t") is not None:
                    report.last_ts.append(int(meta["last_t"]))
                done += 1
            except Exception as exc:
                log.exception("sealing %s failed", fid)
                report.errors.append(f"{fid.rel_sealed()}: {type(exc).__name__}: {exc}")
    finally:
        lock_fh.close()
    return report


def pending_hours(
    raw_dir: Path,
    streams: Iterable[str] | None = None,
) -> list[RawFileId]:
    """Return ``RawFileId`` entries for closed hour files still waiting to be sealed."""
    return [fid for fid, _p, _s in list_files(raw_dir, streams=streams, states=(CLOSED,))]


def oldest_pending_age_ms(
    raw_dir: Path,
    now_ms: int,
    streams: Iterable[str] | None = None,
) -> int | None:
    """Return the age in milliseconds of the oldest unsealed closed hour, or ``None``."""
    pending = pending_hours(raw_dir, streams=streams)
    if not pending:
        return None
    fid = min(pending)
    hour_end = day_start_ms(fid.day) + (int(fid.hour) + 1) * 3_600_000
    return max(0, now_ms - hour_end)


def status_dict(
    report: SealPassReport,
    raw_dir: Path,
    now_ms: int,
    prev: dict[str, Any],
    streams: Iterable[str] | None = None,
) -> dict[str, Any]:
    """Build a JSON-serializable sealer status snapshot from ``report`` and ``prev``."""
    prev_latest = prev.get("latest_sealed_t") if isinstance(prev, dict) else None
    latest = max(
        [prev_latest if isinstance(prev_latest, int) and not isinstance(prev_latest, bool) else 0]
        + [t for t in report.last_ts if t]
    )
    return {
        "t": now_ms,
        "sealed": len(report.sealed),
        "repaired": report.repaired,
        "errors": report.errors,
        "cpu_s": round(report.cpu_s, 3),
        "pending": len(pending_hours(raw_dir, streams=streams)),
        "oldest_pending_age_ms": oldest_pending_age_ms(raw_dir, now_ms, streams=streams),
        "latest_sealed_t": latest or None,
    }


def run_forever(
    raw_dir: Path,
    state_dir: Path,
    every_s: int,
    level: int = DEFAULT_LEVEL,
    window_log: int = DEFAULT_WINDOW_LOG,
    owner: Ownership | None = None,
    stop: Any = None,
    streams: Iterable[str] | None = None,
    *,
    max_record_bytes: int = DEFAULT_MAX_RECORD_BYTES,
) -> None:
    """Run ``seal_pending()`` periodically until ``stop.is_set()`` becomes true."""
    if stop is None:
        stop = threading.Event()
    clock = Clock()
    status_path = Path(state_dir) / "sealer_status.json"
    while not stop.is_set():
        try:
            report = seal_pending(
                raw_dir, level, window_log, owner, clock, streams=streams, max_record_bytes=max_record_bytes,
            )
        except InstanceLocked as exc:
            log.warning("skipping seal pass: %s", exc)
            stop.wait(every_s)
            continue
        try:
            prev = read_json_dict(status_path)
            st = status_dict(report, raw_dir, clock.now_ms(), prev, streams=streams)
            st["pid"] = os.getpid()
            atomic_write_json(status_path, st)
        except OSError as exc:
            log.warning("cannot write sealer status: %s", exc)
        if report.sealed or report.errors:
            log.info("sealed %d file(s), %d error(s)", len(report.sealed), len(report.errors))
        stop.wait(every_s)
