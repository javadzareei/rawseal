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
import json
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
    atomic_write_bytes,
    atomic_write_json,
    fire,
    fsync_dir,
    full_fsync,
    open_regular,
    read_json,
    sha256_file,
    single_instance,
)
from .paths import CLOSED, SEAL_META, SEALED, TMP, RawFileId, list_files, unfinished_files
from .record import DEFAULT_MAX_RECORD_BYTES, parse_record_line, split_record_chunk, validate_record_limit
from .timeutil import Clock, day_start_ms
from .zst import (
    DEFAULT_LEVEL,
    DEFAULT_WINDOW_LOG,
    SealedReader,
    check_level,
    check_window_log,
    seal_compressor,
)

log = logging.getLogger("rawseal.sealer")

SEALER_LOCK_NAME = ".sealer.lock"
_CHUNK = 1 << 20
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
        src_fd, _src_st = open_regular(closed, os.O_RDONLY)
        with os.fdopen(src_fd, "rb") as src, os.fdopen(tmp_fd, "w+b") as dst:
            size = os.fstat(src.fileno()).st_size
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
            full_fsync(dst.fileno())
            fire("seal.after_compress", tmp=tmp, closed=closed)
            if size and (last_byte != b"\n" or rest):
                raise SealError(f"{closed} does not end with a newline")
            content_sha = digest.hexdigest()

            # Verify through the same open handle that wrote the archive: decompress it and
            # compare hash and size, and hash the compressed bytes that are about to be
            # published. The path is only used again to rename this exact file into place.
            dst.seek(0)
            zst_hasher = _HashingReader(dst)
            verify_digest = hashlib.sha256()
            verify_size = 0
            reader = SealedReader(zst_hasher, tmp)
            while True:
                chunk = reader.read(_CHUNK)
                if not chunk:
                    break
                verify_digest.update(chunk)
                verify_size += len(chunk)
            zst_hasher.drain()
            if verify_digest.hexdigest() != content_sha or verify_size != size:
                raise SealError(f"verification failed for {closed}")
            zst_sha, zst_bytes = zst_hasher.hexdigest(), zst_hasher.size
            # Sealed archives are meant to be readable by every local user (README: 0444).
            os.fchmod(dst.fileno(), READONLY)  # NOSONAR
            sealed_st = os.fstat(dst.fileno())
            if sealed_st.st_size != zst_bytes:
                raise SealError(f"verification failed for {closed}: archive size changed")
            _require_same_file(tmp, sealed_st, f"temporary archive for {closed} changed before rename")
            fire("seal.before_rename", tmp=tmp, sealed=sealed)
            os.replace(tmp, sealed)
            moved_tmp = True
        fsync_dir(sealed.parent)
        _require_same_file(sealed, sealed_st, f"sealed file changed while it was renamed: {sealed}")
    except BaseException:
        if not moved_tmp:
            with contextlib.suppress(OSError):
                tmp.unlink(missing_ok=True)
        raise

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
    _require_same_file(sealed, sealed_st, f"sealed file missing or changed before unlinking {closed}")
    closed.unlink()
    fsync_dir(closed.parent)
    return meta


class _HashingReader:
    """Read-through wrapper that hashes every byte read from a binary file object."""

    def __init__(self, fh: Any) -> None:
        self._fh = fh
        self._digest = hashlib.sha256()
        self.size = 0

    def read(self, n: int = -1) -> bytes:
        data = self._fh.read(n)
        self._digest.update(data)
        self.size += len(data)
        return data

    def readinto(self, buf: Any) -> int:
        data = self.read(len(buf))
        buf[: len(data)] = data
        return len(data)

    def drain(self) -> None:
        """Hash any bytes the decompressor did not need to read."""
        while self.read(_CHUNK):
            pass

    def hexdigest(self) -> str:
        return self._digest.hexdigest()


def _require_same_file(path: Path, expected: os.stat_result, message: str) -> None:
    """Raise ``SealError`` unless ``path`` is still the regular file described by ``expected``."""
    try:
        cur = os.lstat(path)
    except OSError as exc:
        raise SealError(f"{message}: file missing: {exc}") from exc
    if (
        not stat.S_ISREG(cur.st_mode)
        or cur.st_ino != expected.st_ino
        or cur.st_dev != expected.st_dev
        or cur.st_size != expected.st_size
    ):
        raise SealError(message)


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


_META_INT_FIELDS = ("content_bytes", "zst_bytes")
_META_SHA_FIELDS = ("content_sha256", "zst_sha256")


def _meta_problem(meta: Any) -> str | None:
    """Return why a parsed ``seal.json`` cannot be used for verification, or ``None``."""
    if not isinstance(meta, dict):
        return "not a JSON object"
    for name in _META_INT_FIELDS:
        val = meta.get(name)
        if isinstance(val, bool) or not isinstance(val, int) or val < 0:
            return f"{name!r} missing or not a size"
    for name in _META_SHA_FIELDS:
        val = meta.get(name)
        if not isinstance(val, str) or len(val) != 64:
            return f"{name!r} missing or not a SHA-256"
    return None


def _verify_existing(raw_dir: Path, fid: RawFileId) -> str:
    """Compare an existing sealed copy and meta with the still-present closed file.

    Returns ``"ok"`` when all three agree, ``"sealed_damaged"`` when the closed
    file matches the content hash in ``seal.json`` but the ``.zst`` does not match
    its recorded hash (so the closed file can be sealed again), ``"meta_unreadable"``
    when ``seal.json`` cannot be parsed or lacks its hashes (the closed file is the
    only trustworthy copy left), and ``"mismatch"`` when the closed file itself
    differs from ``seal.json``.
    """
    meta = read_json(fid.seal_meta_path(raw_dir), None)
    if _meta_problem(meta) is not None:
        return "meta_unreadable"
    closed_sha, closed_size = sha256_file(fid.closed_path(raw_dir))
    if meta.get("content_sha256") != closed_sha or meta.get("content_bytes") != closed_size:
        return "mismatch"
    zst_sha, zst_size = sha256_file(fid.sealed_path(raw_dir))
    if meta.get("zst_sha256") == zst_sha and meta.get("zst_bytes") == zst_size:
        return "ok"
    return "sealed_damaged"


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
    adopt_orphans: bool = False,
) -> SealPassReport:
    """Repair interrupted seals and seal all pending closed ``.jsonl`` hour files.

    With ``adopt_orphans=True``, a sealed file whose ``seal.json`` is gone gets a new
    ``seal.json`` computed from the sealed file (marked ``"adopted": true``), and a
    ``seal.json`` whose sealed file and closed copy are both gone is renamed to
    ``HH.seal.json.lost``. Without it, both cases are reported as errors with that advice.

    Acquires an exclusive non-blocking ``flock`` on ``raw_dir/.sealer.lock`` so
    concurrent sealer runs against the same store fail fast with ``InstanceLocked``.
    """
    validate_record_limit(max_record_bytes)
    check_level(level)
    check_window_log(window_log)
    if max_files is not None and max_files < 0:
        raise ValueError("max_files must be non-negative")
    raw_dir = Path(raw_dir)
    report = SealPassReport()
    if not raw_dir.is_dir():
        return report
    lock_fh = single_instance(raw_dir / SEALER_LOCK_NAME)
    try:
        by_fid: dict[RawFileId, set[str]] = {}
        for fid, path, state in unfinished_files(raw_dir, streams=streams):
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
                    if adopt_orphans:
                        try:
                            adopt_sealed(raw_dir, fid, owner, clock, max_record_bytes=max_record_bytes)
                        except Exception as exc:
                            report.errors.append(f"{fid.rel_sealed()}: {type(exc).__name__}: {exc}")
                        else:
                            report.repaired.append(
                                f"{fid.rel_sealed()}: seal.json rebuilt from the sealed file "
                                "(no closed copy was left to compare it with)"
                            )
                    else:
                        report.errors.append(
                            f"{fid.rel_sealed()}: sealed file has no seal.json and no closed copy to "
                            "verify it; run `rawseal seal --adopt-orphans` to rebuild seal.json "
                            "from the sealed file"
                        )
                elif SEAL_META in states and SEALED not in states:
                    if adopt_orphans:
                        lost = _set_aside_meta(raw_dir, fid)
                        if lost is None:
                            report.errors.append(
                                f"{fid.rel_seal_meta()}: cannot set aside seal.json of a lost file"
                            )
                        else:
                            report.repaired.append(
                                f"{fid.rel_sealed()}: sealed file is lost; its seal.json was kept as "
                                f"{lost.name} so the day can be published"
                            )
                    else:
                        report.errors.append(
                            f"{fid.rel_sealed()}: seal.json present but the sealed file and its closed "
                            "copy are gone; restore the file from a backup, or run "
                            "`rawseal seal --adopt-orphans` to keep seal.json aside as .seal.json.lost"
                        )
                continue
            try:
                if SEALED in states and SEAL_META in states:
                    verdict = _verify_existing(raw_dir, fid)
                    if verdict == "ok":
                        lock_files(fid, raw_dir, owner)
                        fid.closed_path(raw_dir).unlink()
                        fsync_dir(fid.dir(raw_dir))
                        report.repaired.append(f"{fid.rel_sealed()}: removed verified closed copy")
                        continue
                    if verdict == "mismatch":
                        report.errors.append(
                            f"{fid.rel_sealed()}: sealed content differs from closed file; both kept "
                            "(compare them and remove the wrong copy by hand)"
                        )
                        continue
                    # Either the closed file matches seal.json and only the sealed copy is
                    # damaged, or seal.json itself is unreadable. The closed file is still
                    # here and is the original data, so seal it again.
                    fid.sealed_path(raw_dir).unlink()
                    fid.seal_meta_path(raw_dir).unlink()
                    fsync_dir(fid.dir(raw_dir))
                    if verdict == "meta_unreadable":
                        report.repaired.append(
                            f"{fid.rel_sealed()}: unreadable seal.json; sealed again from the closed file"
                        )
                    else:
                        report.repaired.append(
                            f"{fid.rel_sealed()}: damaged sealed copy redone from the closed file"
                        )
                elif SEALED in states:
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


def adopt_sealed(
    raw_dir: Path,
    fid: RawFileId,
    owner: Ownership | None = None,
    clock: Clock | None = None,
    *,
    max_record_bytes: int = DEFAULT_MAX_RECORD_BYTES,
) -> dict[str, Any]:
    """Write ``seal.json`` for a sealed file whose metadata and closed copy are gone.

    The content hash, line count and first/last ``seq``/``t`` are read from the sealed file
    itself, so the result describes what is on disk now and was not compared with the
    original data. The metadata says so with ``"adopted": true``.
    """
    validate_record_limit(max_record_bytes)
    clock = clock or Clock()
    raw_dir = Path(raw_dir)
    sealed = fid.sealed_path(raw_dir)
    meta_path = fid.seal_meta_path(raw_dir)
    if os.path.lexists(meta_path):
        raise SealError(f"{fid.rel_seal_meta()} already exists")
    fd, st = open_regular(sealed, os.O_RDONLY)
    digest = hashlib.sha256()
    lines = 0
    rest = b""
    last_byte = b""
    size = 0
    first_seq = first_t = last_seq = last_t = None
    with os.fdopen(fd, "rb") as fh:
        hasher = _HashingReader(fh)
        reader = SealedReader(hasher, sealed)
        while True:
            chunk = reader.read(_CHUNK)
            if not chunk:
                break
            digest.update(chunk)
            size += len(chunk)
            last_byte = chunk[-1:]
            split_lines, rest = split_record_chunk(rest, chunk, max_record_bytes, sealed)
            for raw_line in split_lines:
                if not raw_line:
                    continue
                try:
                    seq_val, t_val, _obj = parse_record_line(raw_line)
                except (ValueError, UnicodeDecodeError) as exc:
                    raise SealError(f"{sealed}: invalid JSON record at line {lines + 1}: {exc}") from exc
                if first_seq is None:
                    first_seq, first_t = seq_val, t_val
                last_seq, last_t = seq_val, t_val
                lines += 1
        hasher.drain()
    if size and (last_byte != b"\n" or rest):
        raise SealError(f"{sealed} does not end with a newline")
    _require_same_file(sealed, st, f"sealed file changed while it was read: {sealed}")
    meta: dict[str, Any] = {
        "file": sealed.name,
        "stream": fid.stream,
        "key": fid.key,
        "day": fid.day,
        "hour": fid.hour,
        "lines": lines,
        "content_bytes": size,
        "content_sha256": digest.hexdigest(),
        "zst_bytes": hasher.size,
        "zst_sha256": hasher.hexdigest(),
        "first_seq": first_seq,
        "last_seq": last_seq,
        "first_t": first_t,
        "last_t": last_t,
        "level": None,
        "window_log": None,
        "cpu_s": 0.0,
        "wall_s": 0.0,
        "sealed_at": clock.now_ms(),
        "sealer": _sealer_version(),
        "adopted": True,
    }
    atomic_write_bytes(
        meta_path,
        (json.dumps(meta, ensure_ascii=False, indent=1) + "\n").encode("utf-8"),
        mode=READONLY,
        exclusive=True,
    )
    lock_files(fid, raw_dir, owner)
    return meta


def _set_aside_meta(raw_dir: Path, fid: RawFileId) -> Path | None:
    """Rename the ``seal.json`` of a lost hour file to ``HH.seal.json.lost``."""
    meta_path = fid.seal_meta_path(raw_dir)
    lost = meta_path.with_name(meta_path.name + ".lost")
    try:
        if os.path.lexists(lost):
            return None
        os.rename(meta_path, lost)
        fsync_dir(meta_path.parent)
    except OSError:
        log.exception("cannot set aside %s", meta_path)
        return None
    return lost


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
    return _oldest_age_ms(pending_hours(raw_dir, streams=streams), now_ms)


def _oldest_age_ms(pending: list[RawFileId], now_ms: int) -> int | None:
    if not pending:
        return None
    fid = min(pending, key=lambda item: (item.day, item.hour))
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
    pending = pending_hours(raw_dir, streams=streams)
    return {
        "t": now_ms,
        "sealed": len(report.sealed),
        "repaired": report.repaired,
        "errors": report.errors,
        "cpu_s": round(report.cpu_s, 3),
        "pending": len(pending),
        "oldest_pending_age_ms": _oldest_age_ms(pending, now_ms),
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
            prev = read_json(status_path, {})
            st = status_dict(report, raw_dir, clock.now_ms(), prev, streams=streams)
            st["pid"] = os.getpid()
            atomic_write_json(status_path, st)
        except OSError as exc:
            log.warning("cannot write sealer status: %s", exc)
        if report.sealed or report.errors:
            log.info("sealed %d file(s), %d error(s)", len(report.sealed), len(report.errors))
        stop.wait(every_s)
