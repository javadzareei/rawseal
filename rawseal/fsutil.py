"""Durable POSIX filesystem helpers used by rawseal."""

from __future__ import annotations

import contextlib
import errno
import fcntl
import hashlib
import json
import os
import stat
import tempfile
from pathlib import Path
from typing import IO, Any

from .testing import fire

_CHUNK = 1 << 20
_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)


class InstanceLocked(RuntimeError):
    """Raised when another process already holds an exclusive instance lock."""


class LockFileError(OSError):
    """Raised when a lock file cannot be opened, for example because its path is a symlink."""


def full_fsync(fd: int) -> None:
    """Flush ``fd`` to stable storage.

    On macOS plain ``fsync`` only hands data to the drive, which may keep it in its own
    cache, so ``F_FULLFSYNC`` is used there. If the file system refuses it, ``fsync`` is
    used instead.
    """
    full = getattr(fcntl, "F_FULLFSYNC", None)
    if full is not None:
        try:
            fcntl.fcntl(fd, full)
            return
        except OSError:
            pass
    os.fsync(fd)


def open_regular(path: Path, flags: int, mode: int = 0o644) -> tuple[int, os.stat_result]:
    """Open ``path`` without following a final symlink and require a regular file.

    Returns ``(fd, fstat_result)``. A symlink or any other non-regular file raises ``OSError``.
    """
    try:
        fd = os.open(path, flags | _NOFOLLOW, mode)
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise OSError(errno.ELOOP, f"refusing to follow a symlink: {path}") from None
        raise
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise OSError(errno.EINVAL, f"not a regular file: {path}")
    except BaseException:
        os.close(fd)
        raise
    return fd, st


def read_regular(path: Path) -> bytes:
    """Return the bytes of ``path``, which must be a regular file and not a symlink.

    ``O_NONBLOCK`` keeps a FIFO from blocking the open before the regular-file check runs.
    """
    fd, _st = open_regular(Path(path), os.O_RDONLY | getattr(os, "O_NONBLOCK", 0))
    with os.fdopen(fd, "rb") as fh:
        return fh.read()


def fsync_dir(path: Path) -> None:
    """Flush directory metadata changes to durable storage."""
    fd = os.open(path, os.O_RDONLY)
    try:
        full_fsync(fd)
    finally:
        os.close(fd)


def ensure_directory(path: Path) -> None:
    """Create a directory tree and persist every newly created directory entry."""
    missing = []
    parent = path
    while not parent.is_dir():
        missing.append(parent)
        if parent == parent.parent:
            break
        parent = parent.parent
    path.mkdir(parents=True, exist_ok=True)
    for directory in reversed(missing):
        fsync_dir(directory.parent)


def atomic_write_bytes(
    path: Path, data: bytes, mode: int | None = None, *, exclusive: bool = False,
) -> None:
    """Publish durable bytes through a unique temporary file, optionally refusing replacement."""
    path = Path(path)
    ensure_directory(path.parent)
    fd, tmp_name = tempfile.mkstemp(prefix=f"{path.name}.", suffix=".tmp", dir=path.parent)
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fchmod(fh.fileno(), 0o644 if mode is None else mode)
            full_fsync(fh.fileno())
        if exclusive:
            fire("atomic_write.before_replace", path=path, tmp=tmp)
            os.link(tmp, path)
            tmp.unlink()
        else:
            fire("atomic_write.before_replace", path=path, tmp=tmp)
            os.replace(tmp, path)
        fsync_dir(path.parent)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp.unlink(missing_ok=True)
        raise


def atomic_write_json(
    path: Path,
    obj: Any,
    mode: int | None = None,
    indent: int | None = 1,
) -> None:
    """Serialize ``obj`` as UTF-8 JSON with a trailing newline and write it atomically."""
    data = json.dumps(obj, ensure_ascii=False, indent=indent, sort_keys=False).encode("utf-8")
    atomic_write_bytes(path, data + b"\n", mode)


def read_json(path: Path, default: Any = None) -> Any:
    """Read and parse a UTF-8 JSON file, returning ``default`` if missing or invalid."""
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except (FileNotFoundError, ValueError):
        return default


def read_json_dict(path: Path) -> dict[str, Any]:
    """Read a JSON object from ``path``, returning ``{}`` if missing, invalid, or not a dict."""
    val = read_json(path, {})
    return val if isinstance(val, dict) else {}


def sha256_file(path: Path) -> tuple[str, int]:
    """Return ``(hex_digest, byte_size)`` for ``path`` using bounded chunked reads.

    Like the other store reads, ``path`` is opened without following a final symlink and
    must be a regular file; anything else raises ``OSError``. ``O_NONBLOCK`` keeps opening a
    FIFO (or another special file) from blocking before the regular-file check runs.
    """
    digest = hashlib.sha256()
    total = 0
    flags = os.O_RDONLY | getattr(os, "O_NONBLOCK", 0)
    fd, _st = open_regular(Path(path), flags)
    with os.fdopen(fd, "rb") as fh:
        while True:
            chunk = fh.read(_CHUNK)
            if not chunk:
                break
            digest.update(chunk)
            total += len(chunk)
    return digest.hexdigest(), total


def single_instance(path: Path) -> IO[str]:
    """Acquire an exclusive non-blocking ``flock`` on ``path`` and return the open lock file.

    The kernel automatically releases the lock when the returned file is closed or the
    holding process terminates, including after ``SIGKILL``. The lock path is opened without
    following a symlink and must be a regular file, so taking a lock never writes elsewhere.
    The holder's pid is written and synced to disk; it is informational only (the ``flock`` is
    the lock), and a file left by a crash may still be empty.
    """
    path = Path(path)
    ensure_directory(path.parent)
    try:
        # 0o666 less the umask, as open() does, so accounts that share a group can share a lock.
        fd, _ = open_regular(path, os.O_RDWR | os.O_CREAT | getattr(os, "O_CLOEXEC", 0), 0o666)
    except OSError as exc:
        raise LockFileError(exc.errno, exc.strerror, exc.filename) from exc
    fh = os.fdopen(fd, "r+", encoding="utf-8")
    try:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        fh.close()
        raise InstanceLocked(f"another process holds {path}") from None
    try:
        fh.seek(0)
        fh.truncate()
        fh.write(f"{os.getpid()}\n")
        fh.flush()
        full_fsync(fh.fileno())
    except BaseException:
        fh.close()
        raise
    return fh
