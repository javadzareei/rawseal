"""Durable POSIX filesystem helpers used by rawseal."""

from __future__ import annotations

import contextlib
import fcntl
import hashlib
import json
import os
import tempfile
from pathlib import Path
from typing import IO, Any

_CHUNK = 1 << 20


class InstanceLocked(RuntimeError):
    """Raised when another process already holds an exclusive instance lock."""


def fsync_dir(path: Path) -> None:
    """Flush directory metadata changes to durable storage."""
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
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
            os.fsync(fh.fileno())
        if exclusive:
            os.link(tmp, path)
            tmp.unlink()
        else:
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
    """Return ``(hex_digest, byte_size)`` for ``path`` using bounded chunked reads."""
    digest = hashlib.sha256()
    total = 0
    with open(path, "rb") as fh:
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
    holding process terminates, including after ``SIGKILL``.
    """
    path = Path(path)
    ensure_directory(path.parent)
    fh = open(path, "a+", encoding="utf-8")  # noqa: SIM115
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
    except BaseException:
        fh.close()
        raise
    return fh
