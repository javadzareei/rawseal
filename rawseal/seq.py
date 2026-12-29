"""Crash-safe monotonic sequence number allocator.

Sequence numbers are unique and strictly increasing over the lifetime of an archive,
across restarts and crashes. Numbers are reserved in blocks: the upper bound of a block
is durably persisted before any number in that block is handed out, so a restart always
resumes above every number that could have been issued. Unused numbers from an earlier
block are skipped across restarts, which the daily manifest accounts for as restart
skips.
"""

from __future__ import annotations

import re
from pathlib import Path

from .fsutil import atomic_write_bytes
from .record import DamagedFile

_HWM_DIGITS = re.compile(r"[0-9]+")


def read_seq_hwm(path: Path) -> int:
    """Return the number stored in ``seq_hwm`` at ``path``, or 0 for an empty file.

    Surrounding whitespace is ignored and only ASCII digits are accepted. Any other
    content raises ``DamagedFile`` naming ``path``.
    """
    try:
        text = Path(path).read_text(encoding="utf-8")
    except UnicodeDecodeError:
        raise DamagedFile(f"{path}: not a whole number") from None
    text = text.strip()
    if not text:
        return 0
    if _HWM_DIGITS.fullmatch(text) is None:
        raise DamagedFile(f"{path}: not a whole number")
    try:
        return int(text)
    except ValueError:  # beyond the interpreter's integer string conversion limit
        raise DamagedFile(f"{path}: not a whole number") from None


class SeqAllocator:
    """Block-allocated persistent monotonic integer sequence generator."""

    def __init__(self, path: Path, block: int = 100_000, floor: int = 1) -> None:
        """Initialize the allocator backed by high-water-mark file ``path``."""
        if block <= 0:
            raise ValueError("block must be positive")
        self.path = Path(path)
        self.block = block
        hwm = 0
        if self.path.exists():
            hwm = read_seq_hwm(self.path)
        self._next = max(hwm, floor, 1)
        self._limit = self._next  # nothing reserved by this process yet

    def next(self) -> int:
        """Return the next strictly increasing sequence number, reserving a new block if needed."""
        if self._next >= self._limit:
            proposed_limit = self._next + self.block
            atomic_write_bytes(self.path, str(proposed_limit).encode("ascii"))
            self._limit = proposed_limit
        value = self._next
        self._next += 1
        return value

    @property
    def upcoming(self) -> int:
        """Return the next sequence number that will be allocated without advancing it."""
        return self._next

    @property
    def limit(self) -> int:
        """Return the exclusive upper bound of the currently reserved block."""
        return self._limit
