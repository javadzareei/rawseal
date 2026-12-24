"""Zstandard compression and decompression factories for sealed hour files.

A closed hour file is compressed once as a single frame with the equivalent of
``zstd -19 --long=27`` (long-distance matching, 128 MiB window) by default. Standard
``zstd -d`` reads these files without extra flags because 27 is zstd's default window
limit, and rawseal refuses larger windows on both sides: a sealed file never needs more
than 128 MiB of memory to read back.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import zstandard as zstd

from .record import DamagedFile

DEFAULT_LEVEL = 19
MIN_LEVEL = -131072  # zstd's fastest negative level
MAX_LEVEL = zstd.MAX_COMPRESSION_LEVEL
DEFAULT_WINDOW_LOG = 27
MIN_WINDOW_LOG = 10
MAX_WINDOW_LOG = 27
MAX_WINDOW_SIZE = 1 << MAX_WINDOW_LOG
_READ_BYTES = 1 << 20
# Zstandard can turn 4 bytes into 128 KiB, so 256 bytes of input give at most 8 MiB at a time.
_INPUT_BYTES = 256


def check_level(level: int) -> int:
    """Reject out-of-range levels before zstd silently clamps them."""
    if isinstance(level, bool) or not isinstance(level, int) or not MIN_LEVEL <= level <= MAX_LEVEL:
        raise ValueError(f"level must be an integer from {MIN_LEVEL} to {MAX_LEVEL}, got {level!r}")
    return level


def check_window_log(window_log: int) -> int:
    """Return ``window_log`` if it is an integer from 10 to 27, else raise ``ValueError``."""
    if (
        isinstance(window_log, bool)
        or not isinstance(window_log, int)
        or not MIN_WINDOW_LOG <= window_log <= MAX_WINDOW_LOG
    ):
        raise ValueError(
            f"window_log must be an integer from {MIN_WINDOW_LOG} to {MAX_WINDOW_LOG}, got {window_log!r}"
        )
    return window_log


def seal_compressor(
    level: int = DEFAULT_LEVEL,
    window_log: int = DEFAULT_WINDOW_LOG,
) -> zstd.ZstdCompressor:
    """Create a zstd compressor configured with LDM, checksums, and content size."""
    params = zstd.ZstdCompressionParameters.from_level(
        check_level(level),
        window_log=check_window_log(window_log),
        enable_ldm=True,
        write_checksum=1,
        write_content_size=1,
        threads=0,
    )
    return zstd.ZstdCompressor(compression_params=params)


def decompressor(max_window_size: int = MAX_WINDOW_SIZE) -> zstd.ZstdDecompressor:
    """Create a zstd decompressor that refuses frames needing more than a 128 MiB window."""
    return zstd.ZstdDecompressor(max_window_size=max_window_size)


class CutOff(Exception):
    """The compressed data ends in the middle of a frame."""


def frame_chunks(fh: Any) -> Iterator[bytes]:
    """Yield the content of every frame in ``fh``; raise ``CutOff`` at the end if the last one is not whole.

    ``stream_reader`` ends quietly in the middle of a frame, as if the content ended there.
    """
    factory = decompressor()
    frame = None
    whole = False
    while block := fh.read(_READ_BYTES):
        view = memoryview(block)
        for start in range(0, len(block), _INPUT_BYTES):
            data: Any = view[start : start + _INPUT_BYTES]
            while data:
                if frame is None:
                    frame = factory.decompressobj()
                if chunk := frame.decompress(data):
                    yield chunk
                whole = frame.eof
                data = frame.unused_data if whole else b""
                if whole:
                    frame = None
    if not whole:
        raise CutOff


class SealedReader:
    """Read the content of a sealed file, with an error if the file is cut off.

    An error comes after the content before it, and again on every later ``read``.
    """

    def __init__(self, fh: Any, path: Path) -> None:
        self._chunks = frame_chunks(fh)
        self._path = path
        self._ready = bytearray()
        self._error: Exception | None = None

    def read(self, size: int) -> bytes:
        """Return ``size`` bytes, fewer before the end or an error, and none at the end."""
        while len(self._ready) < size and self._error is None:
            try:
                self._ready += next(self._chunks)
            except StopIteration:
                break
            except CutOff:
                self._error = DamagedFile(f"{self._path}: the compressed file is cut off")
            except Exception as exc:
                self._error = exc
        if self._error is not None and size and not self._ready:
            # Without this, the traceback of the one stored error would grow with every call.
            raise self._error.with_traceback(None)
        data = bytes(self._ready[:size])
        del self._ready[:size]
        return data
