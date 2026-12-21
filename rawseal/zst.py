"""Zstandard compression and decompression factories for sealed hour files.

A closed hour file is compressed once as a single frame with the equivalent of
``zstd -19 --long=27`` (long-distance matching, 128 MiB window) by default. Standard
``zstd -d`` reads these files without extra flags because 27 is zstd's default window
limit, and rawseal refuses larger windows on both sides: a sealed file never needs more
than 128 MiB of memory to read back.
"""

from __future__ import annotations

import zstandard as zstd

DEFAULT_LEVEL = 19
MIN_LEVEL = -131072  # zstd's fastest negative level
MAX_LEVEL = zstd.MAX_COMPRESSION_LEVEL
DEFAULT_WINDOW_LOG = 27
MIN_WINDOW_LOG = 10
MAX_WINDOW_LOG = 27
MAX_WINDOW_SIZE = 1 << MAX_WINDOW_LOG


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
