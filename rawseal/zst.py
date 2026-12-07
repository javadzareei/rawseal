"""Zstandard compression and decompression factories for sealed hour files.

A closed hour file is compressed once as a single frame with the equivalent of
``zstd -19 --long=27`` (long-distance matching, 128 MiB window) by default. Standard
``zstd -d`` reads these files without extra flags because 27 is zstd's default window
limit.
"""

from __future__ import annotations

import zstandard as zstd

DEFAULT_LEVEL = 19
DEFAULT_WINDOW_LOG = 27


def seal_compressor(
    level: int = DEFAULT_LEVEL,
    window_log: int = DEFAULT_WINDOW_LOG,
) -> zstd.ZstdCompressor:
    """Create a zstd compressor configured with LDM, checksums, and content size."""
    params = zstd.ZstdCompressionParameters.from_level(
        level,
        window_log=window_log,
        enable_ldm=True,
        write_checksum=1,
        write_content_size=1,
        threads=0,
    )
    return zstd.ZstdCompressor(compression_params=params)


def decompressor(max_window_size: int = 1 << 31) -> zstd.ZstdDecompressor:
    """Create a zstd decompressor capable of reading large-window sealed frames."""
    return zstd.ZstdDecompressor(max_window_size=max_window_size)
