from io import BytesIO
from pathlib import Path

import pytest
from hypothesis import example, given
from hypothesis import strategies as st

from rawseal.reader import _iter_chunks
from rawseal.record import RecordTooLong, split_record_chunk

records = st.lists(st.binary(), max_size=20).map(b"\n".join)


@given(records, st.integers(1, 128))
@example(b"\n\n" + b"x" * 65537 + b"\npartial", 4096)
def test_chunk_boundaries_preserve_records(data: bytes, size: int) -> None:
    lines = []
    pending = b""
    limit = max(1, len(data))
    for i in range(0, len(data), size):
        complete, pending = split_record_chunk(pending, data[i:i + size], limit, "test")
        lines.extend(complete)
    assert [*lines, pending] == data.split(b"\n")

    path = Path("test")
    assert list(_iter_chunks(BytesIO(data), path, limit, require_newline=False)) == list(filter(None, lines))
    if pending:
        with pytest.raises(ValueError, match="does not end with a newline"):
            list(_iter_chunks(BytesIO(data), path, limit, require_newline=True))


@given(st.integers(1, 4096), st.booleans())
def test_record_limit_spans_chunks(limit: int, terminated: bool) -> None:
    prefix = b"x" * limit
    assert split_record_chunk(prefix, b"\n", limit, "test") == ([prefix], b"")
    with pytest.raises(RecordTooLong):
        split_record_chunk(prefix, b"x\n" if terminated else b"x", limit, "test")


def test_line_spanning_many_chunks_is_linear_and_exact() -> None:
    # A line close to the limit that arrives in many chunks must survive
    # chunking byte for byte.
    line = b"x" * (16 * 1024 * 1024 - 1)
    data = line + b"\n"
    size = 64 * 1024
    lines = []
    pending: bytes | bytearray = b""
    for i in range(0, len(data), size):
        complete, pending = split_record_chunk(pending, data[i:i + size], 16 * 1024 * 1024, "test")
        lines.extend(complete)
    assert lines == [line] and pending == b""


def test_chunk_ending_exactly_at_line_end() -> None:
    lines, pending = split_record_chunk(b"", b"abc\n", 1024, "test")
    assert lines == [b"abc"] and pending == b""
    lines, pending = split_record_chunk(pending, b"def\n", 1024, "test")
    assert lines == [b"def"] and pending == b""


def test_several_lines_in_one_chunk() -> None:
    lines, pending = split_record_chunk(b"pre", b"a\nbb\nccc\ndd", 1024, "test")
    assert lines == [b"prea", b"bb", b"ccc"]
    assert pending == b"dd"


def test_pending_returned_is_reusable_and_mutable() -> None:
    _, pending = split_record_chunk(b"", b"tail", 1024, "test")
    assert pending == b"tail"
    pending += b" more"
    lines, pending = split_record_chunk(pending, b"!\nnext\n", 1024, "test")
    assert lines == [b"tail more!", b"next"] and pending == b""
