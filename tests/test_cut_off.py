"""A sealed file that is cut off, for example by a copy that broke off, must not look complete."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest
import zstandard

from rawseal import (
    DamagedFile,
    FakeClock,
    RawWriter,
    TailReader,
    build_manifest,
    iter_events,
    seal_pending,
)
from rawseal.cli import main
from rawseal.timeutil import day_start_ms
from rawseal.zst import CutOff, SealedReader, frame_chunks

DAY = "2026-01-15"
CUT_OFF = "the compressed file is cut off"


@pytest.fixture
def store(tmp_path: Path) -> Path:
    """Three sealed hours of one feed with 2,000 records each; hour 01 is about to be cut."""
    clock = FakeClock(day_start_ms(DAY))
    with RawWriter(tmp_path / "raw", tmp_path / "state", clock, streams=["f"]) as w:
        for i in range(6000):
            w.append("f", "a", {"i": i, "noise": os.urandom(40).hex()})
            clock.advance(1800)
        w.close_all()
    assert len(seal_pending(tmp_path / "raw", level=3, window_log=20).sealed) == 3
    return tmp_path


def _cut(store: Path, keep: float | int) -> Path:
    """Keep a share of hour 01, or all but the last ``-keep`` bytes of it."""
    path = store / "raw" / "f" / "a" / DAY / "01.jsonl.zst"
    data = path.read_bytes()
    path.chmod(0o644)
    path.write_bytes(data[: int(len(data) * keep)] if isinstance(keep, float) else data[:keep])
    return path


CUTS = [0.0, 0.0001, 0.3, 0.99, -1]


@pytest.mark.parametrize("keep", CUTS)
def test_iter_events_raises_after_the_records_before_the_cut(store: Path, keep: float) -> None:
    path = _cut(store, keep)
    values = []
    with pytest.raises(DamagedFile, match=CUT_OFF) as caught:
        for event in iter_events(store / "raw"):
            values.append(event.payload["i"])
    assert str(path) in str(caught.value)
    assert values == list(range(len(values))) and 2000 <= len(values) <= 4000
    if keep == 0.99:
        assert len(values) > 3000


@pytest.mark.parametrize("keep", CUTS)
@pytest.mark.parametrize("fill_bytes", [4096, 4 << 20])
def test_tail_reader_raises_on_every_later_poll(store: Path, keep: float, fill_bytes: int) -> None:
    _cut(store, keep)
    values: list[int] = []
    with TailReader(store / "raw", store / "state", fill_bytes=fill_bytes) as tail:
        with pytest.raises(DamagedFile, match=CUT_OFF):
            while True:
                values.extend(ev.payload["i"] for ev in tail.poll(500))
        for _ in range(3):
            with pytest.raises(DamagedFile, match=CUT_OFF):
                tail.poll()
    assert values == list(range(len(values))) and 2000 <= len(values) <= 4000


@pytest.mark.parametrize("command", ["cat", "tail"])
def test_the_commands_exit_1_with_one_line(
    store: Path, capsys: pytest.CaptureFixture[str], command: str,
) -> None:
    _cut(store, 0.3)
    args = ["--day", DAY] if command == "cat" else []
    assert main([command, "--store", str(store), *args]) == 1
    out, err = capsys.readouterr()
    assert len(out.splitlines()) >= 2000
    assert err.count("\n") == 1 and err.startswith("error:") and CUT_OFF in err


@pytest.mark.parametrize("keep", CUTS)
def test_a_manifest_names_the_cut(store: Path, keep: float) -> None:
    path = _cut(store, keep)
    manifest = build_manifest(store / "raw", store / "manifests", DAY)
    assert not manifest["completeness"]["complete"]
    assert f"{path}: {CUT_OFF}" in manifest["completeness"]["problems"]


@pytest.mark.parametrize("keep", CUTS)
def test_a_cut_file_is_not_adopted(store: Path, keep: float) -> None:
    path = _cut(store, keep)
    meta = path.with_name("01.seal.json")
    meta.unlink()
    report = seal_pending(store / "raw", adopt_orphans=True)
    assert not meta.exists()
    assert any(CUT_OFF in error for error in report.errors)


def test_frames_may_follow_each_other(tmp_path: Path) -> None:
    line = json.dumps({"x": "y" * 300}).encode() + b"\n"
    frames = [zstandard.ZstdCompressor().compress(line * n) for n in (1, 5000, 0, 3)]
    skippable = b"\x50\x2a\x4d\x18" + (5).to_bytes(4, "little") + b"12345"
    path = tmp_path / "x.zst"
    path.write_bytes(frames[0] + skippable + b"".join(frames[1:]))
    with path.open("rb") as fh:
        reader = SealedReader(fh, path)
        parts = []
        while part := reader.read(70_001):
            parts.append(part)
        assert reader.read(1) == b""
    assert b"".join(parts) == line * 5004
    assert {len(part) for part in parts[:-1]} == {70_001}


def test_a_read_error_is_raised_again_not_taken_for_the_end(tmp_path: Path) -> None:
    class Disk:
        reads = 0

        def read(self, size: int) -> bytes:
            self.reads += 1
            if self.reads > 1:
                raise OSError(5, "Input/output error")
            return data

    content = os.urandom(300_000)
    data = zstandard.ZstdCompressor().compress(content)[:-4]
    reader = SealedReader(Disk(), tmp_path / "x.zst")
    got = reader.read(1 << 20)
    assert len(got) > 100_000 and content.startswith(got)
    for _ in range(3):
        with pytest.raises(OSError, match="Input/output error"):
            reader.read(1 << 20)


def test_nothing_is_not_a_whole_frame(tmp_path: Path) -> None:
    path = tmp_path / "empty"
    path.write_bytes(b"")
    with path.open("rb") as fh, pytest.raises(CutOff):
        list(frame_chunks(fh))
