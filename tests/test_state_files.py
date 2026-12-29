"""``verify`` compares the state files with the archive and changes nothing."""

from __future__ import annotations

import json
import os
import shutil
from functools import partial
from pathlib import Path

import pytest

from rawseal import FakeClock, RawWriter, build_manifest, seal_pending, verify_state
from rawseal.cli import main
from rawseal.paths import RawFileId
from rawseal.timeutil import DAY_MS, HOUR_MS, day_start_ms
from rawseal.writer import _last_line

DAY = "2026-01-15"
T0 = day_start_ms(DAY)


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(T0 + 60_000)


def write(root: Path, clock: FakeClock, n: int = 3, *, hours: int = 1, **options: str) -> None:
    """Record ``n`` events for two keys in each of ``hours`` hours and stop the writer."""
    with RawWriter(root / "raw", root / "state", clock, seq_block=10, **options) as writer:
        for hour in range(hours):
            if hour:
                clock.advance(HOUR_MS)
            for number in range(n):
                for key in ("a", "b"):
                    writer.append("telemetry", key, {"n": number})
            writer.flush()


def problems(root: Path) -> list[str]:
    """Run the check and make sure that it leaves every file as it was."""
    def files() -> dict[str, bytes]:
        return {str(p): p.read_bytes() for p in root.rglob("*") if p.is_file()}

    before = files()
    found = verify_state(root / "raw", root / "state")
    assert files() == before
    return [text.replace(str(root), "") for text in found]


def edit_marker(root: Path, **changes: object) -> None:
    path = root / "state" / "flushed.json"
    path.write_text(json.dumps(json.loads(path.read_text()) | changes), encoding="utf-8")


def test_a_healthy_store_passes_at_every_moment(tmp_path: Path, clock: FakeClock) -> None:
    raw, state = tmp_path / "raw", tmp_path / "state"
    assert verify_state(raw, state) == []
    for _restart in range(2):
        with RawWriter(raw, state, clock, seq_block=5) as writer:
            assert verify_state(raw, state) == []
            for hour in range(4):
                for number in range(4):
                    writer.append("telemetry", "ab"[number % 2 if hour else 0], {"n": number})
                    assert verify_state(raw, state) == []
                    if number % 2:
                        writer.flush()
                        assert verify_state(raw, state) == []
                clock.advance(HOUR_MS)
                if hour == 2:
                    assert not seal_pending(raw, level=3, window_log=20).errors
                    assert verify_state(raw, state) == []
        assert problems(tmp_path) == []
    shutil.rmtree(state)
    assert verify_state(raw, state) == []


def test_a_crash_is_not_a_problem(tmp_path: Path, clock: FakeClock) -> None:
    """Records and damaged bytes past the marker are what the next writer repairs."""
    write(tmp_path, clock)
    part = RawFileId(DAY, "00", "telemetry", "a").part_path(tmp_path / "raw")
    whole = part.read_bytes()
    line = b'{"seq":9,"t":%d,"stream":"telemetry","key":"a","payload":1}\n' % clock.now_ms()
    for tail in (line, line + b'{"seq":10,', b"\x00" * 50 + b"\n", b"garbage\n"):
        part.write_bytes(whole + tail)
        assert problems(tmp_path) == []

    # unflushed="keep" closes the hour with a record past the marker, and that is noted.
    part.write_bytes(whole + line)
    clock.advance(HOUR_MS)
    RawWriter(tmp_path / "raw", tmp_path / "state", clock, unflushed="keep").close()
    assert not part.exists()
    assert problems(tmp_path) == []
    (tmp_path / "raw" / ".crash_gaps.json").unlink()
    assert len(problems(tmp_path)) == 1


def test_a_restart_after_a_crash_while_verify_reads(
    tmp_path: Path, clock: FakeClock, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The restarted writer cuts and closes the open file after its size was read."""
    raw, state = tmp_path / "raw", tmp_path / "state"
    with RawWriter(raw, state, clock) as writer:
        writer.append("telemetry", "a", {"n": 0})
    part = RawFileId(DAY, "00", "telemetry", "a").part_path(raw)
    with part.open("ab") as fh:  # written by a flush that the crash cut short
        fh.write(b'{"seq":9,"t":%d,"stream":"telemetry","key":"a","payload":1}\n' % clock.now_ms())
    clock.advance(HOUR_MS)
    getsize = os.path.getsize

    def restart_after(path: Path) -> int:
        size = getsize(path)
        if Path(path) == part:
            monkeypatch.setattr(os.path, "getsize", getsize)
            RawWriter(raw, state, clock).close()
        return size

    monkeypatch.setattr(os.path, "getsize", restart_after)
    assert verify_state(raw, state) == []
    assert not part.exists()


@pytest.mark.parametrize("step", ["open", "closed", "sealed"])
def test_bytes_that_were_confirmed_and_are_gone(tmp_path: Path, clock: FakeClock, step: str) -> None:
    raw = tmp_path / "raw"
    write(tmp_path, clock)
    part = RawFileId(DAY, "00", "telemetry", "a").part_path(raw)
    size = part.stat().st_size
    lines = part.read_bytes().splitlines(keepends=True)
    part.write_bytes(b"".join(lines[:-1]))
    left = part.stat().st_size
    if step != "open":
        for key in "ab":
            fid = RawFileId(DAY, "00", "telemetry", key)
            fid.part_path(raw).rename(fid.closed_path(raw))
    if step == "sealed":
        assert not seal_pending(raw, level=3, window_log=20).errors
    name = f"telemetry/a/{DAY}/00.jsonl.part"
    assert problems(tmp_path) == [
        f"/state/flushed.json: confirms {size} bytes of {name}, but the archive holds {left}"
    ]
    if step == "open":
        part.unlink()
        assert problems(tmp_path)[0].endswith("but the archive holds 0")
        part.write_bytes(b"x" * (size - 1) + b"\n")
        assert "they cannot be read" in problems(tmp_path)[0]


def test_records_that_were_confirmed_and_are_gone(tmp_path: Path, clock: FakeClock) -> None:
    write(tmp_path, clock)
    edit_marker(tmp_path, seq=8)
    text = "/state/flushed.json: confirms records up to seq 8, but the newest one in the archive is 6"
    assert problems(tmp_path) == [text]
    edit_marker(tmp_path, file_ends=None)  # a marker of an older version has no sizes
    assert problems(tmp_path) == [text]
    edit_marker(tmp_path, seq=6)
    assert problems(tmp_path) == []


def test_a_marker_older_than_the_closed_files(tmp_path: Path, clock: FakeClock) -> None:
    write(tmp_path, clock)
    old = (tmp_path / "state" / "flushed.json").read_bytes()
    clock.advance(HOUR_MS)
    write(tmp_path, clock, hours=2)
    assert problems(tmp_path) == []
    (tmp_path / "state" / "flushed.json").write_bytes(old)
    found = problems(tmp_path)
    assert len(found) == 1
    assert "confirms records up to seq 6, but closed files hold seq 16" in found[0]


def test_a_number_that_would_be_used_again(tmp_path: Path, clock: FakeClock) -> None:
    write(tmp_path, clock)
    hwm = tmp_path / "state" / "seq_hwm"
    for text, number in (("6", 6), ("", 0)):
        hwm.write_text(text, encoding="utf-8")
        assert problems(tmp_path) == [
            f"/state/seq_hwm: the next number is {number}, but seq 6 is already in use"
        ]
    for text in ("7", " 7\n"):
        hwm.write_text(text, encoding="utf-8")
        assert problems(tmp_path) == []
    # The same without a marker, from the records of the open and then of the closed files.
    hwm.write_text("5", encoding="utf-8")
    (tmp_path / "state" / "flushed.json").unlink()
    assert "seq 6 is already in use" in problems(tmp_path)[0]
    clock.advance(HOUR_MS)
    RawWriter(tmp_path / "raw", tmp_path / "state", clock).close()
    assert "seq 6 is already in use" in problems(tmp_path)[0]


def test_files_that_say_nothing_about_the_newest_record(
    tmp_path: Path, clock: FakeClock, monkeypatch: pytest.MonkeyPatch,
) -> None:
    write(tmp_path, clock)
    # A newer day whose only file is empty: the day before it still counts.
    later = RawFileId("2026-01-16", "00", "telemetry", "a").part_path(tmp_path / "raw")
    later.parent.mkdir()
    later.touch()
    (tmp_path / "state" / "flushed.json").rename(tmp_path / "flushed.json")
    (tmp_path / "state" / "seq_hwm").write_text("6", encoding="utf-8")
    assert "seq 6 is already in use" in problems(tmp_path)[0]
    # Records longer than the limit are not read, and nothing is concluded from them.
    (tmp_path / "flushed.json").rename(tmp_path / "state" / "flushed.json")
    (tmp_path / "state" / "seq_hwm").write_text("7", encoding="utf-8")
    monkeypatch.setattr("rawseal.state._last_line", partial(_last_line, max_record_bytes=20))
    assert problems(tmp_path) == []


@pytest.mark.parametrize(
    ("name", "text", "problem"),
    [
        ("flushed.json", "{", "not valid JSON"),
        ("flushed.json", '{"t": 1}', "no 'seq'"),
        ("flushed.json", '{"seq": 1, "t": 1, "file_ends": {"../x": 3}}', "unusable entry for '../x'"),
        ("seq_hwm", "many", "not a whole number"),
        ("seq_hwm", "1_000", "not a whole number"),
        ("seq_hwm", "+5", "not a whole number"),
        ("seq_hwm", "\u0661\u0662", "not a whole number"),
        ("sealer_status.json", "[]", "not a JSON object"),
    ],
)
def test_a_state_file_that_cannot_be_read(
    tmp_path: Path, clock: FakeClock, name: str, text: str, problem: str,
) -> None:
    write(tmp_path, clock)
    (tmp_path / "state" / name).write_text(text, encoding="utf-8")
    found = problems(tmp_path)
    assert found and found[0].startswith(f"/state/{name}: {problem}")


@pytest.mark.parametrize("name", ["flushed.json", "seq_hwm", "sealer_status.json"])
def test_a_state_file_that_may_not_be_read(
    tmp_path: Path, clock: FakeClock, monkeypatch: pytest.MonkeyPatch, name: str,
) -> None:
    write(tmp_path, clock)
    path = tmp_path / "state" / name
    path.unlink(missing_ok=True)
    path.mkdir()
    assert problems(tmp_path) == [f"/state/{name}: cannot be read (Is a directory)"]

    path.rmdir()
    path.write_text("7", encoding="utf-8")
    read_text = Path.read_text

    def refuse(self: Path, *args: str, **kwargs: str) -> str:
        if self == path:
            raise PermissionError(13, "Permission denied", str(self))
        return read_text(self, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", refuse)
    assert problems(tmp_path) == [f"/state/{name}: cannot be read (Permission denied)"]


def test_an_empty_store_starts_at_one(tmp_path: Path, clock: FakeClock) -> None:
    RawWriter(tmp_path / "raw", tmp_path / "state", clock).close()
    (tmp_path / "state" / "seq_hwm").touch()
    assert problems(tmp_path) == []


def test_the_command_reports_it_as_incomplete(
    tmp_path: Path, clock: FakeClock, capsys: pytest.CaptureFixture[str],
) -> None:
    write(tmp_path, clock)
    clock.advance(DAY_MS)
    RawWriter(tmp_path / "raw", tmp_path / "state", clock).close()
    assert not seal_pending(tmp_path / "raw", level=3, window_log=20).errors
    build_manifest(tmp_path / "raw", tmp_path / "manifests", DAY, clock=clock)
    command = ["verify", "--store", str(tmp_path), "--strict"]
    assert main(command) == 0
    assert capsys.readouterr().out == "checksums: ok (1 manifest day(s)); completeness: complete\n"

    (tmp_path / "state" / "seq_hwm").write_text("2", encoding="utf-8")
    assert main(command) == 1
    out = capsys.readouterr()
    assert out.out == "checksums: ok (1 manifest day(s)); completeness: incomplete\n"
    assert out.err.startswith(f"incomplete: {tmp_path / 'state' / 'seq_hwm'}: the next number is 2")
    assert main(command[:-1]) == 0
    # One day and the chain alone are not affected, and neither is a copy without state files.
    assert main([*command, "--day", DAY]) == 0
    assert main([*command[:-1], "--chain-only"]) == 0
    capsys.readouterr()
    assert main([*command, "--state-dir", str(tmp_path / "elsewhere")]) == 1
    assert "incomplete: state directory does not exist" in capsys.readouterr().err
    shutil.rmtree(tmp_path / "state")
    assert main(command) == 0
