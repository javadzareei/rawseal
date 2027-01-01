"""Fault-injection tests through the named points of ``rawseal.testing``.

Every test injects one fault at one named point, then runs ``rawseal verify`` and
one follow-up write or seal, and asserts the documented behaviour: the store is
accepted cleanly, or the problem is named — never a silent wrong answer.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from rawseal import FakeClock, RawWriter, build_manifest, iter_events, seal_pending, verify_chain
from rawseal.cli import main
from rawseal.manifest import manifest_days
from rawseal.testing import fail, inject, truncate
from rawseal.timeutil import HOUR_MS, day_start_ms

DAY = "2026-01-15"
START = day_start_ms(DAY)
AFTER_DAY = START + 24 * HOUR_MS
NEXT_HOUR = START + HOUR_MS


def _write_events(store: Path, clock: FakeClock, payloads: tuple[int, ...]) -> None:
    writer = RawWriter(store / "raw", store / "state", clock)
    for payload in payloads:
        writer.append("telemetry", "sensor", {"sample": payload})
    clock.advance(2 * HOUR_MS)
    writer.close_all()
    writer.close()


def _finish_and_verify(store: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Seal what is pending, build the day's manifest, and verify strictly."""
    assert not seal_pending(store / "raw", clock=FakeClock(NEXT_HOUR)).errors
    manifests = store / "manifests"
    build_manifest(store / "raw", manifests, DAY, FakeClock(AFTER_DAY))
    assert verify_chain(manifests) == []
    capsys.readouterr()
    assert main(["verify", "--strict", "--store", str(store)]) == 0
    assert "failed" not in capsys.readouterr().out.lower()


def test_writer_fault_before_fsync_keeps_only_confirmed_lines(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    store = tmp_path
    clock = FakeClock(START)
    _write_events(store, clock, (1,))
    clock.advance(2 * HOUR_MS)  # hour 00 is closed; the next write opens hour 01
    writer = RawWriter(store / "raw", store / "state", clock)
    second = writer.append("telemetry", "sensor", {"sample": 2})
    with (
        inject("writer.before_fsync", fail("fixture: power cut before fsync")),
        pytest.raises(OSError, match="power cut"),
    ):
        writer.flush()
    with pytest.raises(ValueError, match="writer failed"):
        writer.close()  # the failed writer releases its locks and refuses further use
    # The flush never confirmed the second event, so a reopened writer trims it
    # (default unflushed="trim") and a follow-up write continues from the horizon.
    clock.advance(2 * HOUR_MS)
    writer2 = RawWriter(store / "raw", store / "state", clock)
    third = writer2.append("telemetry", "sensor", {"sample": 3})
    writer2.close_all()
    writer2.close()
    seqs = [e.seq for e in iter_events(store / "raw")]
    assert third.seq in seqs
    assert second.seq not in seqs
    _finish_and_verify(store, capsys)


def test_seal_truncated_archive_is_refused_and_pass_repeats(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    store = tmp_path
    clock = FakeClock(START)
    _write_events(store, clock, (1, 2))
    with inject("seal.after_compress", truncate()):
        report = seal_pending(store / "raw", clock=clock)
    assert report.errors, "the truncated archive must be refused, not sealed"
    assert report.sealed == []
    # Nothing was published: the closed file is still there and verify accepts the store.
    assert any((store / "raw").rglob("*.jsonl"))
    assert list((store / "raw").rglob("*.tmp")) == []
    # A following seal pass starts from a consistent state and seals the hour.
    report2 = seal_pending(store / "raw", clock=clock)
    assert report2.sealed and not report2.errors
    _finish_and_verify(store, capsys)


def test_seal_crash_before_rename_leaves_closed_hour_intact(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    store = tmp_path
    clock = FakeClock(START)
    _write_events(store, clock, (1, 2))
    closed = sorted((store / "raw").rglob("*.jsonl"))
    assert closed
    before = [(p, p.stat().st_size) for p in closed]
    with inject("seal.before_rename", fail("fixture: crash before rename")):
        report = seal_pending(store / "raw", clock=clock)
    assert report.sealed == []
    assert report.errors
    assert [(p, p.stat().st_size) for p in closed] == before
    assert list((store / "raw").rglob("*.tmp")) == []
    report2 = seal_pending(store / "raw", clock=clock)
    assert report2.sealed and not report2.errors
    _finish_and_verify(store, capsys)


def test_manifest_crash_before_replace_then_clean_rerun(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    store = tmp_path
    clock = FakeClock(START)
    _write_events(store, clock, (1, 2))
    assert seal_pending(store / "raw", clock=clock).sealed
    manifests = store / "manifests"
    with (
        inject("atomic_write.before_replace", fail("fixture: crash before manifest rename")),
        pytest.raises(OSError, match="crash before manifest rename"),
    ):
        build_manifest(store / "raw", manifests, DAY, FakeClock(AFTER_DAY))
    # No manifest published, no half-written manifest or digest left behind.
    assert manifest_days(manifests) == []
    assert list(manifests.glob("*.tmp")) == []
    build_manifest(store / "raw", manifests, DAY, FakeClock(AFTER_DAY))
    assert manifest_days(manifests) == [DAY]
    assert verify_chain(manifests) == []
    capsys.readouterr()
    assert main(["verify", "--strict", "--store", str(store)]) == 0


def test_sealed_archive_cut_at_half_is_refused(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    store = tmp_path
    clock = FakeClock(START)
    _write_events(store, clock, (1, 2))
    assert seal_pending(store / "raw", clock=clock).sealed
    sealed = next((store / "raw").rglob("*.jsonl.zst"))
    sealed.chmod(0o644)
    sealed.write_bytes(sealed.read_bytes()[: sealed.stat().st_size // 2])
    capsys.readouterr()
    assert main(["verify", "--store", str(store)]) == 1
    captured = capsys.readouterr()
    out = captured.out + captured.err
    assert "checksums: failed" in out


def test_no_hooks_means_no_behaviour_change(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The harness must leave every path untouched when nothing is registered."""
    from rawseal import testing

    assert testing._HOOKS == {}
    store = tmp_path
    clock = FakeClock(START)
    _write_events(store, clock, (1, 2))
    assert seal_pending(store / "raw", clock=clock).sealed
    _finish_and_verify(store, capsys)


def test_inject_removes_its_hook() -> None:
    from rawseal import testing

    calls: list[str] = []
    with inject("writer.before_fsync", lambda **_: calls.append("a")):
        pass
    assert testing._HOOKS == {}
    assert calls == []
