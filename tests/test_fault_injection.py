"""Fault-injection tests: directory fsyncs and SIGKILL of a running writer and sealer.

The first test records every ``fsync_dir`` call together with the directory's entries at
that moment, so it can check that each durable rename, link, unlink and creation is
followed by a sync of the directory that holds it.

The second test runs a writer and a sealer as separate processes, kills both with
SIGKILL at random points for a few seeded rounds, then reopens the store, seals it and
verifies it strictly.
"""

from __future__ import annotations

import json
import os
import random
import signal
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import pytest

import rawseal.fsutil as fsutil
import rawseal.sealer as sealer_mod
import rawseal.writer as writer_mod
from rawseal import (
    DAY_MS,
    FakeClock,
    RawWriter,
    build_manifest,
    iter_events,
    seal_pending,
    verify_chain,
    verify_coverage,
    verify_files,
)
from rawseal.timeutil import day_start_ms

HOUR_MS = 3_600_000
SRC = Path(__file__).resolve().parents[1]


def _record_fsync_dir(monkeypatch: pytest.MonkeyPatch) -> list[tuple[Path, frozenset[str]]]:
    """Wrap ``fsync_dir`` in every module that calls it; record (dir, entries at call time)."""
    calls: list[tuple[Path, frozenset[str]]] = []
    real = fsutil.fsync_dir

    def recording(path: Path) -> None:
        path = Path(path)
        calls.append((path, frozenset(os.listdir(path))))
        real(path)

    for mod in (fsutil, writer_mod, sealer_mod):
        monkeypatch.setattr(mod, "fsync_dir", recording)
    return calls


def _synced_with(calls: list[tuple[Path, frozenset[str]]], directory: Path,
                 present: set[str], absent: set[str] = frozenset()) -> bool:
    """True if ``directory`` was synced at a moment when ``present`` existed and ``absent`` did not."""
    return any(
        d == directory and present <= names and not (absent & names) for d, names in calls
    )


def test_directory_fsyncs_follow_every_durable_change(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = _record_fsync_dir(monkeypatch)
    raw, state = tmp_path / "raw", tmp_path / "state"
    clock = FakeClock(day_start_ms("2026-01-15"))

    with RawWriter(raw, state, clock, seq_block=100) as w:
        w.append("telemetry", "s1", {"v": 1})
        w.flush()

        # New hour file and every directory created for it.
        (part,) = raw.rglob("*.jsonl.part")
        assert _synced_with(calls, part.parent, {part.name})
        directory = part.parent
        while directory != raw:
            assert _synced_with(calls, directory.parent, {directory.name}), directory
            directory = directory.parent

        # flushed.json replaced through a temporary file, then its directory synced.
        marker = state / "flushed.json"
        assert json.loads(marker.read_text(encoding="utf-8"))["seq"] >= 1
        assert any(
            d == state and "flushed.json" in names
            and not any(n.startswith("flushed.json.") for n in names)
            for d, names in calls
        )

        # Closing the hour: synced after the link (both names) and after the unlink.
        w.close_all()
    (closed,) = raw.rglob("*.jsonl")
    assert _synced_with(calls, closed.parent, {part.name, closed.name})
    assert _synced_with(calls, closed.parent, {closed.name}, {part.name})

    # Sealing: synced after the rename of the archive and after removing the closed copy.
    clock.advance(HOUR_MS)
    report = seal_pending(raw, level=3, window_log=20, clock=clock)
    assert not report.errors
    (sealed,) = raw.rglob("*.jsonl.zst")
    assert _synced_with(
        calls, sealed.parent, {sealed.name, closed.name}, {sealed.name + ".tmp"}
    )
    assert _synced_with(calls, sealed.parent, {sealed.name}, {closed.name})


# --- Crash between the link and the unlink of a closing hour --------------------------------


def _leftover_part_after_sealing(store: Path) -> tuple[Path, FakeClock]:
    """Close an hour as if killed between link and unlink, then let a sealer archive it."""
    raw, clock = store / "raw", FakeClock(day_start_ms("2026-01-15"))
    with RawWriter(raw, store / "state", clock) as w:
        for n in range(3):
            w.append("telemetry", "sensor", {"n": n})
        w.close_all()
    (closed,) = raw.rglob("*.jsonl")
    part = closed.with_name(closed.name + ".part")
    os.link(closed, part)
    clock.advance(2 * HOUR_MS)
    assert not seal_pending(raw, level=3, window_log=20, clock=clock).errors
    assert part.exists() and not closed.exists()
    return part, clock


def test_leftover_link_of_a_sealed_hour_is_removed(tmp_path: Path) -> None:
    part, clock = _leftover_part_after_sealing(tmp_path)
    with RawWriter(tmp_path / "raw", tmp_path / "state", clock) as w:
        assert [f.action for f in w.recovery.files] == ["closed"]
    assert not part.exists()
    assert not list((tmp_path / "raw").rglob("*.orphan"))
    assert [ev.payload["n"] for ev in iter_events(tmp_path / "raw")] == [0, 1, 2]


@pytest.mark.parametrize("damaged", ["part", "archive", "seal.json"])
def test_leftover_part_is_kept_unless_the_archive_is_proven(tmp_path: Path, damaged: str) -> None:
    part, clock = _leftover_part_after_sealing(tmp_path)
    (sealed,) = (tmp_path / "raw").rglob("*.jsonl.zst")
    (meta,) = (tmp_path / "raw").rglob("*.seal.json")
    target = {"part": part, "archive": sealed, "seal.json": meta}[damaged]
    target.chmod(0o644)
    data = target.read_bytes()
    if damaged == "part":
        target.write_bytes(data + data.splitlines(keepends=True)[-1])
    else:
        target.write_bytes(data[:-10])
    with RawWriter(tmp_path / "raw", tmp_path / "state", clock) as w:
        assert [f.action for f in w.recovery.files] == ["orphaned"]
    assert part.with_name(part.name + ".orphan").exists()


# --- SIGKILL loop ------------------------------------------------------------------------

# Simulated time runs SPEED times faster than real time, so hours roll over during the
# test. Both children derive it from the shared system monotonic clock, so it never goes
# backwards across restarts.
SPEED = 2400  # one real second is 40 simulated minutes
SEQ_BLOCK = 1000

CHILD_COMMON = textwrap.dedent(
    """
    import sys, time
    from pathlib import Path
    from rawseal.timeutil import Clock

    BASE_MS, MONO0_NS, SPEED = int(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4])
    SEQ_BLOCK = int(sys.argv[5])
    UNFLUSHED = sys.argv[6] if len(sys.argv) > 6 else "trim"

    class SpeedClock(Clock):
        def now_ms(self):
            return BASE_MS + (time.monotonic_ns() - MONO0_NS) * SPEED // 1_000_000
        def monotonic(self):
            return time.monotonic()

    store = Path(sys.argv[1])
    clock = SpeedClock()
    """
)

WRITER = CHILD_COMMON + textwrap.dedent(
    """
    from rawseal import ALL, RawWriter, control_payload
    with RawWriter(store / "raw", store / "state", clock, seq_block=SEQ_BLOCK,
                   streams=["control", "telemetry"], unflushed=UNFLUSHED) as w:
        # The restart event explains the unused seq numbers of the previous block.
        w.append("control", ALL, control_payload("writer_start"))
        n = 0
        while True:
            w.append("telemetry", "k%d" % (n % 2), {"n": n})
            n += 1
            if n % 5 == 0:
                w.flush()
            time.sleep(0.002)
    """
)

SEALER = CHILD_COMMON + textwrap.dedent(
    """
    from rawseal import seal_pending
    while True:
        seal_pending(store / "raw", level=3, window_log=20, clock=clock)
        time.sleep(0.02)
    """
)


def _spawn(
    script: str, store: Path, base_ms: int, mono0: int, unflushed: str = "trim"
) -> subprocess.Popen[bytes]:
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(p for p in (str(SRC), env.get("PYTHONPATH", "")) if p)
    return subprocess.Popen(
        [sys.executable, "-c", script, str(store), str(base_ms), str(mono0), str(SPEED),
         str(SEQ_BLOCK), unflushed],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )


def _kill(proc: subprocess.Popen[bytes]) -> None:
    if proc.poll() is None:
        proc.send_signal(signal.SIGKILL)
    proc.wait(timeout=10)
    err = proc.stderr.read().decode("utf-8", "replace") if proc.stderr else ""
    proc.stderr and proc.stderr.close()
    # A child that exits on its own (anything but our SIGKILL) is a failure.
    assert proc.returncode == -signal.SIGKILL, err


@pytest.mark.skipif(not hasattr(signal, "SIGKILL"), reason="needs POSIX signals")
@pytest.mark.parametrize("unflushed", ["trim", "keep"])
def test_sigkill_writer_and_sealer_then_recover_and_verify(tmp_path: Path, unflushed: str) -> None:
    rng = random.Random(20261220)
    rounds = 6
    store = tmp_path / "store"
    raw, state, manifests = store / "raw", store / "state", store / "manifests"
    # Start one simulated hour before midnight so the run spans two UTC days.
    base_ms = day_start_ms("2026-01-16") - HOUR_MS
    mono0 = time.monotonic_ns()

    flushed_seqs: list[int] = []
    for _ in range(rounds):
        writer = _spawn(WRITER, store, base_ms, mono0, unflushed)
        sealer = _spawn(SEALER, store, base_ms, mono0)
        time.sleep(0.6 + rng.random() * 0.8)  # let the writer get past start-up
        victims = [writer, sealer]
        rng.shuffle(victims)
        _kill(victims[0])
        time.sleep(rng.random() * 0.05)
        _kill(victims[1])
        marker = state / "flushed.json"
        if marker.exists():
            flushed_seqs.append(json.loads(marker.read_text(encoding="utf-8"))["seq"])

    assert flushed_seqs, "the writer never flushed; raise the run time per round"

    # Reopen after the last simulated day has ended, close every hour, seal everything.
    end_ms = base_ms + (time.monotonic_ns() - mono0) * SPEED // 1_000_000
    clock = FakeClock(end_ms + 2 * DAY_MS)
    with RawWriter(raw, state, clock, streams=["control", "telemetry"], unflushed=unflushed) as w:
        w.close_all()
    report = seal_pending(raw, level=3, window_log=20, clock=clock)
    assert not report.errors, report.errors
    assert not list(raw.rglob("*.jsonl.part")), "open hour files left after recovery"
    assert not list(raw.rglob("*.jsonl")), "closed hour files left after sealing"
    assert not list(raw.rglob("*.orphan")), "recovery orphaned an hour file"
    assert not list(raw.rglob("*.tmp")), "temporary files left after sealing"

    # Every flushed seq is present exactly once, in order.
    seqs = [ev.seq for ev in iter_events(raw, include_all_key=True)]
    assert len(seqs) == len(set(seqs)), "duplicate seq after recovery"
    assert seqs == sorted(seqs)
    present = set(seqs)
    for seq in flushed_seqs:
        assert seq in present, f"flushed seq {seq} missing"

    # One sealed file per (key, day, hour); manifests chain and verify.
    sealed = sorted(raw.rglob("*.jsonl.zst"))
    assert len(sealed) == len({p.relative_to(raw) for p in sealed})
    days = sorted({p.parent.name for p in sealed})
    assert len(days) >= 2, days
    for day in days:
        manifest = build_manifest(raw, manifests, day, clock=clock)
        assert verify_files(store, manifest) == []
        assert verify_coverage(raw, day, manifest) == [], (day, manifest["completeness"])
        # "trim" leaves no lines past a horizon; "keep" may report crash_skips.
        if unflushed == "trim":
            assert manifest["completeness"]["crash_skips"] == []
    assert verify_chain(manifests) == []
