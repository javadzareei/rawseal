"""Exhaustive stop-at-every-step fault injection for a short writer run and one sealing.

A child process wraps every file-changing call (``os.write``, ``os.fsync``,
``os.rename``/``os.replace``, ``os.link``, ``os.unlink``, ``os.mkdir``, ``os.rmdir``,
``os.truncate``) with a counter. For step *k* the child stops with ``os._exit`` the
moment the *k*-th call happens (no cleanup, like SIGKILL), or raises ``OSError``
(ENOSPC) there instead. The parent then reopens the store, seals it and verifies it.

The number of steps is never hardcoded: a calibration run with step 0 counts them,
and the loop runs to whatever that run reports, so a new step in the code is covered
by itself.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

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

SRC = Path(__file__).resolve().parents[1]
DAY = "2026-01-15"
START = day_start_ms(DAY)

STOP_ENV = "RAWSEAL_STEP_STEP"
MODE_ENV = "RAWSEAL_STEP_MODE"  # "stop" | "oserror"

# Writes done through buffered file objects (state/flushed.json, manifests) reach the
# disk through the fsync that follows them, which is counted; os.write is counted
# directly. os.open of a directory for its fsync creates nothing, so it is not a step.
TRACKED = ("write", "fsync", "rename", "replace", "link", "unlink", "mkdir", "rmdir",
           "truncate")

# The child patches os.* before importing rawseal, so every file change of the run
# below passes through the counter.
CHILD = textwrap.dedent(
    """
    import os, sys
    STEP = int(os.environ["%(stop)s"])
    MODE = os.environ["%(mode)s"]
    count = [0]
    real = {n: getattr(os, n) for n in %(tracked)s}

    def _wrap(name, fn):
        def wrapper(*a, **k):
            count[0] += 1
            if STEP and count[0] == STEP:
                if MODE == "stop":
                    sys.stderr.write("step %%d reached: os.%%s\\n" %% (count[0], name))
                    sys.stderr.flush()
                    sys.stdout.write("stopped\\n")
                    sys.stdout.flush()
                    os._exit(9)
                sys.stderr.write("step %%d injected: os.%%s\\n" %% (count[0], name))
                sys.stderr.flush()
                raise OSError(28, "No space left on device")
            return fn(*a, **k)
        return wrapper

    for _n, _f in real.items():
        setattr(os, _n, _wrap(_n, _f))
    # The wrapper replaces os.link, so close_hour_file's
    # ``os.link in os.supports_follow_symlinks`` must see the wrapper too, exactly as
    # it sees the real os.link outside the test.
    os.supports_follow_symlinks.add(os.link)

    from pathlib import Path
    from rawseal import DAY_MS, HOUR_MS, FakeClock, RawWriter, seal_pending
    from rawseal.timeutil import day_start_ms

    store = Path(sys.argv[1])
    phase = sys.argv[2]
    try:
        if phase == "writer":
            clock = FakeClock(day_start_ms("2026-01-15"))
            with RawWriter(store / "raw", store / "state", clock, seq_block=100) as w:
                w.append("telemetry", "s1", {"n": 0})
                w.flush()
                w.append("telemetry", "s2", {"n": 1})
                w.append("control", "c", {"n": 2})
                w.flush()
                clock.advance(HOUR_MS)
                w.append("telemetry", "s1", {"n": 3})
                w.flush()
                w.close_all()
        else:
            report = seal_pending(
                store / "raw", level=3, window_log=20,
                clock=FakeClock(day_start_ms("2026-01-15") + 2 * DAY_MS),
            )
            if report.errors:
                for err in report.errors:
                    sys.stderr.write("reported: %%s\\n" %% (err,))
                sys.stderr.flush()
                sys.exit(3)
    except OSError as exc:
        sys.stderr.write("reported: %%s: %%s\\n" %% (type(exc).__name__, exc))
        sys.stderr.flush()
        sys.exit(3)
    print("done %%d" %% count[0])
    """
) % {"stop": STOP_ENV, "mode": MODE_ENV, "tracked": repr(TRACKED)}


def _run_child(store: Path, phase: str, step: int, mode: str) -> subprocess.CompletedProcess[bytes]:
    env = dict(os.environ)
    env[STOP_ENV] = str(step)
    env[MODE_ENV] = mode
    env["PYTHONPATH"] = os.pathsep.join(p for p in (str(SRC), env.get("PYTHONPATH", "")) if p)
    return subprocess.run(
        [sys.executable, "-c", textwrap.dedent(CHILD), str(store), phase],
        env=env, capture_output=True, timeout=120,
    )


def _child_count(run: subprocess.CompletedProcess[bytes]) -> int:
    """The child prints 'done <steps>' when it is not stopped; return the count."""
    assert run.returncode == 0, run.stderr.decode()[-800:]
    last = run.stdout.decode().strip().splitlines()[-1]
    assert last.startswith("done "), last
    return int(last.split()[1])


def _flushed_seq(store: Path) -> int | None:
    marker = store / "state" / "flushed.json"
    if not marker.exists():
        return None
    return int(json.loads(marker.read_text(encoding="utf-8"))["seq"])


def _reopen_seal_and_verify(store: Path, expect_payloads: list[int] | None) -> None:
    """Reopen (recover), seal everything, and verify the result strictly."""
    raw, state = store / "raw", store / "state"
    clock = FakeClock(START + 3 * DAY_MS)
    with RawWriter(raw, state, clock, streams=["telemetry", "control"]) as w:
        w.close_all()
    report = seal_pending(raw, level=3, window_log=20, clock=clock)
    assert not report.errors, report.errors
    assert not list(raw.rglob("*.jsonl.part")), "open hour file left after recovery"
    assert not list(raw.rglob("*.jsonl")), "closed hour file left after sealing"
    assert not list(raw.rglob("*.tmp")), "temporary file left behind"
    assert not list(raw.rglob("*.orphan")), "recovery orphaned an hour file"

    # Every record reported as flushed is there, exactly once, in order.
    seqs = [ev.seq for ev in iter_events(raw, include_all_key=True)]
    assert seqs == sorted(set(seqs)), f"duplicate or out-of-order seq: {seqs}"
    flushed = _flushed_seq(store)
    if flushed is not None:
        assert flushed in seqs, f"flushed seq {flushed} missing after recovery"

    # No closed hour is lost or doubled: one sealed file per (day, hour).
    sealed = sorted(raw.rglob("*.jsonl.zst"))
    # A stop before the first step left nothing behind at all; verify the rest only
    # when something was written.
    if not sealed and not seqs and _flushed_seq(store) is None:
        return
    assert sealed, "nothing was sealed"
    if expect_payloads is not None:
        payloads = [ev.payload["n"] for ev in iter_events(raw)]
        assert payloads == expect_payloads, payloads

    manifests = store / "manifests"
    for day in sorted({p.parent.name for p in sealed}):
        man = build_manifest(raw, manifests, day, clock=clock)
        assert verify_files(store, man) == []
        assert verify_coverage(raw, day, man) == [], (day, man["completeness"])
    assert verify_chain(manifests) == []

    # The whole chain verifies through the command line too.
    run = subprocess.run(
        [sys.executable, "-m", "rawseal", "verify", "--strict", "--store", str(store)],
        capture_output=True, timeout=60,
    )
    assert run.returncode == 0, run.stderr.decode()


WRITER_PAYLOADS = [0, 1, 2, 3]


def _loop(phase: str, mode: str, expect_payloads: list[int] | None,
          tmp_path_factory: pytest.TempPathFactory) -> None:
    """Stop or fail at step 1, 2, ... to the last step; recover after each."""
    root = tmp_path_factory.mktemp(f"stepcrash-{phase}-{mode}")
    base = root / "base"
    base.mkdir()
    # A full, clean writer run calibrates the writer loop; for the sealer phase it is
    # also the input the sealer works on.
    writer_total = _child_count(_run_child(base, "writer", 0, "stop"))

    if phase == "writer":
        total = writer_total
    else:
        scratch = root / "calibrate-seal"
        shutil.copytree(base, scratch)
        total = _child_count(_run_child(scratch, "sealer", 0, "stop"))

    assert total > 0, f"no steps counted for phase {phase}"
    for step in range(1, total + 1):
        store = root / f"step-{step}"
        if phase == "writer":
            store.mkdir()  # the writer child starts from an empty store
        else:
            shutil.copytree(base, store)  # every sealing starts from the same store
        run = _run_child(store, phase, step, mode)
        if mode == "stop":
            assert run.returncode == 9, (step, run.returncode, run.stderr.decode()[-400:])
            assert "stopped" in run.stdout.decode()
        else:
            # The child reports every injected failure itself: it exits 3 and names the
            # failing call and "No space left on device". The one exception is an
            # injected os.mkdir for a folder that is there already:
            # Path.mkdir(exist_ok=True) ignores the error, so the step finishes with 0
            # and no error is ever reported.
            err = run.stderr.decode()
            if run.returncode == 0:
                assert "injected: os.mkdir" in err, (step, err[-400:])
            else:
                assert run.returncode == 3, (step, run.returncode, err[-400:])
                assert "No space left on device" in err, err[-400:]
        _reopen_seal_and_verify(store, expect_payloads)


@pytest.mark.parametrize("phase", ["writer", "sealer"])
def test_stop_at_every_step_then_recover_and_verify(
    tmp_path_factory: pytest.TempPathFactory, phase: str,
) -> None:
    # Only the sealer phase starts from a complete store; the writer phase may have
    # stopped before some events were ever written, so their payload set is not asserted.
    _loop(phase, "stop", WRITER_PAYLOADS if phase == "sealer" else None, tmp_path_factory)


@pytest.mark.parametrize("phase", ["writer", "sealer"])
def test_oserror_at_every_step_then_recover(
    tmp_path_factory: pytest.TempPathFactory, phase: str,
) -> None:
    _loop(phase, "oserror", WRITER_PAYLOADS if phase == "sealer" else None, tmp_path_factory)
