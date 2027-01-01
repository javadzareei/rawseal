"""Regression tests for recording, sealing, replay, and the command line."""

from __future__ import annotations

import asyncio
import errno
import json
import os
import subprocess
import sys
import threading
from pathlib import Path
from typing import Any

import pytest

import rawseal.writer as writer_module
from rawseal import (
    ALL,
    DAY_MS,
    HOUR_MS,
    FakeClock,
    RawEvent,
    RawFileId,
    RawWriter,
    SealError,
    TailReader,
    build_manifest,
    control_payload,
    decode,
    encode,
    iter_events,
    list_files,
    load_manifest,
    lock_files,
    manifest_days,
    manifest_path,
    oldest_pending_age_ms,
    read_marker,
    recover_parts,
    seal_file,
    seal_pending,
    seq_t,
    verify_chain,
    verify_entries,
    verify_files,
)
from rawseal.cli import main as cli_main
from rawseal.fsutil import atomic_write_bytes, sha256_file
from rawseal.paths import CLOSED, SEAL_META, SEALED
from rawseal.record import DamagedFile
from rawseal.sealer import run_forever
from rawseal.timeutil import day_start_ms
from rawseal.writer import _last_line, close_hour_file
from rawseal.zst import seal_compressor

REPO_ROOT = Path(__file__).resolve().parents[1]
T0 = day_start_ms("2026-01-15")


def _run_cmd(args: list[str], cwd: Path = REPO_ROOT) -> subprocess.CompletedProcess[str]:
    return subprocess.run(args, cwd=cwd, capture_output=True, text=True, check=False)


# ---------------------------------------------------------------------------
# Concurrent seal_pending() races & sealed-file verification before unlink
# ---------------------------------------------------------------------------


def test_concurrent_sealer_subprocesses_and_sealed_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two concurrent sealer subprocesses serialize via raw/.sealer.lock without data loss."""
    store = tmp_path / "store"
    raw_dir, state_dir = store / "raw", store / "state"
    clk = FakeClock(T0)
    with RawWriter(raw_dir, state_dir, clock=clk, seq_block=100) as w:
        for h in range(3):
            w.append("telemetry", "s1", {"h": h, "pad": "x" * 2048})
            clk.advance(HOUR_MS)
        w.close_all()

    # Subprocess 1 acquires raw/.sealer.lock inside seal_pending(), pauses on stdin after
    # printing READY so subprocess 2 runs deterministically while lock is held (no sleeps).
    holder_code = (
        "import sys\n"
        "from pathlib import Path\n"
        "import rawseal.sealer as sealer\n"
        "orig = sealer.seal_file\n"
        "signaled = False\n"
        "def hooked(*a, **kw):\n"
        "    global signaled\n"
        "    if not signaled:\n"
        "        signaled = True\n"
        "        sys.stdout.write('READY\\n')\n"
        "        sys.stdout.flush()\n"
        "        sys.stdin.readline()\n"
        "    return orig(*a, **kw)\n"
        "sealer.seal_file = hooked\n"
        "rep = sealer.seal_pending(Path(sys.argv[1]), level=3, window_log=20)\n"
        "assert not rep.errors, rep.errors\n"
        "assert len(rep.sealed) == 3, rep.sealed\n"
    )
    p1 = subprocess.Popen(
        [sys.executable, "-c", holder_code, str(raw_dir)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert p1.stdout is not None and p1.stdin is not None
        ready = p1.stdout.readline().strip()
        assert ready == "READY", p1.stderr.read() if p1.stderr else ""

        # While p1 holds raw/.sealer.lock, a second rawseal seal subprocess must fail cleanly
        # with InstanceLocked and must NOT delete p1's temp/closed/sealed files.
        p2 = _run_cmd(
            [
                sys.executable,
                "-m",
                "rawseal",
                "seal",
                "--store",
                str(store),
                "--level",
                "3",
                "--window-log",
                "20",
            ]
        )
        assert p2.returncode == 1
        assert "another process holds" in p2.stderr
        assert ".sealer.lock" in p2.stderr

        # Release p1 to finish sealing all 3 hours cleanly.
        p1.stdin.write("GO\n")
        p1.stdin.flush()
        out1, err1 = p1.communicate(timeout=30)
        assert p1.returncode == 0, out1 + err1
    finally:
        if p1.poll() is None:
            p1.kill()
            p1.wait()

    # All 3 hours sealed with metadata and zero data loss.
    sealed_files = list_files(raw_dir, states=(SEALED,))
    meta_files = list_files(raw_dir, states=(SEAL_META,))
    closed_files = list_files(raw_dir, states=(CLOSED,))
    assert len(sealed_files) == 3
    assert len(meta_files) == 3
    assert len(closed_files) == 0
    assert [e.payload["h"] for e in iter_events(raw_dir)] == [0, 1, 2]

    # Also verify seal_file() refuses to unlink closed if sealed is tampered with before unlink.
    raw2, state2 = tmp_path / "raw2", tmp_path / "state2"
    clk2 = FakeClock(T0)
    with RawWriter(raw2, state2, clock=clk2, seq_block=100) as w2:
        w2.append("telemetry", "s1", {"n": 1})
        w2.close_all()
    fid = RawFileId("2026-01-15", "00", "telemetry", "s1")
    orig_lock = lock_files

    def tamper_during_lock(f: RawFileId, rd: Path, ow: Any) -> None:
        orig_lock(f, rd, ow)
        f.sealed_path(rd).unlink()

    monkeypatch.setattr("rawseal.sealer.lock_files", tamper_during_lock)
    with pytest.raises(SealError, match="sealed file missing"):
        seal_file(raw2, fid, level=3, window_log=20, clock=clk2)
    # Closed file must still be preserved because sealed disappeared.
    assert fid.closed_path(raw2).exists()


# ---------------------------------------------------------------------------
# RawWriter refuses to overwrite existing closed or sealed hour
# ---------------------------------------------------------------------------


def test_writer_refuses_to_overwrite_closed_or_sealed_hour(tmp_path: Path) -> None:
    """Writing to an already-closed or sealed hour raises FileExistsError without data loss."""
    raw_dir, state_dir = tmp_path / "raw", tmp_path / "state"
    clk = FakeClock(T0)
    with RawWriter(raw_dir, state_dir, clock=clk, seq_block=100) as w:
        w.append("telemetry", "s1", {"batch": 1, "i": 1})
        w.append("telemetry", "s1", {"batch": 1, "i": 2})
        w.close_all()

    clk.advance(60_000)  # still in hour 00
    with RawWriter(raw_dir, state_dir, clock=clk, seq_block=100) as w2, pytest.raises(
        FileExistsError
    ):
        w2.append("telemetry", "s1", {"batch": 2})

    # Earlier batch 1 events must still be completely intact.
    evs = list(iter_events(raw_dir))
    assert [(e.seq, e.payload) for e in evs] == [
        (1, {"batch": 1, "i": 1}),
        (2, {"batch": 1, "i": 2}),
    ]

    # Also verify close_hour_file() itself refuses to overwrite an existing closed file.
    fid = RawFileId("2026-01-15", "00", "telemetry", "s1")
    fake_part = fid.part_path(raw_dir)
    fake_part.write_bytes(b'{"seq":99,"t":1}\n')
    with pytest.raises(FileExistsError):
        close_hour_file(fake_part, fid.closed_path(raw_dir))
    assert len(list(iter_events(raw_dir))) == 2
    fake_part.unlink()

    # Seal hour 00 and confirm writer also refuses writing into a sealed hour.
    rep = seal_pending(raw_dir, level=3, window_log=20, clock=clk)
    assert not rep.errors and len(rep.sealed) == 1
    with RawWriter(raw_dir, state_dir, clock=clk, seq_block=100) as w3, pytest.raises(
        FileExistsError
    ):
        w3.append("telemetry", "s1", {"batch": 3})


# ---------------------------------------------------------------------------
# Closed RawWriter raises ValueError; writer lock enforced across subprocesses
# ---------------------------------------------------------------------------


def test_closed_writer_rejected_and_subprocess_lock_enforced(tmp_path: Path) -> None:
    """Operations on a closed RawWriter fail; two writer subprocesses serialize via writer.lock."""
    raw_dir, state_dir = tmp_path / "raw", tmp_path / "state"
    clk = FakeClock(T0)
    w1 = RawWriter(raw_dir, state_dir, clock=clk, seq_block=100)
    w1.append("telemetry", "s1", {"n": 1})
    w1.close()
    w1.close()  # idempotent

    with RawWriter(raw_dir, state_dir, clock=clk, seq_block=100) as w2:
        w2.append("telemetry", "s1", {"n": 2})
        w2.flush()

        with pytest.raises(ValueError, match="writer is closed"):
            w1.append("telemetry", "s1", {"n": 999})
        with pytest.raises(ValueError, match="writer is closed"):
            w1.flush()
        with pytest.raises(ValueError, match="writer is closed"):
            asyncio.run(w1.flush_async())
        with pytest.raises(ValueError, match="writer is closed"):
            w1.close_all()

    assert [(e.seq, e.payload) for e in iter_events(raw_dir)] == [
        (1, {"n": 1}),
        (101, {"n": 2}),
    ]
    assert read_marker(state_dir / "flushed.json")["seq"] == 101

    # Subprocess lock verification (synchronized via pipe, no sleeps).
    holder = (
        "import sys\n"
        "from pathlib import Path\n"
        "from rawseal import RawWriter, FakeClock\n"
        "from rawseal.timeutil import day_start_ms\n"
        "with RawWriter(Path(sys.argv[1]), Path(sys.argv[2]), clock=FakeClock(day_start_ms('2026-01-15'))):\n"
        "    sys.stdout.write('LOCKED\\n')\n"
        "    sys.stdout.flush()\n"
        "    sys.stdin.readline()\n"
    )
    contender = (
        "import sys\n"
        "from pathlib import Path\n"
        "from rawseal import RawWriter, InstanceLocked, FakeClock\n"
        "from rawseal.timeutil import day_start_ms\n"
        "clk = FakeClock(day_start_ms('2026-01-15'))\n"
        "try:\n"
        "    with RawWriter(Path(sys.argv[1]), Path(sys.argv[2]), clock=clk):\n"
        "        sys.exit(10)\n"
        "except InstanceLocked:\n"
        "    sys.exit(0)\n"
    )
    p1 = subprocess.Popen(
        [sys.executable, "-c", holder, str(raw_dir), str(state_dir)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert p1.stdout is not None and p1.stdin is not None
        assert p1.stdout.readline().strip() == "LOCKED"
        p2 = _run_cmd([sys.executable, "-c", contender, str(raw_dir), str(state_dir)])
        assert p2.returncode == 0, p2.stdout + p2.stderr
        p1.stdin.write("DONE\n")
        p1.stdin.flush()
        p1.communicate(timeout=15)
        assert p1.returncode == 0
    finally:
        if p1.poll() is None:
            p1.kill()
            p1.wait()


# ---------------------------------------------------------------------------
# Concurrent flush() / flush_async() and hour rollover preserve order
# ---------------------------------------------------------------------------


def test_concurrent_flush_and_rollover_preserve_order(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Overlapping flushes serialize under _flush_lock; seq order and horizon stay monotonic."""
    raw_dir, state_dir = tmp_path / "raw", tmp_path / "state"
    clk = FakeClock(T0)
    entered_fsync = threading.Event()
    release_fsync = threading.Event()
    orig_fsync = writer_module.full_fsync
    pause_once = [True]

    def slow_first_fsync(fd: int) -> None:
        if pause_once[0]:
            pause_once[0] = False
            entered_fsync.set()
            release_fsync.wait(timeout=10)
        orig_fsync(fd)

    with RawWriter(raw_dir, state_dir, clock=clk, seq_block=100) as w:
        w.append("telemetry", "s1", {"n": 1})
        # Patch the writer's sync helper, not os.fsync: on macOS it uses F_FULLFSYNC.
        monkeypatch.setattr(writer_module, "full_fsync", slow_first_fsync)

        errors: list[BaseException] = []

        def flush_a() -> None:
            try:
                w.flush()
            except BaseException as exc:  # pragma: no cover
                errors.append(exc)

        t_a = threading.Thread(target=flush_a)
        t_a.start()
        assert entered_fsync.wait(timeout=10)

        # While Flush A is mid-I/O, append seq=2 and advance across an hour boundary, then
        # launch Flush B concurrently. Flush B must wait on _flush_lock BEFORE _take().
        w.append("telemetry", "s1", {"n": 2})
        clk.advance(HOUR_MS)
        w.append("telemetry", "s1", {"n": 3})

        def flush_b() -> None:
            try:
                w.flush()
            except BaseException as exc:  # pragma: no cover
                errors.append(exc)

        t_b = threading.Thread(target=flush_b)
        t_b.start()

        release_fsync.set()
        t_a.join(timeout=10)
        t_b.join(timeout=10)
        assert not errors, errors

        # Verify strict seq order and no horizon regression.
        evs = list(iter_events(raw_dir))
        assert [(e.seq, e.payload) for e in evs] == [(1, {"n": 1}), (2, {"n": 2}), (3, {"n": 3})]
        assert read_marker(state_dir / "flushed.json")["seq"] == 3

        # Direct _write() with an older marker must never regress flushed.json.
        w._write([], (1, T0))
        assert read_marker(state_dir / "flushed.json")["seq"] == 3


# ---------------------------------------------------------------------------
# TailReader._discover() scans existing directories, not 20k+ days since 1970
# ---------------------------------------------------------------------------


def test_tail_reader_discover_does_not_scan_since_1970(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """TailReader(start_ms=0) uses O(existing dirs) os.scandir calls, even when no filter matches."""
    raw_dir, state_dir = tmp_path / "raw", tmp_path / "state"
    clk = FakeClock(T0)
    with RawWriter(raw_dir, state_dir, clock=clk, seq_block=1_000) as w:
        for k in range(5):
            w.append("telemetry", f"sensor-{k}", {"k": k})
        w.flush()

    scandir_count = 0
    orig_scandir = os.scandir

    def counting_scandir(path: Any = ".") -> Any:
        nonlocal scandir_count
        scandir_count += 1
        return orig_scandir(path)

    monkeypatch.setattr(os, "scandir", counting_scandir)

    with TailReader(raw_dir, state_dir, start_ms=0, streams=["telemetry"]) as tail:
        evs = tail.poll(max_events=10)
        assert len(evs) == 5
        assert scandir_count < 50, f"too many os.scandir calls: {scandir_count}"

    # Unmatched key filter must also avoid scanning 20,000+ calendar dates.
    scandir_count = 0
    with TailReader(
        raw_dir, state_dir, start_ms=0, streams=["telemetry"], keys=["nonexistent"]
    ) as tail_none:
        assert tail_none.poll(max_events=10) == []
        assert scandir_count < 20, f"too many os.scandir calls on unmatched filter: {scandir_count}"


# ---------------------------------------------------------------------------
# Path traversal blocked in manifest_path(), load_manifest(), verify_entries()
# ---------------------------------------------------------------------------


def test_manifest_and_verify_reject_path_traversal(tmp_path: Path) -> None:
    """Day traversal and manifest entry path escapes are rejected."""
    store = tmp_path / "store"
    man_dir = store / "manifests"
    man_dir.mkdir(parents=True)
    outside = tmp_path / "secret.json"
    outside.write_text('{"files": []}\n', encoding="utf-8")

    with pytest.raises(ValueError):
        manifest_path(man_dir, "../../secret")
    with pytest.raises(ValueError):
        load_manifest(man_dir, "../../secret")

    sha, size = sha256_file(outside)
    abs_probs = verify_entries(store, [{"path": str(outside), "sha256": sha, "bytes": size}])
    assert abs_probs and any("unsafe path" in p for p in abs_probs)

    rel_probs = verify_entries(store, [{"path": "../secret.json", "sha256": sha, "bytes": size}])
    assert rel_probs and any("unsafe path" in p for p in rel_probs)

    # Symlink inside store pointing outside must also be rejected.
    escape_link = store / "escape.zst"
    escape_link.symlink_to(outside)
    sym_probs = verify_entries(store, [{"path": "escape.zst", "sha256": sha, "bytes": size}])
    assert sym_probs and any("unsafe path" in p for p in sym_probs)

    # Also test seal_meta traversal.
    inside = store / "ok.zst"
    inside.write_bytes(b"ok")
    in_sha, in_size = sha256_file(inside)
    meta_probs = verify_entries(
        store,
        [
            {
                "path": "ok.zst",
                "sha256": in_sha,
                "bytes": in_size,
                "seal_meta": "../secret.json",
                "seal_meta_sha256": sha,
            }
        ],
    )
    assert meta_probs and any("unsafe path" in p for p in meta_probs)

def test_verify_entries_refuses_a_symlinked_archive_file(tmp_path: Path) -> None:
    """A sealed file replaced by a link is refused, wherever the link points.

    A link to a file with the same bytes inside the store must not pass:
    verify hashes the entry as it stands, and a symlinked archive file is
    refused (docs/DESIGN.md). A link outside the store is an unsafe path.
    """
    store = tmp_path / "store"
    store.mkdir(parents=True)
    inside = store / "real.zst"
    inside.write_bytes(b"sealed bytes")
    sha, size = sha256_file(inside)

    inside_link = store / "linked.zst"
    inside_link.symlink_to(inside)
    probs = verify_entries(store, [{"path": "linked.zst", "sha256": sha, "bytes": size}])
    assert probs and any("symlink" in p for p in probs)

    outside = tmp_path / "outside.zst"
    outside.write_bytes(b"sealed bytes")
    outside_link = store / "escape.zst"
    outside_link.symlink_to(outside)
    probs = verify_entries(store, [{"path": "escape.zst", "sha256": sha, "bytes": size}])
    assert probs and any("unsafe path" in p for p in probs)

    # The real file itself still verifies clean.
    assert verify_entries(store, [{"path": "real.zst", "sha256": sha, "bytes": size}]) == []


@pytest.mark.parametrize("target", ["inside", "outside", "fifo"])
@pytest.mark.parametrize("options", [[], ["--dry-run"], ["--provisional"], ["--dry-run", "--provisional"]])
def test_every_manifest_mode_refuses_a_replaced_earlier_manifest(
    tmp_path: Path, options: list[str], target: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """A dry run must not say yes where the final build says no."""
    start = day_start_ms("2026-01-15")
    raw, manifests = tmp_path / "raw", tmp_path / "manifests"
    with RawWriter(raw, tmp_path / "state", FakeClock(start)) as writer:
        writer.append("telemetry", "s1", {"n": 1})
        writer.clock.advance(DAY_MS)
        writer.append("telemetry", "s1", {"n": 2})
        writer.close_all()
    clock = FakeClock(start + 3 * DAY_MS)
    assert not seal_pending(raw, clock=clock).errors
    build_manifest(raw, manifests, "2026-01-15", clock=clock)

    command = ["manifest", "--store", str(tmp_path), "--day", "2026-01-16", *options]
    earlier = manifests / "2026-01-15.json"
    if target == "fifo":
        earlier.unlink()
        os.mkfifo(earlier)
        message = f"error: [Errno {errno.EINVAL}] not a regular file: {earlier}"
    else:
        copy = (manifests if target == "inside" else tmp_path) / "copy.json"
        earlier.rename(copy)
        earlier.symlink_to(copy)
        message = f"error: [Errno {errno.ELOOP}] refusing to follow a symlink: {earlier}"
    assert cli_main(command) == 1
    assert message in capsys.readouterr().err
    assert sorted(path.name for path in manifests.glob("2026-01-16*")) == []

    if target != "fifo":  # with the real file back, the same command works
        os.replace(copy, earlier)
        assert cli_main(command) == 0, capsys.readouterr().err


# ---------------------------------------------------------------------------
# Corrupt JSON rejected by sealer, build_manifest, and strict seq_t
# ---------------------------------------------------------------------------


def test_corrupt_json_rejected_by_sealer_manifest_and_strict_seq_t(tmp_path: Path) -> None:
    """Corrupt JSON lines cannot be sealed or certified complete=True; seq_t rejects _ and +."""
    # Strict seq_t integer scanning rejects Python-only numeric syntax.
    with pytest.raises(ValueError):
        seq_t(b'{"seq":1_000,"t":1768435200000,"payload":1}')
    with pytest.raises(ValueError):
        seq_t(b'{"seq":+1,"t":1768435200000,"payload":1}')

    raw_dir = tmp_path / "raw"
    fid = RawFileId("2026-01-15", "00", "telemetry", "s1")
    fid.dir(raw_dir).mkdir(parents=True)
    corrupt_line = b'{"seq":1,"t":1768435200000,"stream":"telemetry","key":"s1","payload":CORRUPT_NOT_JSON}\n'
    fid.closed_path(raw_dir).write_bytes(corrupt_line)

    # Sealer must reject the corrupt JSON line with an error and NOT produce 00.jsonl.zst.
    rep = seal_pending(raw_dir, level=3, window_log=20, clock=FakeClock(T0))
    assert rep.errors and not rep.sealed
    assert not fid.sealed_path(raw_dir).exists()

    # Even if a pre-existing corrupt .jsonl.zst + matching seal.json are on disk,
    # build_manifest() must flag invalid JSON and return complete=False.
    raw2, man2 = tmp_path / "raw2", tmp_path / "man2"
    fid.dir(raw2).mkdir(parents=True)
    zst_bytes = seal_compressor(3, 20).compress(corrupt_line)
    fid.sealed_path(raw2).write_bytes(zst_bytes)
    zst_sha, zst_len = sha256_file(fid.sealed_path(raw2))
    import hashlib

    meta = {
        "file": "00.jsonl.zst",
        "stream": "telemetry",
        "key": "s1",
        "day": "2026-01-15",
        "hour": "00",
        "lines": 1,
        "content_bytes": len(corrupt_line),
        "content_sha256": hashlib.sha256(corrupt_line).hexdigest(),
        "zst_bytes": zst_len,
        "zst_sha256": zst_sha,
        "first_seq": 1,
        "last_seq": 1,
        "first_t": T0,
        "last_t": T0,
        "level": 3,
        "window_log": 20,
        "cpu_s": 0.0,
        "wall_s": 0.0,
        "sealed_at": T0,
        "sealer": "0.1.0",
    }
    fid.seal_meta_path(raw2).write_text(json.dumps(meta) + "\n", encoding="utf-8")
    m = build_manifest(raw2, man2, "2026-01-15", clock=FakeClock(T0 + DAY_MS), write=False)
    assert m["completeness"]["complete"] is False
    assert any("invalid JSON record" in p for p in m["completeness"]["problems"])


# ---------------------------------------------------------------------------
# Failed append() does not leak seq or poison t_floor
# ---------------------------------------------------------------------------


def test_failed_append_does_not_leak_seq_or_poison_t_floor(tmp_path: Path) -> None:
    """Non-JSON payload does not leak seq; out-of-range t does not poison t_floor or break close()."""
    raw_dir, state_dir = tmp_path / "raw", tmp_path / "state"
    clk = FakeClock(T0)
    with RawWriter(raw_dir, state_dir, clock=clk, seq_block=100) as w:
        e1 = w.append("telemetry", "s1", {"ok": 1})
        assert e1.seq == 1

        with pytest.raises(ValueError):
            w.append("telemetry", "s1", {"bad": float("nan")})

        e2 = w.append("telemetry", "s1", {"ok": 2})
        assert e2.seq == 2  # no gap leaked

        with pytest.raises((OverflowError, OSError, ValueError)):
            w.append("telemetry", "s1", {"ok": 3}, t=10**20)
        assert w.t_floor == T0  # not poisoned

        e3 = w.append("telemetry", "s1", {"ok": 4})
        assert e3.seq == 3
    # Context exit close() succeeded and released writer.lock.
    with RawWriter(raw_dir, state_dir, clock=clk, seq_block=100):
        pass
    assert [e.seq for e in iter_events(raw_dir)] == [1, 2, 3]


# ---------------------------------------------------------------------------
# atomic_write_bytes succeeds even if stale read-only .tmp exists
# ---------------------------------------------------------------------------


def test_atomic_write_succeeds_with_stale_readonly_tmp(tmp_path: Path) -> None:
    """A leftover read-only `<name>.tmp` does not wedge atomic_write_bytes()."""
    target = tmp_path / "2026-01-15.json"
    stale_tmp = target.with_name(target.name + ".tmp")
    stale_tmp.write_bytes(b"partial")
    os.chmod(stale_tmp, 0o444)

    atomic_write_bytes(target, b'{"ok":true}\n', mode=0o444)
    assert target.read_bytes() == b'{"ok":true}\n'


# ---------------------------------------------------------------------------
# RawWriter.__init__ releases writer.lock when post-lock setup fails
# ---------------------------------------------------------------------------


def test_writer_init_failure_releases_lock(tmp_path: Path) -> None:
    """If RawWriter.__init__ raises after locking, writer.lock is released immediately."""
    raw_dir, state_dir = tmp_path / "raw", tmp_path / "state"
    state_dir.mkdir(parents=True)
    (state_dir / "seq_hwm").write_text("not-a-number\n", encoding="utf-8")

    try:
        RawWriter(raw_dir, state_dir, clock=FakeClock(T0))
        pytest.fail("expected ValueError on corrupt seq_hwm")
    except ValueError as exc:
        assert isinstance(exc, DamagedFile)
        assert str(state_dir / "seq_hwm") in str(exc)
        # Retry inside the except handler while exception frame is still alive.
        (state_dir / "seq_hwm").write_text("100\n", encoding="utf-8")
        with RawWriter(raw_dir, state_dir, clock=FakeClock(T0)) as w:
            ev = w.append("telemetry", "s1", {"recovered": True})
            assert ev.seq == 100


# ---------------------------------------------------------------------------
# Unpadded dates and non-date manifest files rejected/ignored
# ---------------------------------------------------------------------------


def test_unpadded_and_non_date_manifest_days_rejected(tmp_path: Path) -> None:
    """build_manifest/day_start_ms reject unpadded dates; manifest_days ignores non-dates."""
    raw_dir, man_dir = tmp_path / "raw", tmp_path / "manifests"
    man_dir.mkdir(parents=True)
    (man_dir / "abcd-ef-gh.json").write_text("[]\n", encoding="utf-8")
    (man_dir / "2025-02-30.json").write_text("{}\n", encoding="utf-8")

    with pytest.raises(ValueError):
        day_start_ms("2026-1-5")
    with pytest.raises(ValueError):
        build_manifest(raw_dir, man_dir, "2026-1-5", clock=FakeClock(T0), write=True)
    assert manifest_days(man_dir) == []


# ---------------------------------------------------------------------------
# Manifest rejects backfilling, empty required_streams, and filtered writes
# ---------------------------------------------------------------------------


def test_manifest_rejects_backfill_empty_required_and_filtered_write(tmp_path: Path) -> None:
    """Backfilling earlier day, empty day with required_streams, and filtered write are caught."""
    raw_dir, state_dir, man_dir = tmp_path / "raw", tmp_path / "state", tmp_path / "manifests"
    clk = FakeClock(T0)
    with RawWriter(raw_dir, state_dir, clock=clk, seq_block=100) as w:
        w.append("telemetry", "s1", {"d": 15})
        clk.t = T0 + DAY_MS
        w.append("telemetry", "s1", {"d": 16})
        w.close_all()
    rep = seal_pending(raw_dir, level=3, window_log=20, clock=clk)
    assert not rep.errors

    # (a) Write day 16 first -> attempting to backfill day 15 must raise ValueError.
    build_manifest(raw_dir, man_dir, "2026-01-16", clock=FakeClock(T0 + 2 * DAY_MS), write=True)
    with pytest.raises(ValueError, match="later manifest 2026-01-16 already exists"):
        build_manifest(raw_dir, man_dir, "2026-01-15", clock=clk, write=True)
    assert verify_chain(man_dir) == []

    # (b) Empty day with required_streams must be marked incomplete.
    m_empty = build_manifest(
        raw_dir,
        man_dir,
        "2026-01-20",
        clock=FakeClock(T0 + 6 * DAY_MS),
        write=False,
        required_streams=["control"],
    )
    assert m_empty["completeness"]["complete"] is False
    assert any("no sealed files found" in p for p in m_empty["completeness"]["problems"])

    # (c) Filtered manifest write must be refused when write=True.
    with pytest.raises(ValueError, match="streams filter"):
        build_manifest(raw_dir, man_dir, "2026-01-20", clock=clk, write=True, streams=["telemetry"])


# ---------------------------------------------------------------------------
# verify_chain() and build_manifest() handle corrupt JSON/sidecars and prefix truncation
# ---------------------------------------------------------------------------


def test_manifest_and_verify_chain_handle_corruption_and_prefix_truncation(
    tmp_path: Path,
) -> None:
    """Non-dict manifests, binary sidecars, corrupt prev/seal.json, and head truncation handled."""
    raw_dir, state_dir, man_dir = tmp_path / "raw", tmp_path / "state", tmp_path / "manifests"
    clk = FakeClock(T0)
    with RawWriter(raw_dir, state_dir, clock=clk, seq_block=100) as w:
        w.append("control", ALL, control_payload("writer_start"))
        w.append("telemetry", "s1", {"d": 15})
        clk.t = T0 + DAY_MS
        w.append("telemetry", "s1", {"d": 16})
        w.close_all()
    assert not seal_pending(raw_dir, level=3, window_log=20, clock=clk).errors
    build_manifest(raw_dir, man_dir, "2026-01-15", clock=clk, write=True)
    build_manifest(raw_dir, man_dir, "2026-01-16", clock=FakeClock(T0 + 2 * DAY_MS), write=True)

    # (b) Delete earliest manifest -> prefix truncation must be detected by default.
    manifest_path(man_dir, "2026-01-15").unlink()
    manifest_path(man_dir, "2026-01-15").with_name("2026-01-15.json.sha256").unlink()
    probs = verify_chain(man_dir)
    assert any("missing previous manifest" in p for p in probs)
    assert verify_chain(man_dir, allow_truncated_head=True) == []

    # (a) Non-dict manifest JSON and non-UTF-8 sidecar must return problems, not crash.
    (man_dir / "2026-01-17.json").write_text("[]\n", encoding="utf-8")
    (man_dir / "2026-01-17.json.sha256").write_bytes(b"\xff\xfe\xfd")
    probs2 = verify_chain(man_dir)
    assert any("unreadable" in p for p in probs2)
    assert any("must be an object" in p for p in probs2)

    # (c) Corrupt previous manifest and non-dict seal.json must not crash build_manifest().
    raw2, man2 = tmp_path / "raw2", tmp_path / "man2"
    state2 = tmp_path / "state2"
    with RawWriter(raw2, state2, clock=FakeClock(T0), seq_block=100) as w2:
        w2.append("telemetry", "s1", {"n": 1})
        w2.close_all()
    seal_pending(raw2, level=3, window_log=20, clock=FakeClock(T0))
    man2.mkdir(parents=True)
    (man2 / "2026-01-14.json").write_text("{corrupt", encoding="utf-8")
    fid = RawFileId("2026-01-15", "00", "telemetry", "s1")
    meta_p = fid.seal_meta_path(raw2)
    os.chmod(meta_p, 0o644)
    meta_p.write_text("[1]\n", encoding="utf-8")
    m = build_manifest(raw2, man2, "2026-01-15", clock=FakeClock(T0 + DAY_MS), write=False)
    assert m["completeness"]["complete"] is False
    assert any("previous manifest" in p for p in m["completeness"]["problems"])
    assert any("seal.json must be a JSON object" in p for p in m["completeness"]["problems"])


# ---------------------------------------------------------------------------
# build_manifest() cross-checks seal.json against decompressed content
# ---------------------------------------------------------------------------


def test_manifest_crosschecks_seal_json_against_content(tmp_path: Path) -> None:
    """Forged first_seq or content_sha256 in seal.json is caught during build_manifest()."""
    raw_dir, state_dir, man_dir = tmp_path / "raw", tmp_path / "state", tmp_path / "manifests"
    clk = FakeClock(T0)
    with RawWriter(raw_dir, state_dir, clock=clk, seq_block=100) as w:
        w.append("telemetry", "s1", {"v": 1})
        w.close_all()
    seal_pending(raw_dir, level=3, window_log=20, clock=clk)

    fid = RawFileId("2026-01-15", "00", "telemetry", "s1")
    meta_p = fid.seal_meta_path(raw_dir)
    meta = json.loads(meta_p.read_text(encoding="utf-8"))
    meta["first_seq"] = 999999
    meta["content_sha256"] = "0" * 64
    os.chmod(meta_p, 0o644)
    meta_p.write_text(json.dumps(meta) + "\n", encoding="utf-8")

    m = build_manifest(raw_dir, man_dir, "2026-01-15", clock=FakeClock(T0 + DAY_MS), write=False)
    assert m["completeness"]["complete"] is False
    assert any("first_seq mismatch" in p for p in m["completeness"]["problems"])
    assert any("content_sha256 mismatch" in p for p in m["completeness"]["problems"])
    # Entry must report verified actuals, not forged seal.json fields.
    assert m["files"][0]["first_seq"] == 1
    assert m["files"][0]["content_sha256"] != "0" * 64


# ---------------------------------------------------------------------------
# TailReader drops vanished .part files so cur_hour advances
# ---------------------------------------------------------------------------


def test_tail_reader_drops_vanished_part_and_advances_cur_hour(tmp_path: Path) -> None:
    """A .part file deleted before first open is dropped and does not pin cur_hour."""
    raw_dir, state_dir = tmp_path / "raw", tmp_path / "state"
    clk = FakeClock(T0)
    with RawWriter(raw_dir, state_dir, clock=clk, seq_block=100) as w:
        w.append("telemetry", "s1", {"h": 0})
        w.flush()
        ghost = RawFileId("2026-01-15", "00", "telemetry", "ghost2")
        ghost.dir(raw_dir).mkdir(parents=True, exist_ok=True)
        ghost.part_path(raw_dir).write_bytes(b"")

        with TailReader(raw_dir, state_dir, start_ms=T0) as tail:
            tail._discover(T0)
            assert ghost in tail._files
            ghost.part_path(raw_dir).unlink()
            evs1 = tail.poll()
            assert len(evs1) == 1
            assert ghost not in tail._files

            clk.advance(HOUR_MS)
            w.append("telemetry", "s1", {"h": 1})
            w.flush()
            evs2 = tail.poll()
            assert len(evs2) == 1
            assert tail.cur_hour == ("2026-01-15", "01")


# ---------------------------------------------------------------------------
# lock_files() refuses symlinks and does not chmod outside targets
# ---------------------------------------------------------------------------


def test_lock_files_rejects_symlinks(tmp_path: Path) -> None:
    """lock_files() refuses symlinks and never modifies the symlink target's mode."""
    raw_dir = tmp_path / "raw"
    victim = tmp_path / "victim.txt"
    victim.write_text("do not touch\n", encoding="utf-8")
    os.chmod(victim, 0o644)

    fid = RawFileId("2026-01-15", "00", "telemetry", "s1")
    fid.dir(raw_dir).mkdir(parents=True)
    fid.sealed_path(raw_dir).symlink_to(victim)
    fid.seal_meta_path(raw_dir).write_text("{}\n", encoding="utf-8")

    with pytest.raises(SealError, match="symlink"):
        lock_files(fid, raw_dir, owner=None)
    assert (os.stat(victim).st_mode & 0o777) == 0o644


# ---------------------------------------------------------------------------
# writer refuses a symlinked hour part file and writes nothing through it
# ---------------------------------------------------------------------------


def test_writer_rejects_symlinked_part_file(tmp_path: Path) -> None:
    """A symlinked .jsonl.part is refused and the symlink target is left untouched."""
    raw_dir, state_dir = tmp_path / "raw", tmp_path / "state"
    victim = tmp_path / "victim.jsonl"
    victim.write_bytes(b"do not touch\n")
    clk = FakeClock(T0)
    with RawWriter(raw_dir, state_dir, clock=clk) as w:
        fid = RawFileId("2026-01-15", "00", "telemetry", "s1")
        fid.dir(raw_dir).mkdir(parents=True)
        fid.part_path(raw_dir).symlink_to(victim)
        with pytest.raises(OSError, match="symlink"):
            w.append("telemetry", "s1", {"n": 1})
    assert victim.read_bytes() == b"do not touch\n"


# ---------------------------------------------------------------------------
# CLI cat and tail handle BrokenPipeError cleanly (exit 0, silent stderr)
# ---------------------------------------------------------------------------


def test_cli_cat_and_tail_broken_pipe_exit_zero_silently(tmp_path: Path) -> None:
    """Piping rawseal cat or tail to a reader that closes after 1 line exits 0 with empty stderr."""
    store = tmp_path / "store"
    raw_dir, state_dir = store / "raw", store / "state"
    clk = FakeClock(T0)
    with RawWriter(raw_dir, state_dir, clock=clk, seq_block=1_000) as w:
        for i in range(500):
            w.append("telemetry", "s1", {"i": i, "pad": "x" * 256})
        w.flush()

    for subcmd in (
        [sys.executable, "-m", "rawseal", "cat", "--store", str(store), "--day", "2026-01-15"],
        [sys.executable, "-m", "rawseal", "tail", "--store", str(store)],
    ):
        proc = subprocess.Popen(
            subcmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        assert proc.stdout is not None and proc.stderr is not None
        first_line = proc.stdout.readline()
        assert first_line
        proc.stdout.close()  # triggers EPIPE / BrokenPipeError in child
        err = proc.stderr.read().decode("utf-8", errors="replace")
        rc = proc.wait(timeout=15)
        assert rc == 0, f"{subcmd} exited {rc} with stderr: {err}"
        assert "BrokenPipeError" not in err and err == "", err


# ---------------------------------------------------------------------------
# rawseal verify supports --raw-dir and fails on nonexistent/empty store
# ---------------------------------------------------------------------------


def test_cli_verify_supports_raw_dir_and_rejects_missing_or_empty_store(
    tmp_path: Path,
) -> None:
    """verify --raw-dir works for custom layouts; missing/empty manifest dir exits 1."""
    alt_raw = tmp_path / "alt_raw"
    alt_state = tmp_path / "alt_state"
    alt_man = tmp_path / "alt_man"
    clk = FakeClock(T0)
    with RawWriter(alt_raw, alt_state, clock=clk, seq_block=100) as w:
        w.append("telemetry", "s1", {"v": 1})
        w.close_all()

    assert cli_main(["seal", "--raw-dir", str(alt_raw), "--level", "3", "--window-log", "20"]) == 0
    assert (
        cli_main(
            [
                "manifest",
                "--raw-dir",
                str(alt_raw),
                "--manifest-dir",
                str(alt_man),
                "--day",
                "2026-01-15",
            ]
        )
        == 0
    )
    assert (
        cli_main(
            [
                "verify",
                "--store",
                str(tmp_path / "base"),
                "--raw-dir",
                str(alt_raw),
                "--manifest-dir",
                str(alt_man),
            ]
        )
        == 0
    )

    # Nonexistent store must fail with exit code 1.
    assert cli_main(["verify", "--store", str(tmp_path / "does-not-exist")]) == 1

    # Existing empty manifest directory fails unless --allow-empty is given.
    empty_man = tmp_path / "empty_man"
    empty_man.mkdir()
    assert cli_main(["verify", "--manifest-dir", str(empty_man)]) == 1
    assert cli_main(["verify", "--manifest-dir", str(empty_man), "--allow-empty"]) == 0


# ---------------------------------------------------------------------------
# Recovery and sealing handle leading/trailing blank lines
# ---------------------------------------------------------------------------


def test_recovery_and_sealing_skip_blank_lines(tmp_path: Path) -> None:
    """Blank lines do not change the recovered bounds or sealed event count."""
    raw_dir = tmp_path / "raw"
    fid = RawFileId("2026-01-15", "00", "telemetry", "s1")
    fid.dir(raw_dir).mkdir(parents=True)
    ev = RawEvent(seq=500, t=T0, stream="telemetry", key="s1", payload={"v": 1})
    part = fid.part_path(raw_dir)
    part.write_bytes(encode(ev) + b"\n")

    assert _last_line(part) == encode(ev).rstrip(b"\n")
    rep = recover_parts(raw_dir, now_ms=T0)
    assert rep.max_seq == 500
    assert rep.max_t == T0

    fid.closed_path(raw_dir).write_bytes(b"\n\n" + encode(ev) + b"\n")
    meta = seal_file(raw_dir, fid, level=1, window_log=20)
    assert meta["lines"] == 1
    assert (meta["first_seq"], meta["last_seq"]) == (ev.seq, ev.seq)
    assert (meta["first_t"], meta["last_t"]) == (ev.t, ev.t)


# ---------------------------------------------------------------------------
# Non-dict JSON in flushed.json does not crash RawWriter or TailReader
# ---------------------------------------------------------------------------


def test_non_dict_marker_json_does_not_crash_writer_or_tail(tmp_path: Path) -> None:
    """Non-dict JSON in state/flushed.json is treated as empty by read_marker, writer, and tail."""
    raw_dir, state_dir = tmp_path / "raw", tmp_path / "state"
    state_dir.mkdir(parents=True)
    (state_dir / "flushed.json").write_text("[1]\n", encoding="utf-8")

    assert read_marker(state_dir / "flushed.json") == {}
    with TailReader(raw_dir, state_dir, start_ms=0) as tail:
        assert tail.poll() == []

    with RawWriter(raw_dir, state_dir, clock=FakeClock(T0), seq_block=100) as w:
        ev = w.append("telemetry", "s1", {"v": 1})
        w.flush()
        assert read_marker(state_dir / "flushed.json")["seq"] == ev.seq


# ---------------------------------------------------------------------------
# seal_pending(..., max_files=0) seals 0 files and rejects negative
# ---------------------------------------------------------------------------


def test_seal_pending_max_files_zero_seals_nothing(tmp_path: Path) -> None:
    """max_files=0 seals 0 files and negative max_files raises ValueError."""
    raw_dir, state_dir = tmp_path / "raw", tmp_path / "state"
    clk = FakeClock(T0)
    with RawWriter(raw_dir, state_dir, clock=clk, seq_block=100) as w:
        w.append("telemetry", "s1", {"v": 1})
        w.append("telemetry", "s2", {"v": 2})
        w.close_all()

    rep = seal_pending(raw_dir, level=3, window_log=20, clock=clk, max_files=0)
    assert rep.sealed == [] and rep.errors == []
    assert len(list_files(raw_dir, states=(CLOSED,))) == 2

    with pytest.raises(ValueError, match="non-negative"):
        seal_pending(raw_dir, level=3, window_log=20, clock=clk, max_files=-1)


# ---------------------------------------------------------------------------
# seal_file() validates JSON before renaming tmp -> sealed
# ---------------------------------------------------------------------------


def test_seal_file_invalid_json_leaves_no_orphan_zst(tmp_path: Path) -> None:
    """Corrupt closed file raises SealError without leaving an unverified .jsonl.zst."""
    raw_dir = tmp_path / "raw"
    fid = RawFileId("2026-01-15", "00", "bad", "k1")
    fid.dir(raw_dir).mkdir(parents=True)
    fid.closed_path(raw_dir).write_bytes(b"NOT_JSON\n")

    rep = seal_pending(raw_dir, level=3, window_log=20, streams=["bad"])
    assert rep.errors and not rep.sealed
    assert sorted(p.name for p in fid.dir(raw_dir).iterdir()) == ["00.jsonl"]


# ---------------------------------------------------------------------------
# run_forever() handles default stop=None without AttributeError
# ---------------------------------------------------------------------------


def test_run_forever_default_stop_is_valid_event(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """run_forever() with stop=None creates a threading.Event instead of crashing."""
    raw_dir, state_dir = tmp_path / "raw", tmp_path / "state"
    raw_dir.mkdir()
    state_dir.mkdir()

    class _StopAfterOne(threading.Event):
        def wait(self, timeout: float | None = None) -> bool:
            self.set()
            return True

    monkeypatch.setattr("rawseal.sealer.threading.Event", _StopAfterOne)
    run_forever(raw_dir, state_dir, every_s=1)
    assert (state_dir / "sealer_status.json").exists()


# ---------------------------------------------------------------------------
# CLI validation and flag conflicts return clean exit code 2
# ---------------------------------------------------------------------------


def test_cli_validation_and_flag_conflicts(tmp_path: Path) -> None:
    """Invalid CLI arguments print clean errors and exit 2 without tracebacks."""
    store = tmp_path / "store"
    raw_dir, state_dir = store / "raw", store / "state"
    clk = FakeClock(T0)
    with RawWriter(raw_dir, state_dir, clock=clk, seq_block=100) as w:
        w.append("telemetry", "s1", {"v": 1})
        w.flush()

    cases = [
        ["seal", "--store", str(store), "--owner-user", "nonexistent_user_xyz_rawseal"],
        ["seal", "--store", str(store), "--owner-group", "nonexistent_group_xyz_rawseal"],
        ["seal", "--store", str(store), "--stream", "BAD/NAME"],
        ["seal", "--store", str(store), "--max-files", "-1"],
        ["cat", "--store", str(store), "--stream", "BAD/NAME"],
        ["cat", "--store", str(store), "--day", "2026-01-15", "--start", "2026-01-15T01:00:00Z"],
        ["tail", "--store", str(store), "--stream", "BAD/NAME"],
        ["tail", "--store", str(store), "--follow", "--poll-interval", "-1"],
        ["manifest", "--store", str(store), "--day", "2026-1-5"],
        ["manifest", "--store", str(store), "--day", "2026-01-15", "--stream", "telemetry"],
        ["manifest", "--store", str(store), "--day", "2026-01-15", "--stream", "telemetry", "--provisional"],
    ]
    for argv in cases:
        proc = _run_cmd([sys.executable, "-m", "rawseal", *argv])
        assert proc.returncode == 2, f"expected rc=2 for {argv}, got {proc.returncode}: {proc.stderr}"
        assert "Traceback" not in proc.stderr, proc.stderr
        assert "error:" in proc.stderr, proc.stderr
    assert not (store / "manifests").exists()


# ---------------------------------------------------------------------------
# paths.py deduplicates streams, rejects impossible dates, validates RawFileId
# ---------------------------------------------------------------------------


def test_paths_dedup_calendar_dates_and_raw_file_id_validation(tmp_path: Path) -> None:
    """Duplicate streams deduplicated; impossible dates ignored; RawFileId validates fields."""
    raw_dir, state_dir = tmp_path / "raw", tmp_path / "state"
    clk = FakeClock(T0)
    with RawWriter(raw_dir, state_dir, clock=clk, seq_block=100) as w:
        w.append("telemetry", "s1", {"v": 1})
        w.close_all()

    assert len(list_files(raw_dir, streams=["telemetry", "telemetry"])) == 1

    # Impossible calendar date directory must be ignored and not crash oldest_pending_age_ms().
    bad_day = raw_dir / "telemetry" / "s1" / "2025-02-30"
    bad_day.mkdir(parents=True)
    (bad_day / "00.jsonl").write_bytes(b'{"seq":99,"t":1}\n')
    assert oldest_pending_age_ms(raw_dir, T0 + 2 * HOUR_MS) == HOUR_MS

    # RawFileId rejects traversal and invalid components in __post_init__.
    with pytest.raises(ValueError):
        RawFileId("../..", "00", "..", "..")
    with pytest.raises(ValueError):
        RawFileId("2025-02-30", "00", "telemetry", "s1")
    with pytest.raises(ValueError):
        RawFileId("2026-01-15", "25", "telemetry", "s1")


# ---------------------------------------------------------------------------
# Reader handles dates past 2100; decode() rejects bools and non-dict JSON
# ---------------------------------------------------------------------------


def test_reader_post_2100_and_strict_decode(tmp_path: Path) -> None:
    """iter_events works for timestamps past 2100; decode rejects bool seq/t and non-dict."""
    t2105 = day_start_ms("2105-01-01")
    raw_dir, state_dir = tmp_path / "raw", tmp_path / "state"
    clk = FakeClock(t2105)
    with RawWriter(raw_dir, state_dir, clock=clk, seq_block=100) as w:
        w.append("telemetry", "s1", {"year": 2105})
        w.close_all()

    evs_window = list(iter_events(raw_dir, start_ms=t2105, end_ms=t2105 + DAY_MS))
    assert len(evs_window) == 1 and evs_window[0].payload == {"year": 2105}
    evs_open = list(iter_events(raw_dir, start_ms=t2105))
    assert len(evs_open) == 1

    with pytest.raises(ValueError):
        decode(b'{"seq":true,"t":false,"stream":"a","key":"b","payload":null}')
    with pytest.raises(ValueError):
        decode(b"[1, 2, 3]")


# ---------------------------------------------------------------------------
# examples/record_feed.py refuses non-empty store and overflowing readings
# ---------------------------------------------------------------------------


def test_record_feed_refuses_non_empty_store_and_overflow_readings(tmp_path: Path) -> None:
    """record_feed.py refuses re-running on populated store (unless --overwrite) and bad counts."""
    store = tmp_path / "demo"
    r1 = _run_cmd([sys.executable, "examples/record_feed.py", "--store", str(store)])
    assert r1.returncode == 0, r1.stderr

    # Second run without --overwrite must fail cleanly (exit 2).
    r2 = _run_cmd([sys.executable, "examples/record_feed.py", "--store", str(store)])
    assert r2.returncode == 2
    assert "error:" in r2.stderr

    # With --overwrite it resets and succeeds cleanly even after sealing.
    assert cli_main(["seal", "--store", str(store), "--level", "3", "--window-log", "20"]) == 0
    r3 = _run_cmd([sys.executable, "examples/record_feed.py", "--store", str(store), "--overwrite"])
    assert r3.returncode == 0, r3.stderr
    assert cli_main(["seal", "--store", str(store), "--level", "3", "--window-log", "20"]) == 0

    # Overflowing --readings-per-hour must be rejected cleanly.
    r_bad = _run_cmd(
        [
            sys.executable,
            "examples/record_feed.py",
            "--store",
            str(tmp_path / "bad"),
            "--hours",
            "2",
            "--readings-per-hour",
            "1000",
        ]
    )
    assert r_bad.returncode == 2
    assert "error:" in r_bad.stderr


# ---------------------------------------------------------------------------
# Docs verification: README Python API overview runs cleanly end-to-end
# ---------------------------------------------------------------------------


def test_readme_python_api_overview_runs(tmp_path: Path) -> None:
    """Verify the README.md Python API overview example works end-to-end without unused imports."""
    store = tmp_path / "my-archive"
    raw_dir, state_dir, manifest_dir = store / "raw", store / "state", store / "manifests"
    clock = FakeClock(day_start_ms("2026-01-15"))

    with RawWriter(raw_dir, state_dir, clock=clock, streams=["control", "telemetry"]) as writer:
        writer.append("control", ALL, control_payload("writer_start"))
        writer.append("telemetry", "sensor-01", {"temp_c": 21.4}, meta={"unit": "C"})
        writer.close_all()

    report = seal_pending(raw_dir, level=3, window_log=20, clock=clock)
    assert not report.errors
    manifest = build_manifest(raw_dir, manifest_dir, "2026-01-15", clock=FakeClock(T0 + DAY_MS))
    assert manifest["completeness"]["complete"]
    assert verify_chain(manifest_dir) == []
    assert verify_files(store, manifest) == []

    with TailReader(raw_dir, state_dir, start_ms=0) as tail:
        events = tail.poll(max_events=1_000)
    all_events = list(iter_events(raw_dir, start_ms=0))
    assert [e.seq for e in events] == [e.seq for e in all_events] == [1, 2]
