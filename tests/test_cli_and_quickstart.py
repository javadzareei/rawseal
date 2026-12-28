"""CLI and end-to-end quickstart tests for rawseal."""

from __future__ import annotations

import json
import os
import stat
import subprocess
import sys
from pathlib import Path

import pytest

from rawseal import FakeClock, RawEvent, RawWriter, __version__, encode, write_marker
from rawseal.cli import main as cli_main
from rawseal.fsutil import single_instance
from rawseal.paths import SEALED, list_files
from rawseal.sealer import SEALER_LOCK_NAME
from rawseal.zst import seal_compressor

REPO_ROOT = Path(__file__).resolve().parents[1]


def _run_cmd(args: list[str], cwd: Path = REPO_ROOT) -> subprocess.CompletedProcess[str]:
    return subprocess.run(args, cwd=cwd, capture_output=True, text=True, check=False)


def test_cli_version_and_help() -> None:
    proc = _run_cmd([sys.executable, "-m", "rawseal", "--version"])
    assert proc.returncode == 0
    assert __version__ in proc.stdout

    proc_help = _run_cmd([sys.executable, "-m", "rawseal", "--help"])
    assert proc_help.returncode == 0
    for subcmd in ("seal", "manifest", "verify", "cat", "tail", "check"):
        assert subcmd in proc_help.stdout


def test_quickstart_end_to_end(tmp_path: Path) -> None:
    """Run every command from the README Quickstart on a fresh store directory."""
    store = tmp_path / "demo-store"

    r_rec = _run_cmd([sys.executable, "examples/record_feed.py", "--store", str(store)])
    assert r_rec.returncode == 0, r_rec.stdout + r_rec.stderr
    assert "recorded" in r_rec.stdout

    r_seal = _run_cmd(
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
    assert r_seal.returncode == 0, r_seal.stdout + r_seal.stderr
    assert "errors=0" in r_seal.stdout

    r_man = _run_cmd(
        [
            sys.executable,
            "-m",
            "rawseal",
            "manifest",
            "--store",
            str(store),
            "--day",
            "2026-01-15",
            "--required-stream",
            "control",
            "--strict",
        ]
    )
    assert r_man.returncode == 0, r_man.stdout + r_man.stderr
    assert "complete=True" in r_man.stdout

    r_list = _run_cmd([sys.executable, "-m", "rawseal", "manifest", "--store", str(store), "--list"])
    assert r_list.returncode == 0
    assert r_list.stdout.strip() == "2026-01-15"

    r_ver = _run_cmd([sys.executable, "-m", "rawseal", "verify", "--store", str(store), "--strict", "--json"])
    assert r_ver.returncode == 0, r_ver.stdout + r_ver.stderr
    ver_json = json.loads(r_ver.stdout)
    assert ver_json["ok"] is True
    assert ver_json["days_checked"] == ["2026-01-15"]

    r_cat = _run_cmd(
        [
            sys.executable,
            "-m",
            "rawseal",
            "cat",
            "--store",
            str(store),
            "--day",
            "2026-01-15",
            "--stream",
            "telemetry",
            "--limit",
            "5",
        ]
    )
    assert r_cat.returncode == 0, r_cat.stderr
    cat_lines = [json.loads(line) for line in r_cat.stdout.splitlines()]
    assert len(cat_lines) == 5
    assert all(row["stream"] == "telemetry" for row in cat_lines)
    assert [row["seq"] for row in cat_lines] == sorted(row["seq"] for row in cat_lines)

    r_tail = _run_cmd(
        [
            sys.executable,
            "-m",
            "rawseal",
            "tail",
            "--store",
            str(store),
            "--limit",
            "5",
        ]
    )
    assert r_tail.returncode == 0, r_tail.stderr
    tail_lines = [json.loads(line) for line in r_tail.stdout.splitlines()]
    assert len(tail_lines) == 5
    assert [row["seq"] for row in tail_lines] == [1, 2, 3, 4, 5]

    r_replay = _run_cmd([sys.executable, "examples/replay_feed.py", "--store", str(store)])
    assert r_replay.returncode == 0, r_replay.stdout + r_replay.stderr
    assert "replayed" in r_replay.stdout


def test_cli_verify_detects_corruption_and_dry_run_manifest(tmp_path: Path) -> None:
    store = tmp_path / "corrupt-store"
    assert _run_cmd([sys.executable, "examples/record_feed.py", "--store", str(store)]).returncode == 0
    assert cli_main(["seal", "--store", str(store), "--level", "3", "--window-log", "20"]) == 0

    # --dry-run checks without writing manifest file.
    assert (
        cli_main(
            [
                "manifest",
                "--store",
                str(store),
                "--day",
                "2026-01-15",
                "--dry-run",
                "--strict",
            ]
        )
        == 0
    )
    assert not (store / "manifests" / "2026-01-15.json").exists()

    # Real manifest write.
    assert cli_main(["manifest", "--store", str(store), "--day", "2026-01-15"]) == 0
    assert cli_main(["verify", "--store", str(store)]) == 0
    assert cli_main(["verify", "--store", str(store), "--chain-only"]) == 0

    # Corrupt one sealed file -> verify exits 1.
    sealed = [p for _f, p, s in list_files(store / "raw") if s == SEALED][0]
    os.chmod(sealed, 0o644)
    data = bytearray(sealed.read_bytes())
    data[0] ^= 0xFF
    sealed.write_bytes(bytes(data))
    assert cli_main(["verify", "--store", str(store)]) == 1
    assert cli_main(["verify", "--store", str(store), "--chain-only"]) == 0

    # Missing required --day / --list returns exit code 2.
    assert cli_main(["manifest", "--store", str(store)]) == 2


def test_cli_cat_reports_damaged_line_without_traceback(tmp_path: Path) -> None:
    store = tmp_path / "damaged-store"
    hour_file = store / "raw" / "telemetry" / "sensor-01" / "2026-01-15" / "01.jsonl"
    hour_file.parent.mkdir(parents=True)
    good = b"".join(
        encode(
            RawEvent(
                seq=seq,
                t=1_768_438_800_000 + seq,
                stream="telemetry",
                key="sensor-01",
                payload={"i": seq},
            )
        )
        for seq in (1, 2)
    )
    hour_file.write_bytes(good + b"not json\n")

    proc = _run_cmd(
        [sys.executable, "-m", "rawseal", "cat", "--store", str(store), "--day", "2026-01-15"]
    )

    assert proc.returncode == 1
    assert len(proc.stdout.splitlines()) == 2
    assert str(hour_file) in proc.stderr
    assert "line 3" in proc.stderr
    assert "not valid JSON" in proc.stderr
    assert "Traceback" not in proc.stderr


def _event_line(seq: int) -> bytes:
    return encode(
        RawEvent(
            seq=seq,
            t=1_768_438_800_000 + seq,
            stream="telemetry",
            key="sensor-01",
            payload={"i": seq},
        )
    )


def test_tail_reports_damaged_open_part_line_without_traceback(
    tmp_path: Path, clock: FakeClock,
) -> None:
    store = tmp_path / "damaged-open"
    with RawWriter(store / "raw", store / "state", clock) as writer:
        for i in range(3):
            writer.append("telemetry", "sensor-01", {"i": i})
        writer.flush()
    part = next(store.rglob("*.part"))
    first_line = part.read_bytes().splitlines(keepends=True)[0]
    part.write_bytes(first_line + b"\nnot json\n")

    proc = _run_cmd([sys.executable, "-m", "rawseal", "tail", "--store", str(store)])

    assert proc.returncode == 1
    assert proc.stderr == f"error: {part} line 3: not valid JSON\n"
    assert "Traceback" not in proc.stderr


def test_tail_reports_damaged_sealed_line_without_traceback(tmp_path: Path) -> None:
    store = tmp_path / "damaged-sealed"
    sealed = store / "raw" / "telemetry" / "sensor-01" / "2026-01-15" / "00.jsonl.zst"
    sealed.parent.mkdir(parents=True)
    raw = _event_line(1) + b"\nnot json\n"
    sealed.write_bytes(seal_compressor(level=3, window_log=20).compress(raw))
    write_marker(store / "state" / "flushed.json", 1, 1_768_438_800_001)

    proc = _run_cmd([sys.executable, "-m", "rawseal", "tail", "--store", str(store)])

    assert proc.returncode == 1
    assert proc.stderr == f"error: {sealed} line 3: not valid JSON\n"
    assert "Traceback" not in proc.stderr


@pytest.mark.parametrize("command", ["cat", "tail"])
@pytest.mark.parametrize("state", ["closed", "sealed"])
def test_reports_missing_final_newline_without_traceback(
    tmp_path: Path, command: str, state: str,
) -> None:
    store = tmp_path / f"no-newline-{state}"
    hour_dir = store / "raw" / "telemetry" / "sensor-01" / "2026-01-15"
    hour_dir.mkdir(parents=True)
    raw = _event_line(1) + _event_line(2).rstrip(b"\n")
    if state == "sealed":
        hour_file = hour_dir / "00.jsonl.zst"
        hour_file.write_bytes(seal_compressor(level=3, window_log=20).compress(raw))
    else:
        hour_file = hour_dir / "00.jsonl"
        hour_file.write_bytes(raw)
    write_marker(store / "state" / "flushed.json", 2, 1_768_438_800_002)
    args = [sys.executable, "-m", "rawseal", command, "--store", str(store)]
    if command == "cat":
        args.extend(["--day", "2026-01-15"])

    proc = _run_cmd(args)

    assert proc.returncode == 1
    assert proc.stderr == f"error: {hour_file}: file does not end with a newline\n"
    assert "Traceback" not in proc.stderr


@pytest.mark.parametrize("follow", [False, True])
def test_tail_polls_until_limit(
    tmp_path: Path, clock: FakeClock, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch,
    follow: bool,
) -> None:
    """A limit spanning several polls stops follow mode without an idle wait."""
    with RawWriter(tmp_path / "raw", tmp_path / "state", clock) as writer:
        events = [writer.append("telemetry", "sensor", i) for i in range(4)]
    args = ["tail", "--store", str(tmp_path), "--max-events", "2", "--limit", "3"]
    if follow:
        args.append("--follow")
        monkeypatch.setattr("rawseal.cli.time.sleep", lambda _: pytest.fail("unexpected idle poll"))
    assert cli_main(args) == 0
    captured = capsys.readouterr()
    assert captured.out.encode() == b"".join(encode(event) for event in events[:3])
    assert captured.err == ""


def test_tail_follow_interrupts_cleanly_when_idle(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An idle follower waits for the configured interval and exits quietly on Ctrl-C."""
    waits = []

    def interrupt(seconds: float) -> None:
        waits.append(seconds)
        raise KeyboardInterrupt

    monkeypatch.setattr("rawseal.cli.time.sleep", interrupt)
    args = ["tail", "--store", str(tmp_path), "--follow", "--poll-interval", "0.01", "--limit", "1"]
    assert cli_main(args) == 0
    assert waits == [0.01]
    assert capsys.readouterr() == ("", "")


@pytest.mark.parametrize("json_output", [False, True])
def test_seal_reports_lock_contention(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], json_output: bool,
) -> None:
    """Lock failures use the requested output format and return a nonzero status."""
    path = tmp_path / "raw" / SEALER_LOCK_NAME
    args = ["seal", "--store", str(tmp_path)]
    if json_output:
        args.append("--json")
    with single_instance(path):
        assert cli_main(args) == 1
    captured = capsys.readouterr()
    message = f"another process holds {path}"
    if json_output:
        assert json.loads(captured.out) == {"sealed": [], "repaired": [], "errors": [message], "cpu_s": 0.0}
        assert captured.err == ""
    else:
        assert captured.out == ""
        assert captured.err == f"error: {message}\n"


@pytest.mark.parametrize("args", [
    ["cat", "--day", "2026-01-15", "--start", "0"],
    ["cat", "--day", "2026-01-15", "--end", "1"],
    ["cat", "--start", "not-a-time"],
    ["cat", "--end", "not-a-time"],
    ["tail", "--max-events", "0"],
    ["tail", "--poll-interval", "-1"],
    ["tail", "--start", "not-a-time"],
])
def test_cli_rejects_bad_read_arguments(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], args: list[str],
) -> None:
    """Invalid ranges, timestamps and polling arguments are usage errors."""
    assert cli_main([*args, "--store", str(tmp_path)]) == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err.startswith("error: ")


def test_cat_zero_limit_emits_nothing(
    tmp_path: Path, clock: FakeClock, capsys: pytest.CaptureFixture[str],
) -> None:
    """A zero limit succeeds without printing even a single stored event."""
    with RawWriter(tmp_path / "raw", tmp_path / "state", clock) as writer:
        writer.append("telemetry", "sensor", 1)
    assert cli_main(["cat", "--store", str(tmp_path), "--limit", "0"]) == 0
    assert capsys.readouterr() == ("", "")


@pytest.mark.parametrize("operation", ["write", "flush"])
def test_tail_broken_pipe_is_quiet(
    tmp_path: Path, clock: FakeClock, capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch, operation: str,
) -> None:
    """A closed downstream pipe is a clean stop whether writing or flushing."""
    with RawWriter(tmp_path / "raw", tmp_path / "state", clock) as writer:
        writer.append("telemetry", "sensor", 1)

    attempted = False

    def broken_pipe(*args: object) -> None:
        nonlocal attempted
        attempted = True
        raise BrokenPipeError

    with monkeypatch.context() as patch:
        patch.setattr(sys.stdout.buffer, operation, broken_pipe)
        assert cli_main(["tail", "--store", str(tmp_path)]) == 0
    assert attempted
    assert capsys.readouterr().err == ""


def test_tail_reports_reader_oserror_without_traceback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def fail_reader(*args: object, **kwargs: object) -> None:
        raise OSError("synthetic file read failure")

    monkeypatch.setattr("rawseal.cli.TailReader", fail_reader)
    assert cli_main(["tail", "--store", str(tmp_path)]) == 1
    assert capsys.readouterr() == ("", "error: synthetic file read failure\n")


def test_tail_rejects_zero_poll_interval_before_opening_reader(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def unexpected_reader(*args: object, **kwargs: object) -> None:
        pytest.fail("invalid poll interval must be rejected before opening the reader")

    monkeypatch.setattr("rawseal.cli.TailReader", unexpected_reader)
    assert cli_main(["tail", "--store", str(tmp_path), "--follow", "--poll-interval", "0"]) == 2
    assert capsys.readouterr() == ("", "error: --poll-interval must be positive\n")


@pytest.mark.parametrize("dangling", [False, True], ids=["existing-target", "dangling"])
def test_lock_path_symlink_is_refused_and_target_untouched(tmp_path: Path, dangling: bool) -> None:
    """A symlinked lock path is never opened through: the target keeps its bytes (or stays absent)."""
    (tmp_path / "raw").mkdir()
    victim = tmp_path / "victim.txt"
    if not dangling:
        victim.write_text("keep me\n", encoding="utf-8")
    lock = tmp_path / "raw" / SEALER_LOCK_NAME
    lock.symlink_to(victim)
    with pytest.raises(OSError, match="refusing to follow a symlink"):
        single_instance(lock)
    if dangling:
        assert not victim.exists()
    else:
        assert victim.read_text(encoding="utf-8") == "keep me\n"
    assert lock.is_symlink()


@pytest.mark.parametrize("json_output", [False, True], ids=["text", "json"])
def test_seal_refuses_a_symlinked_lock_file(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], json_output: bool,
) -> None:
    """``rawseal seal`` exits 1 with a clear error instead of writing its pid through the symlink."""
    (tmp_path / "raw").mkdir()
    victim = tmp_path / "victim.txt"
    victim.write_text("keep me\n", encoding="utf-8")
    (tmp_path / "raw" / SEALER_LOCK_NAME).symlink_to(victim)
    args = ["seal", "--store", str(tmp_path)]
    if json_output:
        args.append("--json")
    assert cli_main(args) == 1
    captured = capsys.readouterr()
    output = json.loads(captured.out)["errors"][0] if json_output else captured.err
    assert "refusing to follow a symlink" in output
    assert victim.read_text(encoding="utf-8") == "keep me\n"


def test_lock_file_is_reused_and_rewritten_with_the_current_pid(tmp_path: Path) -> None:
    """An existing regular lock file is still taken, and its old content is replaced by our pid."""
    lock = tmp_path / "raw" / SEALER_LOCK_NAME
    lock.parent.mkdir()
    lock.write_text("999999\nstale\n", encoding="utf-8")
    with single_instance(lock):
        assert lock.read_text(encoding="utf-8") == f"{os.getpid()}\n"


def test_new_lock_file_mode_follows_the_umask(tmp_path: Path) -> None:
    """A group-writable umask still gives a lock that another account in the group can take."""
    lock = tmp_path / "raw" / SEALER_LOCK_NAME
    old = os.umask(0o002)
    try:
        with single_instance(lock):
            assert stat.S_IMODE(lock.stat().st_mode) == 0o664
    finally:
        os.umask(old)


def test_seal_does_not_report_a_mid_run_error_as_a_lock_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """An OSError after the lock is held is not turned into a report that says nothing was sealed."""
    import rawseal.cli as cli

    def fail(*_args: object, **_kwargs: object) -> None:
        raise OSError("disk error")

    monkeypatch.setattr(cli, "seal_pending", fail)
    assert cli_main(["seal", "--store", str(tmp_path), "--json"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "disk error" in captured.err


def test_lock_pid_is_synced_to_disk(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The pid written into a lock file is fsynced, not only flushed (#15)."""
    import rawseal.fsutil as fsutil

    synced: list[int] = []
    real = fsutil.full_fsync

    def recording_fsync(fd: int) -> None:
        st = os.fstat(fd)
        if stat.S_ISREG(st.st_mode):  # directory syncs from ensure_directory are not counted
            synced.append(st.st_size)
        real(fd)

    monkeypatch.setattr(fsutil, "full_fsync", recording_fsync)
    lock = tmp_path / "raw" / SEALER_LOCK_NAME
    with single_instance(lock):
        assert synced == [len(f"{os.getpid()}\n")]


@pytest.mark.parametrize("level", [-131073, -999999, 23, 99])
def test_seal_rejects_clamped_levels(level, tmp_path, capsys):
    from rawseal.zst import seal_compressor

    with pytest.raises(ValueError, match="level"):
        seal_compressor(level)
    with pytest.raises(SystemExit) as exc:
        cli_main(["seal", "--store", str(tmp_path), "--level", str(level)])
    assert exc.value.code == 2
    assert "-131072 to 22" in capsys.readouterr().err
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("level", [-131072, -1, 0, 3, 22])
def test_seal_accepts_supported_levels(level, tmp_path):
    from rawseal.zst import decompressor, seal_compressor

    data = b"sample record"
    compressed = seal_compressor(level, window_log=20).compress(data)
    assert decompressor().decompress(compressed) == data
    assert cli_main(["seal", "--store", str(tmp_path), "--level", str(level)]) == 0
