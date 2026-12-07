"""CLI and end-to-end quickstart tests for rawseal."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

from rawseal import __version__
from rawseal.cli import main as cli_main
from rawseal.paths import SEALED, list_files

REPO_ROOT = Path(__file__).resolve().parents[1]


def _run_cmd(args: list[str], cwd: Path = REPO_ROOT) -> subprocess.CompletedProcess[str]:
    return subprocess.run(args, cwd=cwd, capture_output=True, text=True, check=False)


def test_cli_version_and_help() -> None:
    proc = _run_cmd([sys.executable, "-m", "rawseal", "--version"])
    assert proc.returncode == 0
    assert __version__ in proc.stdout

    proc_help = _run_cmd([sys.executable, "-m", "rawseal", "--help"])
    assert proc_help.returncode == 0
    for subcmd in ("seal", "manifest", "verify", "cat", "tail"):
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
