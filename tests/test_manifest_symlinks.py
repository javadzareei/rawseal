"""A symlink in the place of a manifest or its digest file is a problem, never a read."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from rawseal import ALL, FakeClock, RawWriter, build_manifest, control_payload, load_manifest
from rawseal.cli import main
from rawseal.timeutil import DAY_MS, day_start_ms

DAYS = ["2026-01-15", "2026-01-16", "2026-01-17"]


def _record(root: Path, day: str) -> None:
    clock = FakeClock(day_start_ms(day))
    with RawWriter(root / "raw", root / "state", clock, seq_block=10) as writer:
        if day != DAYS[0]:
            writer.append("control", ALL, control_payload("writer_start"))
        writer.append("telemetry", "sensor", {"temp_c": 21.4})
        writer.close_all()


def _finalize(root: Path) -> None:
    from rawseal import seal_pending

    assert not seal_pending(root / "raw", level=3, window_log=20).errors
    for day in DAYS:
        build_manifest(root / "raw", root / "manifests", day, clock=FakeClock(day_start_ms(day) + DAY_MS))


@pytest.fixture
def store(tmp_path: Path) -> Path:
    root = tmp_path / "store"
    for day in DAYS:
        _record(root, day)
    _finalize(root)
    return root


def _finalize_empty_through(root: Path) -> None:
    """Seal what was recorded and build a manifest for every day, empty days included."""
    from rawseal import seal_pending

    assert not seal_pending(root / "raw", level=3, window_log=20).errors
    for day in DAYS:
        build_manifest(root / "raw", root / "manifests", day, clock=FakeClock(day_start_ms(day) + DAY_MS))


def _link_out(store: Path, name: str) -> Path:
    """Move ``manifests/<name>`` out of the store and link it back, like the issue evidence."""
    real = store.parent / f"kept-{name}"
    os.rename(store / "manifests" / name, real)
    os.symlink(real, store / "manifests" / name)
    return real


@pytest.mark.parametrize("extra", [(), ("--chain-only",)])
def test_verify_refuses_a_symlinked_manifest(
    store: Path, tmp_path: Path, capsys, extra: tuple[str, ...]
) -> None:
    _link_out(store, f"{DAYS[1]}.json")
    code = main(["verify", "--store", str(store), "--json", *extra])
    out = json.loads(capsys.readouterr().out)
    assert code == 1 and not out["ok"] and not out["checksums_ok"]
    assert any(DAYS[1] in problem and "symlink" in problem for problem in out["chain_problems"])


def test_verify_refuses_a_symlinked_manifest_with_saved_anchors(
    store: Path, tmp_path: Path, capsys
) -> None:
    saved = tmp_path / "saved.sha256"
    saved.write_text(
        "".join(
            (store / "manifests" / f"{day}.json.sha256").read_text(encoding="utf-8") for day in DAYS
        ),
        encoding="utf-8",
    )
    _link_out(store, f"{DAYS[1]}.json")
    code = main(["verify", "--store", str(store), "--json", "--anchors", str(saved)])
    out = json.loads(capsys.readouterr().out)
    assert code == 1 and not out["ok"]
    assert any(DAYS[1] in problem and "symlink" in problem for problem in out["chain_problems"])


@pytest.mark.parametrize("extra", [(), ("--chain-only",)])
def test_verify_refuses_a_symlinked_digest_file(store: Path, capsys, extra: tuple[str, ...]) -> None:
    _link_out(store, f"{DAYS[1]}.json.sha256")
    code = main(["verify", "--store", str(store), "--json", *extra])
    out = json.loads(capsys.readouterr().out)
    assert code == 1 and not out["ok"] and not out["checksums_ok"]
    assert (
        f"{DAYS[1]}: manifest hash file is a symlink, not a regular file" in out["chain_problems"]
    )


def test_load_manifest_refuses_a_symlink_and_returns_none_when_missing(store: Path) -> None:
    man_dir = store / "manifests"
    manifest = load_manifest(man_dir, DAYS[0])
    assert isinstance(manifest, dict)
    kept = _link_out(store, f"{DAYS[0]}.json")
    with pytest.raises(OSError):
        load_manifest(man_dir, DAYS[0])
    assert kept.read_bytes()  # the target is untouched
    assert load_manifest(man_dir, "2026-01-20") is None


def test_last_sequence_search_refuses_a_symlinked_earlier_manifest(tmp_path: Path) -> None:
    """A store where the newest earlier days were empty: the search walks on to an older day."""
    DAY4 = "2026-01-18"
    raw, manifests = tmp_path / "raw", tmp_path / "manifests"
    _record(tmp_path, DAYS[0])
    _finalize_empty_through(tmp_path)
    # Without the link the search walks past the empty days and finds DAY1's last_seq.
    baseline = build_manifest(raw, manifests, DAY4, write=False)["completeness"]
    assert baseline["complete"]
    # Same store, but the empty days' predecessor is reached through a symlink.
    kept = _link_out(tmp_path, f"{DAYS[0]}.json")
    completeness = build_manifest(raw, manifests, DAY4, write=False)["completeness"]
    assert not completeness["complete"]
    [problem] = [
        p for p in completeness["problems"]
        if p.startswith(f"{DAYS[0]}: earlier manifest cannot be read as a regular file")
    ]
    assert kept.read_bytes()


def test_a_store_reached_through_a_symlinked_directory_still_verifies(store: Path, capsys) -> None:
    link = store.parent / "store-link"
    os.symlink(store, link)
    assert main(["verify", "--store", str(link), "--json"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["ok"] and out["checksums_ok"]
