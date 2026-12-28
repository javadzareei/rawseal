"""Manifest digests saved outside the store, and what they show that the chain alone cannot."""

from __future__ import annotations

import io
import json
import os
import shutil
from pathlib import Path

import pytest

import rawseal.cli as cli_module
from rawseal import (
    ALL,
    DAY_MS,
    FakeClock,
    RawWriter,
    build_manifest,
    control_payload,
    manifest_sha256,
    parse_anchors,
    seal_pending,
    verify_anchors,
    verify_chain,
)
from rawseal.cli import main
from rawseal.timeutil import day_start_ms
from rawseal.zst import SealedReader

DAYS = ["2026-01-15", "2026-01-16", "2026-01-17"]


def _finalize(store: Path) -> None:
    clock = FakeClock(day_start_ms(DAYS[-1]) + DAY_MS)
    report = seal_pending(store / "raw", level=3, window_log=20, clock=clock)
    assert not report.errors
    for day in DAYS:
        manifest = build_manifest(store / "raw", store / "manifests", day, clock=clock)
        assert manifest["completeness"]["complete"]


@pytest.fixture
def store(tmp_path: Path) -> Path:
    root = tmp_path / "store"
    clock = FakeClock(day_start_ms(DAYS[0]))
    with RawWriter(root / "raw", root / "state", clock=clock) as writer:
        writer.append("control", ALL, control_payload("writer_start"))
        for _day in DAYS:
            writer.append("telemetry", "sensor", {"temp_c": 21.4})
            writer.close_all()
            clock.advance(DAY_MS)
    _finalize(root)
    return root


def _save(store: Path, target: Path, days: list[str]) -> Path:
    target.write_text(
        "".join((store / "manifests" / f"{day}.json.sha256").read_text() for day in days), encoding="utf-8"
    )
    return target


def _rebuild_with_change(store: Path, day: str) -> None:
    """Change one sealed value, then seal and build every manifest again with rawseal itself."""
    for path in [store, *store.rglob("*")]:
        os.chmod(path, 0o755 if path.is_dir() else 0o644)
    (sealed,) = (store / "raw" / "telemetry" / "sensor" / day).glob("*.jsonl.zst")
    with sealed.open("rb") as handle:
        data = SealedReader(handle, sealed).read(1 << 20)
    assert b"21.4" in data
    sealed.with_name(sealed.name.removesuffix(".zst")).write_bytes(data.replace(b"21.4", b"99.9"))
    sealed.with_name(sealed.name.removesuffix(".jsonl.zst") + ".seal.json").unlink()
    sealed.unlink()
    shutil.rmtree(store / "manifests")
    for fence in (store / "raw").glob(".*.finalized"):
        fence.unlink()
    _finalize(store)


def _verify(capsys: pytest.CaptureFixture[str], store: Path, *flags: str) -> tuple[int, dict]:
    code = main(["verify", "--store", str(store), "--strict", "--json", *flags])
    return code, json.loads(capsys.readouterr().out)


def test_untouched_store_matches_its_saved_digests(store, tmp_path, capsys):
    saved = _save(store, tmp_path / "saved.sha256", DAYS)
    code, result = _verify(capsys, store, "--anchors", str(saved))
    assert code == 0
    assert result["ok"] and result["checksums_ok"]
    assert result["anchor_problems"] == []
    assert result["anchored_through"] == DAYS[-1]
    assert result["days_not_anchored"] == []


@pytest.mark.parametrize("changed", DAYS)
def test_rebuilt_store_is_found_only_with_a_saved_digest(store, tmp_path, capsys, changed):
    saved = _save(store, tmp_path / "saved.sha256", DAYS[-1:])
    _rebuild_with_change(store, changed)
    # The rebuilt store is consistent in itself: nothing inside it can show the change.
    code, result = _verify(capsys, store)
    assert code == 0 and result["ok"]
    assert "anchored_through" not in result
    # One saved digest of the newest day is enough for a change on any day before it.
    code, result = _verify(capsys, store, "--anchors", str(saved))
    assert code == 1
    assert not result["ok"] and not result["checksums_ok"]
    assert result["chain_problems"] == [] and result["file_problems"] == []
    assert result["anchor_problems"] == [f"{DAYS[-1]}: manifest differs from the saved digest"]
    assert result["anchored_through"] is None


def test_days_after_the_last_saved_digest_are_named_as_not_covered(store, tmp_path, capsys):
    saved = _save(store, tmp_path / "saved.sha256", DAYS[:1])
    _rebuild_with_change(store, DAYS[1])
    code, result = _verify(capsys, store, "--anchors", str(saved))
    assert code == 0
    assert result["anchored_through"] == DAYS[0]
    assert result["days_not_anchored"] == DAYS[1:]
    assert main(["verify", "--store", str(store), "--anchors", str(saved)]) == 0
    out = capsys.readouterr().out
    assert f"saved digests: match from {DAYS[0]} through {DAYS[0]}; 2 day(s) not covered" in out


def test_removed_newest_manifest_is_found(store, tmp_path, capsys):
    saved = _save(store, tmp_path / "saved.sha256", DAYS)
    (store / "manifests" / f"{DAYS[-1]}.json").unlink()
    (store / "manifests" / f"{DAYS[-1]}.json.sha256").unlink()
    assert verify_chain(store / "manifests") == []
    code, result = _verify(capsys, store, "--anchors", str(saved), "--day", DAYS[0])
    assert code == 1
    assert result["anchor_problems"] == [f"{DAYS[-1]}: manifest is missing, but a digest was saved for it"]


def test_a_matching_digest_does_not_vouch_for_a_broken_chain(store, tmp_path, capsys):
    saved = _save(store, tmp_path / "saved.sha256", DAYS[-1:])
    first = store / "manifests" / f"{DAYS[0]}.json"
    first.chmod(0o644)
    first.write_bytes(first.read_bytes() + b"\n")
    code = main(["verify", "--store", str(store), "--chain-only", "--json", "--anchors", str(saved)])
    result = json.loads(capsys.readouterr().out)
    assert code == 1
    assert result["chain_problems"] and result["anchor_problems"] == []
    assert result["anchored_through"] is None


def test_two_saved_digests_for_one_day_cannot_both_match(store):
    day, good = DAYS[0], manifest_sha256(store / "manifests", DAYS[0])
    assert verify_anchors(store / "manifests", [(day, good), (day, "0" * 64)]) == [
        f"{day}: manifest differs from the saved digest"
    ]


def test_saved_digests_can_come_from_standard_input(store, capsys, monkeypatch):
    saved = (store / "manifests" / f"{DAYS[-1]}.json.sha256").read_text()
    monkeypatch.setattr("sys.stdin", io.StringIO(saved))
    code, result = _verify(capsys, store, "--anchors", "-")
    assert code == 0 and result["anchored_through"] == DAYS[-1]


def test_a_copy_inside_the_store_is_refused(store, tmp_path, capsys):
    inside = store / "manifests" / f"{DAYS[-1]}.json.sha256"
    link = tmp_path / "link.sha256"
    link.symlink_to(inside)
    for path in (inside, link):
        assert main(["verify", "--store", str(store), "--anchors", str(path)]) == 2
        captured = capsys.readouterr()
        assert "inside the store" in captured.err and captured.out == ""


@pytest.mark.parametrize("moved", [False, True])
def test_a_hard_link_to_a_digest_in_the_store_is_refused(store, tmp_path, capsys, moved):
    manifests = store / "manifests"
    flags = ["--store", str(store)]
    if moved:
        manifests = manifests.rename(tmp_path / "elsewhere")
        flags += ["--manifest-dir", str(manifests)]
    inside = manifests / f"{DAYS[-1]}.json.sha256"
    link = tmp_path / "saved.sha256"
    os.link(inside, link)
    assert main(["verify", *flags, "--anchors", str(link)]) == 2
    captured = capsys.readouterr()
    assert "hard link" in captured.err and "save a separate copy" in captured.err
    assert captured.out == ""
    # The same digest in a file of its own is accepted.
    link.unlink()
    shutil.copy(inside, link)
    assert main(["verify", *flags, "--anchors", str(link)]) == 0


def test_a_saved_copy_with_a_second_name_outside_the_store_is_accepted(store, tmp_path, capsys):
    saved = _save(store, tmp_path / "saved.sha256", DAYS)
    os.link(saved, tmp_path / "backup.sha256")
    code, result = _verify(capsys, store, "--anchors", str(saved))
    assert code == 0 and result["anchored_through"] == DAYS[-1]


def test_a_missing_manifest_directory_is_still_reported_with_saved_digests(store, tmp_path, capsys):
    saved = _save(store, tmp_path / "saved.sha256", DAYS)
    shutil.rmtree(store / "manifests")
    code, result = _verify(capsys, store, "--anchors", str(saved))
    assert code == 1
    assert any("manifest directory does not exist" in problem for problem in result["chain_problems"])


@pytest.mark.parametrize(
    "text",
    [
        "",
        "# only a comment\n",
        "not a digest\n",
        "ab" * 31 + f"  {DAYS[0]}.json\n",
        "ab" * 32 + "\n",
        "ab" * 32 + "  2026-02-30.json\n",
        "ab" * 32 + f"  {DAYS[0]}.provisional.json\n",
        "ab" * 32 + f"  {DAYS[0]}.json\ntrailing words\n",
    ],
)
def test_a_damaged_copy_never_counts_as_a_check(store, tmp_path, capsys, text):
    with pytest.raises(ValueError):
        parse_anchors(text)
    saved = tmp_path / "saved.sha256"
    saved.write_text(text, encoding="utf-8")
    assert main(["verify", "--store", str(store), "--anchors", str(saved)]) == 2
    assert "error: --anchors:" in capsys.readouterr().err


def test_missing_copy_is_an_error(store, tmp_path, capsys):
    assert main(["verify", "--store", str(store), "--anchors", str(tmp_path / "gone")]) == 2
    assert "error: --anchors:" in capsys.readouterr().err


def test_parse_anchors_reads_sha256sum_lines():
    digest = "AB" * 32
    text = f"# saved daily\n\n{digest}  {DAYS[0]}.json\r\n{digest} *archive/manifests/{DAYS[1]}.json\n"
    assert parse_anchors(text) == [(DAYS[0], digest.lower()), (DAYS[1], digest.lower())]


def _copy_day(store: Path, source: str, target: str) -> Path:
    """Put the sealed files of ``source`` into another day, as an invented recording."""
    folder = store / "raw" / "telemetry" / "sensor"
    shutil.copytree(folder / source, folder / target)
    return folder / target


@pytest.mark.parametrize("flags", [(), ("--strict",), ("--day", DAYS[0])])
def test_a_covered_day_without_a_manifest_is_an_error(tmp_path, capsys, flags):
    root = tmp_path / "gap"
    clock = FakeClock(day_start_ms(DAYS[0]))
    with RawWriter(root / "raw", root / "state", clock=clock) as writer:
        for step in (2, 1):
            writer.append("control", ALL, control_payload("writer_start"))
            writer.append("telemetry", "sensor", {"temp_c": 21.4})
            writer.close_all()
            clock.advance(step * DAY_MS)
    assert not seal_pending(root / "raw", level=3, window_log=20, clock=clock).errors
    for day in (DAYS[0], DAYS[2]):
        build_manifest(root / "raw", root / "manifests", day, clock=clock)
    saved = _save(root, tmp_path / "saved.sha256", [DAYS[0], DAYS[2]])
    command = ["verify", "--store", str(root), "--anchors", str(saved), *flags]
    assert main(command) == 0
    _copy_day(root, DAYS[0], DAYS[1])
    capsys.readouterr()
    assert main([*command, "--json"]) == 1
    result = json.loads(capsys.readouterr().out)
    assert f"{DAYS[1]}: archive files but no manifest" in result["anchor_problems"]
    assert result["anchored_through"] is None


def test_files_from_before_the_first_manifest_are_named_as_not_covered(store, tmp_path, capsys):
    saved = _save(store, tmp_path / "saved.sha256", DAYS)
    _copy_day(store, DAYS[0], "2026-01-01")
    code, result = _verify(capsys, store, "--anchors", str(saved))
    assert code == 0
    assert result["days_not_anchored"] == ["2026-01-01"]
    assert main(["verify", "--store", str(store), "--anchors", str(saved)]) == 0
    assert f"match from {DAYS[0]} through {DAYS[-1]}; 1 day(s) not covered" in capsys.readouterr().out


@pytest.mark.parametrize("flags", [(), ("--day", DAYS[2])])
def test_a_file_beside_the_sealed_one_is_an_error_on_a_covered_day_only(store, tmp_path, capsys, flags):
    folder = store / "raw" / "telemetry" / "sensor"
    (sealed,) = (folder / DAYS[1]).glob("*.jsonl.zst")
    folder.joinpath(DAYS[1]).chmod(0o755)
    sealed.with_name(sealed.name.removesuffix(".zst")).write_bytes(b"{}\n")
    command = ["verify", "--store", str(store), *flags, "--json", "--anchors"]
    # Not covered: incomplete, as without --anchors.
    assert main([*command, str(_save(store, tmp_path / "first.sha256", DAYS[:1]))]) == 0
    capsys.readouterr()
    assert main([*command, str(_save(store, tmp_path / "all.sha256", DAYS))]) == 1
    (problem,) = json.loads(capsys.readouterr().out)["anchor_problems"]
    assert problem.startswith(f"{DAYS[1]}: unsealed file")


def test_a_new_key_on_a_covered_day_is_an_error(store, tmp_path, capsys):
    saved = _save(store, tmp_path / "saved.sha256", DAYS)
    folder = store / "raw" / "telemetry"
    shutil.copytree(folder / "sensor" / DAYS[0], folder / "invented" / DAYS[0])
    assert main(["verify", "--store", str(store), "--json", "--anchors", str(saved)]) == 1
    problems = json.loads(capsys.readouterr().out)["anchor_problems"]
    assert problems and all("unlisted" in problem for problem in problems)


def test_a_manifest_that_is_replaced_during_the_check_is_not_trusted(store, tmp_path, capsys, monkeypatch):
    saved = _save(store, tmp_path / "saved.sha256", DAYS)
    good = tmp_path / "good"
    shutil.copytree(store / "manifests", good)
    _rebuild_with_change(store, DAYS[1])
    rebuilt = tmp_path / "rebuilt"
    shutil.copytree(store / "manifests", rebuilt)
    # The chain is read from the original manifests, the file lists from the rebuilt ones, and back.
    shutil.rmtree(store / "manifests")
    shutil.copytree(good, store / "manifests")
    real = cli_module.read_chain

    def swap(manifest_dir):
        result = real(manifest_dir)
        shutil.rmtree(store / "manifests")
        shutil.copytree(rebuilt, store / "manifests")
        return result

    monkeypatch.setattr(cli_module, "read_chain", swap)
    assert main(["verify", "--store", str(store), "--anchors", str(saved)]) == 1
    assert f"{DAYS[1]}: manifest missing or unreadable" in capsys.readouterr().err


def test_saved_digests_can_come_from_a_pipe(store):
    text = (store / "manifests" / f"{DAYS[-1]}.json.sha256").read_bytes()
    read_end, write_end = os.pipe()
    os.write(write_end, text)
    os.close(write_end)
    try:
        assert main(["verify", "--store", str(store), "--anchors", f"/dev/fd/{read_end}"]) == 0
    finally:
        os.close(read_end)


@pytest.mark.parametrize("option", ["--raw-dir", "--state-dir", "--manifest-dir"])
def test_a_copy_inside_a_moved_part_of_the_store_is_refused(store, tmp_path, capsys, option):
    name = option.removeprefix("--").removesuffix("-dir")
    source = store / ("manifests" if name == "manifest" else name)
    moved = tmp_path / "elsewhere"
    source.rename(moved)
    link = tmp_path / "link"
    link.symlink_to(moved)
    copy = moved / "saved.sha256"
    copy.write_text("ab" * 32 + f"  {DAYS[0]}.json\n", encoding="utf-8")
    assert main(["verify", "--store", str(store), option, str(link), "--anchors", str(copy)]) == 2
    assert "inside the store" in capsys.readouterr().err


def test_verify_anchors_takes_capitals_and_reports_an_unreadable_manifest(store):
    manifests = store / "manifests"
    digest = manifest_sha256(manifests, DAYS[0])
    assert verify_anchors(manifests, [(DAYS[0], digest.upper())]) == []
    (manifests / f"{DAYS[0]}.json").unlink()
    (manifests / f"{DAYS[0]}.json").mkdir()
    assert verify_anchors(manifests, [(DAYS[0], digest)]) == [
        f"{DAYS[0]}: manifest cannot be compared with the saved digest"
    ]
