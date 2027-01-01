"""Seal identity, orphaned lifecycle files, provisional rebuilds and cross-day completeness."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

import pytest

import rawseal.sealer as sealer_module
from rawseal import ALL, FakeClock, RawWriter, build_manifest, control_payload, seal_pending
from rawseal.cli import main
from rawseal.manifest import NotReady
from rawseal.paths import RawFileId
from rawseal.sealer import SealError, seal_file
from rawseal.timeutil import DAY_MS, HOUR_MS, day_start_ms

DAY1, DAY2, DAY3, DAY4 = "2026-01-15", "2026-01-16", "2026-01-17", "2026-01-18"


def record(
    root: Path, day: str, *, restart: bool = False, count: int = 2, lose_first: bool = False,
) -> None:
    clock = FakeClock(day_start_ms(day) + 60_000)
    with RawWriter(root / "raw", root / "state", clock, seq_block=10) as writer:
        if restart:
            writer.append("control", ALL, control_payload("writer_start"))
        if lose_first:
            writer.append("telemetry", "lost", {"n": -1})
        for n in range(count):
            writer.append("telemetry", "sensor", {"n": n})
            clock.advance(1_000)
        writer.close_all()
    assert not seal_pending(root / "raw", level=3, window_log=20).errors
    if lose_first:
        fid = RawFileId(day, "00", "telemetry", "lost")
        fid.sealed_path(root / "raw").unlink()
        fid.seal_meta_path(root / "raw").unlink()


def after(day: str) -> FakeClock:
    return FakeClock(day_start_ms(day) + DAY_MS + HOUR_MS)


def closed_hour(root: Path) -> RawFileId:
    clock = FakeClock(day_start_ms(DAY1))
    with RawWriter(root / "raw", root / "state", clock) as writer:
        writer.append("telemetry", "sensor", {"n": 1})
        writer.close_all()
    return RawFileId(DAY1, "00", "telemetry", "sensor")


def test_seal_meta_describes_the_file_that_was_renamed(tmp_path: Path) -> None:
    fid = closed_hour(tmp_path)
    raw = tmp_path / "raw"
    meta = seal_file(raw, fid, level=3, window_log=20)
    data = fid.sealed_path(raw).read_bytes()
    assert meta["zst_sha256"] == hashlib.sha256(data).hexdigest()
    assert meta["zst_bytes"] == len(data)


def test_swap_after_rename_is_refused_and_closed_copy_kept(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    fid = closed_hour(tmp_path)
    raw = tmp_path / "raw"
    real_replace = os.replace

    def replace_then_swap(src, dst):
        real_replace(src, dst)
        if str(dst).endswith(".jsonl.zst"):
            other = Path(str(dst) + ".other")
            other.write_bytes(b"not the verified archive")
            real_replace(other, dst)

    monkeypatch.setattr(sealer_module.os, "replace", replace_then_swap)
    with pytest.raises(SealError, match="changed"):
        seal_file(raw, fid, level=3, window_log=20)
    assert fid.closed_path(raw).exists()
    assert not fid.seal_meta_path(raw).exists()


def test_sealed_file_without_seal_json_can_be_adopted(tmp_path: Path) -> None:
    record(tmp_path, DAY1)
    raw = tmp_path / "raw"
    fid = RawFileId(DAY1, "00", "telemetry", "sensor")
    original = json.loads(fid.seal_meta_path(raw).read_text())
    fid.seal_meta_path(raw).unlink()

    report = seal_pending(raw)
    assert report.errors and "--adopt-orphans" in report.errors[0]

    assert main(["seal", "--store", str(tmp_path), "--adopt-orphans"]) == 0
    adopted = json.loads(fid.seal_meta_path(raw).read_text())
    assert adopted["adopted"] is True
    for name in ("lines", "content_sha256", "zst_sha256", "first_seq", "last_seq", "first_t", "last_t"):
        assert adopted[name] == original[name]
    assert not seal_pending(raw).errors
    manifest = build_manifest(raw, tmp_path / "manifests", DAY1, after(DAY1), write=False)
    assert manifest["completeness"]["complete"]


def test_seal_json_of_a_lost_file_is_set_aside(tmp_path: Path) -> None:
    record(tmp_path, DAY1)
    raw = tmp_path / "raw"
    fid = RawFileId(DAY1, "00", "telemetry", "sensor")
    fid.sealed_path(raw).unlink()

    report = seal_pending(raw)
    assert report.errors and "backup" in report.errors[0]
    problems = build_manifest(raw, tmp_path / "m", DAY1, after(DAY1), write=False)["completeness"]["problems"]
    assert any("do not match up" in p for p in problems)

    report = seal_pending(raw, adopt_orphans=True)
    assert not report.errors
    assert report.repaired and ".lost" in report.repaired[0]
    lost = fid.seal_meta_path(raw).with_name(fid.seal_meta_path(raw).name + ".lost")
    assert lost.exists() and not fid.seal_meta_path(raw).exists()
    problems = build_manifest(raw, tmp_path / "m", DAY1, after(DAY1), write=False)["completeness"]["problems"]
    assert not any("do not match up" in p for p in problems)


def test_provisional_manifest_can_be_rebuilt_on_a_live_day(tmp_path: Path) -> None:
    raw, manifests = tmp_path / "raw", tmp_path / "manifests"
    record(tmp_path, DAY1, count=1)
    live = FakeClock(day_start_ms(DAY1) + 3 * HOUR_MS)
    first = build_manifest(raw, manifests, DAY1, live, provisional=True)
    with RawWriter(raw, tmp_path / "state", FakeClock(day_start_ms(DAY1) + HOUR_MS + 5)) as writer:
        writer.append("telemetry", "sensor", {"n": 9})
        writer.close_all()
    assert not seal_pending(raw).errors

    second = build_manifest(raw, manifests, DAY1, live, provisional=True)
    assert second["totals"]["lines"] == first["totals"]["lines"] + 1
    path = manifests / f"{DAY1}.provisional.json"
    data = path.read_bytes()
    digest = path.with_name(path.name + ".sha256").read_text().split()[0]
    assert digest == hashlib.sha256(data).hexdigest()
    assert json.loads(data)["totals"]["lines"] == second["totals"]["lines"]
    assert not (manifests / f"{DAY1}.json").exists()


def test_continuity_uses_the_newest_earlier_manifest(tmp_path: Path) -> None:
    raw, manifests = tmp_path / "raw", tmp_path / "manifests"
    record(tmp_path, DAY1)
    build_manifest(raw, manifests, DAY1, after(DAY1))
    # Nothing was recorded on DAY2. The new writer on DAY3 skips the rest of its seq block,
    # and its first event is lost afterwards: only that one is a real gap.
    record(tmp_path, DAY3, lose_first=True)
    manifest = build_manifest(raw, manifests, DAY3, after(DAY3), write=False)
    assert manifest["prev"]["day"] == DAY1
    assert manifest["completeness"]["missing_seq"] == [[11, 11]]
    assert not manifest["completeness"]["complete"]


def test_empty_day_manifest_does_not_hide_next_day_gap(tmp_path: Path) -> None:
    """An empty-day manifest (last_seq=null) must not weaken continuity checks."""
    raw, manifests = tmp_path / "raw", tmp_path / "manifests"
    record(tmp_path, DAY1)
    build_manifest(raw, manifests, DAY1, after(DAY1))
    # A quiet day still gets a manifest, with no last_seq.
    build_manifest(raw, manifests, DAY2, after(DAY2))
    # DAY3 loses its first event, which only DAY1's seq can show.
    record(tmp_path, DAY3, lose_first=True)
    manifest = build_manifest(raw, manifests, DAY3, after(DAY3), write=False)
    assert manifest["prev"]["day"] == DAY2
    assert manifest["completeness"]["missing_seq"] == [[11, 11]]
    assert not manifest["completeness"]["complete"]


def test_several_empty_days_in_a_row_still_report_the_gap(tmp_path: Path) -> None:
    """Multiple consecutive empty-day manifests must not hide a later gap."""
    raw, manifests = tmp_path / "raw", tmp_path / "manifests"
    record(tmp_path, DAY1)
    build_manifest(raw, manifests, DAY1, after(DAY1))
    build_manifest(raw, manifests, DAY2, after(DAY2))
    build_manifest(raw, manifests, DAY3, after(DAY3))
    # DAY4 loses its first event; continuity must still trace back to DAY1's seq.
    record(tmp_path, DAY4, lose_first=True)
    manifest = build_manifest(raw, manifests, DAY4, after(DAY4), write=False)
    assert manifest["prev"]["day"] == DAY3
    assert manifest["completeness"]["missing_seq"] == [[11, 11]]
    assert not manifest["completeness"]["complete"]


def test_store_whose_first_manifests_are_all_empty_has_no_false_gap(tmp_path: Path) -> None:
    """A store that starts with empty days must not report a gap on its first data."""
    raw, manifests = tmp_path / "raw", tmp_path / "manifests"
    build_manifest(raw, manifests, DAY1, after(DAY1))
    build_manifest(raw, manifests, DAY2, after(DAY2))
    record(tmp_path, DAY3)
    manifest = build_manifest(raw, manifests, DAY3, after(DAY3), write=False)
    assert manifest["prev"]["day"] == DAY2
    assert not manifest["completeness"]["missing_seq"]
    assert manifest["completeness"]["complete"]


def damage(manifests: Path, day: str, content: str) -> None:
    path = manifests / f"{day}.json"
    path.chmod(0o644)
    path.write_text(content, encoding="utf-8")


DAMAGED = [
    "", '{"version": 1, "to', "[]", "null", "{}", '{"totals": 7}', '{"totals": {}}',
    '{"totals": {"last_seq": "5"}}', '{"totals": {"last_seq": true}}',
]


@pytest.mark.parametrize("content", DAMAGED)
def test_damaged_manifest_directly_before_the_day_is_reported(tmp_path: Path, content: str) -> None:
    raw, manifests = tmp_path / "raw", tmp_path / "manifests"
    record(tmp_path, DAY1)
    build_manifest(raw, manifests, DAY1, after(DAY1))
    record(tmp_path, DAY2)
    damage(manifests, DAY1, content)
    completeness = build_manifest(raw, manifests, DAY2, after(DAY2), write=False)["completeness"]
    assert not completeness["complete"]
    [problem] = completeness["problems"]
    assert problem.startswith(f"{DAY1}: ")


def test_older_manifest_that_may_not_be_read_is_reported(tmp_path: Path) -> None:
    raw, manifests = tmp_path / "raw", tmp_path / "manifests"
    record(tmp_path, DAY1)
    build_manifest(raw, manifests, DAY1, after(DAY1))
    build_manifest(raw, manifests, DAY2, after(DAY2))
    (manifests / f"{DAY1}.json").unlink()
    (manifests / f"{DAY1}.json").mkdir()  # an OSError also for root
    [problem] = build_manifest(raw, manifests, DAY3, after(DAY3), write=False)["completeness"]["problems"]
    assert problem.startswith(f"{DAY1}: earlier manifest cannot be read as a regular file")


@pytest.mark.parametrize("content", DAMAGED)
def test_damaged_manifest_behind_an_empty_day_is_reported(tmp_path: Path, content: str) -> None:
    """The only day with a sequence cannot be read, so there is nothing to compare with."""
    raw, manifests = tmp_path / "raw", tmp_path / "manifests"
    record(tmp_path, DAY1)
    build_manifest(raw, manifests, DAY1, after(DAY1))
    build_manifest(raw, manifests, DAY2, after(DAY2))
    record(tmp_path, DAY3)
    damage(manifests, DAY1, content)
    completeness = build_manifest(raw, manifests, DAY3, after(DAY3), write=False)["completeness"]
    assert not completeness["complete"]
    [problem] = completeness["problems"]
    assert problem.startswith(f"{DAY1}: earlier manifest is damaged")
    with pytest.raises(NotReady, match="incomplete"):
        build_manifest(raw, manifests, DAY3, after(DAY3), strict=True)


def test_events_of_a_day_with_a_damaged_manifest_are_not_called_missing(tmp_path: Path) -> None:
    raw, manifests = tmp_path / "raw", tmp_path / "manifests"
    record(tmp_path, DAY1)
    build_manifest(raw, manifests, DAY1, after(DAY1))
    record(tmp_path, DAY2, restart=True)
    build_manifest(raw, manifests, DAY2, after(DAY2))
    build_manifest(raw, manifests, DAY3, after(DAY3))
    record(tmp_path, DAY4, restart=True)
    damage(manifests, DAY2, "")
    completeness = build_manifest(raw, manifests, DAY4, after(DAY4), write=False)["completeness"]
    # DAY1 is readable, but between it and DAY4 lie the events of DAY2.
    assert completeness["missing_seq"] == [] and completeness["restart_skips"] == []
    [problem] = completeness["problems"]
    assert problem.startswith(f"{DAY2}: ")


def test_damaged_manifest_that_the_search_does_not_need_changes_nothing(tmp_path: Path) -> None:
    raw, manifests = tmp_path / "raw", tmp_path / "manifests"
    record(tmp_path, DAY1)
    build_manifest(raw, manifests, DAY1, after(DAY1))
    record(tmp_path, DAY2, restart=True)
    build_manifest(raw, manifests, DAY2, after(DAY2))
    build_manifest(raw, manifests, DAY3, after(DAY3))
    record(tmp_path, DAY4, restart=True)
    clock = after(DAY4)
    before = build_manifest(raw, manifests, DAY4, clock, write=False)
    assert before["completeness"]["complete"]
    damage(manifests, DAY1, "")
    assert build_manifest(raw, manifests, DAY4, clock, write=False) == before


def test_downtime_is_reported_across_days(tmp_path: Path) -> None:
    raw, manifests = tmp_path / "raw", tmp_path / "manifests"
    record(tmp_path, DAY1)
    day1 = build_manifest(raw, manifests, DAY1, after(DAY1))
    record(tmp_path, DAY3, restart=True)
    comp = build_manifest(raw, manifests, DAY3, after(DAY3), write=False)["completeness"]
    assert comp["restart_skips"] and not comp["missing_seq"]
    assert comp["complete"]
    [gap] = comp["downtime"]
    assert gap["from_t"] == day1["totals"]["last_t"]
    assert gap["to_t"] == day_start_ms(DAY3) + 60_000
    assert comp["downtime_ms"] == gap["ms"] > DAY_MS


def test_day_with_data_but_no_manifest_blocks_a_later_publish(tmp_path: Path) -> None:
    raw, manifests = tmp_path / "raw", tmp_path / "manifests"
    record(tmp_path, DAY1)
    build_manifest(raw, manifests, DAY1, after(DAY1))
    record(tmp_path, DAY2, restart=True)
    record(tmp_path, DAY3, restart=True)
    dry = build_manifest(raw, manifests, DAY3, after(DAY3), write=False)
    assert any(DAY2 in p and "no manifest" in p for p in dry["completeness"]["problems"])
    with pytest.raises(NotReady, match=DAY2):
        build_manifest(raw, manifests, DAY3, after(DAY3))
    build_manifest(raw, manifests, DAY2, after(DAY2))
    assert build_manifest(raw, manifests, DAY3, after(DAY3))["completeness"]["complete"]


def test_events_outside_the_day_are_one_problem_line_per_file(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    raw, day0 = tmp_path / "raw", day_start_ms(DAY1)
    first_inside, last_inside = day0, day0 + DAY_MS - 1
    hours = {
        "00": [first_inside, *(day0 - 1 - n for n in range(50)), first_inside],
        "01": [last_inside, day0 + DAY_MS],
        "02": [first_inside, last_inside],
    }
    seq = 0
    for hour, times in hours.items():
        closed = RawFileId(DAY1, hour, "telemetry", "sensor").closed_path(raw)
        closed.parent.mkdir(parents=True, exist_ok=True)
        with closed.open("w") as fh:
            for t in times:
                seq += 1
                fh.write(json.dumps({"seq": seq, "t": t, "payload": None}) + "\n")
    assert not seal_pending(raw).errors

    comp = build_manifest(raw, tmp_path / "m", DAY1, after(DAY1), write=False)["completeness"]
    expected = [
        f"raw/telemetry/sensor/{DAY1}/00.jsonl.zst: 50 event(s) have t outside {DAY1} (seq 2 to 51)",
        f"raw/telemetry/sensor/{DAY1}/01.jsonl.zst: 1 event(s) have t outside {DAY1} (seq 54 to 54)",
    ]
    assert comp["problems"] == expected
    assert not comp["complete"]

    assert main(["manifest", "--store", str(tmp_path), "--day", DAY1, "--dry-run", "--strict"]) == 1
    assert capsys.readouterr().err == "".join(f"problem: {line}\n" for line in expected)
