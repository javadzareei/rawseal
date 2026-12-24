"""Listings of a store: the same result as a plain walk, without parsing the whole history."""

from __future__ import annotations

import json
import os
import random
from pathlib import Path

import pytest

import rawseal.paths as paths
from rawseal import days_present, list_files, parse_path, seal_pending
from rawseal.paths import (
    ALL,
    CLOSED,
    PART,
    SEAL_META,
    SEALED,
    TMP,
    RawFileId,
    newest_files,
    unfinished_files,
)
from rawseal.sealer import status_dict
from rawseal.timeutil import DAY_MS, day_start_ms, day_str
from rawseal.writer import recover_parts

STREAMS = ("ticks", "ev_1", "Upper", "raw data")
KEYS = ("A", "B.1", ALL, "bad key", "...")
DAYS = tuple(f"2026-01-0{n}" for n in range(1, 7)) + ("2026-02-30", "notaday")
HOURS = ("00", "05", "23", "24", "5", "05\n")
COMMON = (".jsonl.zst", ".seal.json")
RARE = (
    ".jsonl", ".jsonl.part", ".jsonl.zst.ab.tmp", ".seal.json.tmp", ".jsonl.tmp", ".seal.json.lost",
    ".jsonl.part.orphan", "", ".", ".JSONL", "..jsonl", ".jsonl.zst ",
)


def random_store(raw: Path, rng: random.Random) -> None:
    """Fill ``raw`` with raw files, names that only look like them, folders and links."""
    fill = rng.uniform(0.2, 1.0)
    for stream in rng.sample(STREAMS, 3):
        for key in rng.sample(KEYS, 3):
            for day in rng.sample(DAYS, 5):
                folder = raw / stream / key / day
                folder.mkdir(parents=True)
                for hour in HOURS:
                    names = [hour + end for end in COMMON if rng.random() < fill]
                    names += [hour + end for end in RARE if rng.random() < 0.1 * fill]
                    for name in names:
                        kind = rng.random()
                        if os.path.lexists(folder / name):
                            continue  # 05.JSONL is 05.jsonl on a disk that ignores case
                        if kind < 0.03:
                            (folder / name).mkdir()
                        elif kind < 0.06:
                            (folder / name).symlink_to("nowhere")
                        else:
                            (folder / name).touch()
    (raw / "notes.txt").touch()
    (raw / "empty" / "A").mkdir(parents=True)
    (raw / "empty" / "05.jsonl").touch()
    (raw / "linked").symlink_to(rng.choice(STREAMS))


def plain_walk(raw: Path) -> list[tuple[RawFileId, Path, str]]:
    """Parse the path of every file, four levels deep, and sort the raw files."""
    files = []
    for path in raw.glob("*/*/*/*"):
        parsed = parse_path(path)
        if parsed is not None:
            files.append((parsed[0], path, parsed[1]))
    return sorted(files, key=lambda f: (f[0], f[2], str(f[1])))


@pytest.mark.parametrize("seed", range(25))
def test_listings_match_a_plain_walk(tmp_path: Path, seed: int) -> None:
    rng = random.Random(seed)
    random_store(tmp_path, rng)
    everything = plain_walk(tmp_path)
    assert everything and list_files(tmp_path) == everything

    for states in ((PART,), (CLOSED, SEAL_META), (SEALED, TMP), (), ("unknown",)):
        wanted = [f for f in everything if f[2] in states]
        assert list_files(tmp_path, states=states) == wanted
        for n_days in (0, 1, 2, 99):
            days = sorted({f[0].day for f in wanted})[-n_days:] if n_days else []
            newest = [f for f in wanted if f[0].day in days]
            assert newest_files(tmp_path, n_days, states=iter(states)) == newest

    chosen = [f for f in everything if f[0].key in ("A", ALL) and f[0].day == DAYS[1]]
    assert list_files(tmp_path, days=[DAYS[1]], keys=["A"], include_all_key=True) == chosen
    assert list_files(tmp_path, streams=["ticks", "ticks", "gone"]) == [
        f for f in everything if f[0].stream == "ticks"
    ]
    assert set(days_present(tmp_path)) >= {f[0].day for f in everything}

    def finished(fid: RawFileId) -> bool:
        names = {n for n in os.listdir(fid.dir(tmp_path)) if n.split(".")[0] == fid.hour}
        return names == {f"{fid.hour}.jsonl.zst", f"{fid.hour}.seal.json"}

    assert unfinished_files(tmp_path) == [f for f in everything if not finished(f[0])]


def test_an_idle_pass_does_not_parse_the_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw = tmp_path / "raw"
    now = day_start_ms("2026-03-01")
    for n in range(1, 41):
        folder = raw / "ticks" / "A" / day_str(now - n * DAY_MS)
        folder.mkdir(parents=True)
        for hour in range(24):
            (folder / f"{hour:02d}.jsonl.zst").touch()
            meta = {"last_seq": 1000 - n, "last_t": now - n * DAY_MS}
            (folder / f"{hour:02d}.seal.json").write_text(json.dumps(meta), encoding="utf-8")
    parsed: list[str] = []
    real_parse = paths._parse_name
    monkeypatch.setattr(paths, "_parse_name", lambda name: (parsed.append(name), real_parse(name))[1])

    report = recover_parts(raw, now)
    assert (report.max_seq, report.max_t) == (999, now - DAY_MS)
    assert len(parsed) == 2 * 24  # the seal.json files of the newest two days

    parsed.clear()
    idle = seal_pending(raw)
    status = status_dict(idle, raw, now, {})
    assert (idle.sealed, idle.repaired, idle.errors, status["pending"]) == ([], [], [], 0)
    assert parsed == []

    # Work that is left in the oldest day is still found, and only that hour is parsed.
    oldest = raw / "ticks" / "A" / day_str(now - 40 * DAY_MS)
    (oldest / "03.seal.json").unlink()
    (oldest / "04.jsonl.zst.ab.tmp").touch()
    late = seal_pending(raw)
    assert late.repaired == [f"removed 04.jsonl.zst.ab.tmp in {oldest}"]
    assert len(late.errors) == 1 and "03.jsonl.zst: sealed file has no seal.json" in late.errors[0]
    assert sorted(parsed) == [
        "03.jsonl.zst", "04.jsonl.zst", "04.jsonl.zst.ab.tmp", "04.seal.json",
    ]


def test_recovery_passes_over_newer_days_without_closed_files(tmp_path: Path) -> None:
    """Empty day folders and a day that only holds an open file do not count as the newest days."""
    for day, name, seq in (
        ("2026-01-01", "00.seal.json", 90), ("2026-01-02", "00.seal.json", 7),
        ("2026-01-03", "00.seal.json", 5), ("2026-01-05", "00.jsonl.part", 3),
    ):
        folder = tmp_path / "ticks" / "A" / day
        folder.mkdir(parents=True)
        record = {"seq": seq, "t": 1, "stream": "ticks", "key": "A"} if "part" in name else {"last_seq": seq}
        (folder / name).write_text(json.dumps(record) + "\n", encoding="utf-8")
    (tmp_path / "ticks" / "A" / "2026-01-06").mkdir()
    assert recover_parts(tmp_path, day_start_ms("2026-01-05")).max_seq == 7


def test_the_streams_filter_reaches_every_scan(tmp_path: Path) -> None:
    """Files of another stream are neither recovered, sealed nor counted as pending."""
    now = day_start_ms("2026-01-03")
    for stream, seq in (("ticks", 5), ("other", 90)):
        folder = tmp_path / stream / "A" / "2026-01-01"
        folder.mkdir(parents=True)
        record = {"seq": seq, "t": day_start_ms("2026-01-01"), "stream": stream, "key": "A", "payload": {}}
        (folder / "00.jsonl").write_text(json.dumps(record) + "\n", encoding="utf-8")
    assert recover_parts(tmp_path, now, streams=["ticks"]).max_seq == 5
    report = seal_pending(tmp_path, streams=["ticks"])
    assert report.sealed == ["raw/ticks/A/2026-01-01/00.jsonl.zst"] and not report.errors
    assert status_dict(report, tmp_path, now, {}, streams=["ticks"])["pending"] == 0
    assert status_dict(report, tmp_path, now, {})["pending"] == 1
    for scan in (list_files, newest_files, unfinished_files, days_present):
        with pytest.raises(ValueError, match="invalid stream name"):
            scan(tmp_path, *([2] if scan is newest_files else []), streams=["../ticks"])
