"""Check that docs/FORMAT.md describes the real store files, in both directions.

A small store is built with a writer restart in it, sealed, and two days are published.
The field names in the tables of docs/FORMAT.md are then compared with the field names
of the real files: every documented field must exist, and every field in a real file
must have a line in the document, so a new field without a line makes the test fail.
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

from rawseal import ALL, DAY_MS, FakeClock, RawWriter, build_manifest, control_payload, seal_pending
from rawseal.timeutil import day_start_ms

SRC = Path(__file__).resolve().parents[1]
DOC = (SRC / "docs" / "FORMAT.md").read_text(encoding="utf-8")
START = day_start_ms("2026-01-15")

SECTIONS = {
    "record": "One record",
    "seal.json": "`HH.seal.json`",
    "manifest": "The daily manifest",
    "files[]": "`files[]` entry",
    "totals": "`totals`",
    "completeness": "`completeness`",
    "prev": "`prev`",
    "stats": "`stats` (per stream)",
}


def _documented(section: str) -> set[str]:
    """First-column backticked names of the table under a `###`/`##` heading."""
    heading = SECTIONS[section]
    match = re.search(rf"^#+ {re.escape(heading)}\s*$", DOC, re.M)
    assert match, f"FORMAT.md has no section {heading!r}"
    rest = DOC[match.end():]
    lines = rest.splitlines()
    fields = set()
    for line in lines:
        if line.startswith("#"):
            break
        row = re.match(r"^\|\s*`([^`]+)`", line)
        if row:
            fields.add(row.group(1))
    assert fields, f"no table rows found under {heading!r}"
    return fields


@pytest.fixture(scope="module")
def store(tmp_path_factory: pytest.TempPathFactory) -> dict:
    """A sealed two-day store whose writer restarted between two seq blocks."""
    root = tmp_path_factory.mktemp("format-store")
    store = root / "store"
    clock = FakeClock(START)
    with RawWriter(store / "raw", store / "state", clock, seq_block=100) as w:
        for n in range(3):
            w.append("telemetry", "sensor-a", {"n": n},
                     meta={"source": "format-doc-fixture"} if n == 0 else None)
        w.flush()

    # A second writer instance reserves a fresh seq block, which the manifest reads
    # as a restart once it sees the writer_start event next to the gap.
    clock.advance(DAY_MS + 3_600_000)
    with RawWriter(store / "raw", store / "state", clock, seq_block=100) as w:
        w.append("control", ALL, control_payload("writer_start"))
        w.append("telemetry", "sensor-a", {"n": 99})
        w.flush()
        w.close_all()
    clock2 = FakeClock(START + 4 * DAY_MS)
    report = seal_pending(store / "raw", clock=clock2)
    assert not report.errors, report.errors
    for day in ("2026-01-15", "2026-01-16"):
        man = build_manifest(store / "raw", store / "manifests", day, clock=clock2)
        if day == "2026-01-16":
            # The restart event and its fresh seq block land in the second day.
            assert man["completeness"]["restarts"], "no restart detected in the fixture"
            assert man["completeness"]["restart_skips"], "restart did not explain the seq gap"

    # Adopt one orphan hour: drop its seal.json and rebuild it with --adopt-orphans, so
    # the adopted seal.json variant that FORMAT.md describes is covered by the test too.
    victim = sorted((store / "raw").rglob("*.seal.json"))[0]
    victim.unlink()
    report = seal_pending(store / "raw", clock=clock2, adopt_orphans=True)
    assert not report.errors, report.errors
    adopted_meta = json.loads(victim.read_text(encoding="utf-8"))
    assert adopted_meta.get("adopted") is True, "no adopted seal.json in the fixture"
    return {"store": store, "day": "2026-01-15", "adopted_meta": adopted_meta}


def _real_fields(obj: dict) -> set[str]:
    return set(obj)


def test_doc_and_real_files_agree(store: dict) -> None:
    s = store["store"]
    # One record: decompress a sealed hour and take its first line.
    sealed = sorted(s.glob("raw/telemetry/sensor-a/*/*.jsonl.zst"))
    assert sealed
    import zstandard
    with open(sealed[0], "rb") as fh:
        text = zstandard.ZstdDecompressor().stream_reader(fh).read().decode("utf-8")
    record = json.loads(text.splitlines()[0])

    seal_meta = json.loads(next(s.rglob("*.seal.json")).read_text(encoding="utf-8"))
    adopted_meta = store["adopted_meta"]
    manifest = json.loads((s / "manifests" / "2026-01-16.json").read_text(encoding="utf-8"))
    real = {
        "record": _real_fields(record),
        "seal.json": _real_fields(seal_meta) | _real_fields(adopted_meta),
        "manifest": _real_fields(manifest),
        "files[]": _real_fields(manifest["files"][0]),
        "totals": _real_fields(manifest["totals"]),
        "completeness": _real_fields(manifest["completeness"]),
        "prev": _real_fields(manifest["prev"]),
    }

    for section, fields in real.items():
        documented = _documented(section)
        if section == "seal.json" and '"adopted": true' in DOC:
            documented |= {"adopted"}  # prose note, not a table row
        extra = fields - documented
        missing = documented - fields
        assert not extra, f"field(s) {sorted(extra)} in a real {section} but not in FORMAT.md"
        assert not missing, f"field(s) {sorted(missing)} in FORMAT.md but not in a real {section}"


def test_stats_table_matches_a_manifest(store: dict) -> None:
    s = store["store"]
    manifest = json.loads((s / "manifests" / "2026-01-15.json").read_text(encoding="utf-8"))
    documented = _documented("stats")
    real = set(next(iter(manifest["stats"].values())))
    assert real == documented, (sorted(real - documented), sorted(documented - real))


def test_doc_links_and_no_duplicate_explanations(store: dict) -> None:
    readme = (SRC / "README.md").read_text(encoding="utf-8")
    design = (SRC / "docs" / "DESIGN.md").read_text(encoding="utf-8")
    assert "FORMAT.md" in readme and "FORMAT.md" in design
    # The record envelope's field rules live once, in FORMAT.md, not in the README.
    assert "strictly increasing global integer sequence number" not in readme
    assert "- `seq`:" not in readme


@pytest.mark.skipif(
    not (shutil.which("jq") and shutil.which("sha256sum")), reason="needs jq and sha256sum"
)
@pytest.mark.parametrize(
    ("day", "previous", "status", "says"),
    [
        ("2026-01-16", "unchanged", 0, "prev 2026-01-15: OK"),
        ("2026-01-16", "changed", 1, "prev 2026-01-15: DIFFERENT"),
        ("2026-01-16", "missing", 1, "prev 2026-01-15: DIFFERENT"),
        ("2026-01-15", "unchanged", 0, "first day: no previous manifest"),
    ],
)
def test_step_2_of_the_day_check_ends_with_its_result(
    store: dict, tmp_path: Path, day: str, previous: str, status: int, says: str
) -> None:
    """The commands of the page tell a script, too, that the previous manifest changed."""
    match = re.search(r"^# 2\. .*?^(if .*?^fi)$", DOC, re.M | re.S)
    assert match, "FORMAT.md has no step 2"
    folder = tmp_path / "manifests"
    shutil.copytree(store["store"] / "manifests", folder)
    earlier = folder / "2026-01-15.json"
    if previous == "missing":
        earlier.unlink()
    elif previous == "changed":
        data = earlier.read_bytes()
        earlier.unlink()  # published manifests are read-only
        earlier.write_bytes(data + b"\n")
    done = subprocess.run(
        ["sh", "-c", f"DAY={day}\n{match.group(1)}"],
        cwd=folder, capture_output=True, text=True, check=False,
    )
    assert (done.returncode, done.stdout.strip()) == (status, says), done.stderr
