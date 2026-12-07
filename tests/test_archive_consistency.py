"""Regression checks for live recovery, envelope validation, and manifest publication."""

from __future__ import annotations

import errno
import json
import os
from pathlib import Path

import pytest

import rawseal.manifest as manifest_module
import rawseal.sealer as sealer_module
import rawseal.writer as writer_module
from rawseal import FakeClock, RawWriter, TailReader, build_manifest, iter_events, seal_pending
from rawseal.manifest import NotReady
from rawseal.paths import file_id
from rawseal.timeutil import DAY_MS, day_start_ms

DAY = "2026-01-15"
START = day_start_ms(DAY)


@pytest.mark.parametrize("previous_event", [True, False])
@pytest.mark.parametrize("legacy_marker", [True, False])
def test_tail_resumes_after_partial_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, previous_event: bool, legacy_marker: bool,
) -> None:
    raw, state = tmp_path / "raw", tmp_path / "state"
    clock = FakeClock(START)
    initial_key = "sensor" if previous_event else "other"
    with TailReader(raw, state, fill_bytes=12) as tail:
        writer = RawWriter(raw, state, clock)
        initial = writer.append("telemetry", initial_key, "committed")
        writer.flush()
        if legacy_marker:
            writer_module.write_marker(state / writer_module.MARKER_NAME, initial.seq, initial.t)
        assert tail.poll() == [initial]
        writer.append("telemetry", "sensor", "uncommitted")
        fd = writer._files[("telemetry", "sensor")].fd
        original_write = os.write
        short = False

        def write_then_fail(target: int, data: bytes) -> int:
            nonlocal short
            if target != fd:
                return original_write(target, data)
            if short:
                raise OSError(errno.EIO, "test write failure")
            short = True
            return original_write(target, data[:8])

        with monkeypatch.context() as patches:
            patches.setattr(writer_module.os, "write", write_then_fail)
            with pytest.raises(OSError, match="test write failure"):
                writer.flush()
        with monkeypatch.context() as patches:
            if not legacy_marker:
                def unexpected_read(*args: object) -> bytes:
                    pytest.fail("tail read beyond the published byte positions")

                patches.setattr(os, "pread", unexpected_read)
            assert tail.poll() == []
        writer.close()

        with RawWriter(raw, state, clock) as recovered:
            replacement = recovered.append("telemetry", "sensor", "recovered")
            recovered.flush()
            assert tail.poll() == [replacement]
            assert tail.poll() == []
        assert list(iter_events(raw)) == [initial, replacement]


@pytest.mark.parametrize(("field", "value"), [("meta", []), ("stream", 1), ("key", None)])
def test_archive_rejects_invalid_event_envelope(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, field: str, value: object,
) -> None:
    raw, manifests = tmp_path / "raw", tmp_path / "manifests"
    fid = file_id("telemetry", "sensor", START)
    closed = fid.closed_path(raw)
    closed.parent.mkdir(parents=True)
    closed.write_text(json.dumps({"seq": 1, "t": START, "payload": 7, field: value}) + "\n")
    with pytest.raises(ValueError, match=field):
        list(iter_events(raw))
    report = seal_pending(raw)
    assert any(field in message for message in report.errors)
    assert not fid.sealed_path(raw).exists()

    # Emulate the earlier sealer to produce matching archive bytes and metadata.
    def legacy_parse(line: bytes) -> tuple[int, int, dict[str, object]]:
        return 1, START, json.loads(line)

    with monkeypatch.context() as patches:
        patches.setattr(sealer_module, "parse_record_line", legacy_parse)
        assert not seal_pending(raw).errors
    clock = FakeClock(START + DAY_MS)
    manifest = build_manifest(raw, manifests, DAY, clock, write=False)
    assert any(field in message for message in manifest["completeness"]["problems"])
    with pytest.raises(NotReady, match="incomplete"):
        build_manifest(raw, manifests, DAY, clock, strict=True)
    assert not (manifests / f"{DAY}.json").exists()


def test_finalizing_yesterday_allows_creating_todays_first_hour(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw, state, manifests = tmp_path / "raw", tmp_path / "state", tmp_path / "manifests"
    clock = FakeClock(START)
    with RawWriter(raw, state, clock) as writer:
        first = writer.append("telemetry", "sensor", 1)
        writer.close_all()
        assert not seal_pending(raw).errors
        clock.advance(DAY_MS)
        original_verify = manifest_module.verify_entries

        def verify_with_append(*args: object, **kwargs: object) -> list[str]:
            event = writer.append("telemetry", "sensor", 2)
            assert event.seq == first.seq + 1
            return original_verify(*args, **kwargs)

        with monkeypatch.context() as patches:
            patches.setattr(manifest_module, "verify_entries", verify_with_append)
            assert build_manifest(raw, manifests, DAY, clock, strict=True)["completeness"]["complete"]
        writer.flush()
    assert [event.payload for event in iter_events(raw)] == [1, 2]
