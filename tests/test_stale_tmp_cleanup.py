"""A writer killed between ``mkstemp`` and ``os.replace`` leaves ``<name>.<rand>.tmp``.

The sealer cleans its own hour-file leftovers and ``build_manifest()`` the manifest
leftovers; a starting writer removes the leftovers of the four state files. Every
test here fails on code without the startup cleanup.
"""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path

import pytest

from rawseal import RawWriter
from rawseal.timeutil import Clock

LEFTOVERS = (
    ("raw", ".restart_skips.json"),
    ("raw", ".crash_gaps.json"),
    ("state", "flushed.json"),
    ("state", "seq_hwm"),
)


@pytest.fixture()
def store(tmp_path: Path) -> tuple[Path, Path]:
    raw = tmp_path / "raw"
    state = tmp_path / "state"
    raw.mkdir()
    state.mkdir()
    return raw, state


def _open_writer(raw: Path, state: Path):
    return RawWriter(raw, state, Clock(), streams=["control"])


@pytest.mark.parametrize("subdir,name", LEFTOVERS)
def test_a_leftover_of_each_state_file_is_removed_at_startup(
    store: tuple[Path, Path], subdir: str, name: str
) -> None:
    raw, state = store
    directory = raw if subdir == "raw" else state
    leftover = directory / f"{name}.gf1yzo27.tmp"
    leftover.write_text("garbage")
    with _open_writer(raw, state):
        pass
    assert not leftover.exists(), f"leftover {leftover.name} survived startup"


def test_leftovers_of_other_names_and_directories_stay(store: tuple[Path, Path]) -> None:
    raw, state = store
    keep = [
        raw / ".restart_skips.json.abc.tmpx",  # wrong suffix
        raw / ".restart_skips.json",  # no tmp marker
        raw / ".other.json.abc.tmp",  # another file's leftover
        raw / "unrelated.tmp",
        raw / ".restart_skips.json.abc.tmp.dir",  # wrong suffix
    ]
    for path in keep:
        if path.suffix == ".dir":
            path.mkdir()
        else:
            path.write_text("keep me")
    (raw / ".crash_gaps.json.xyz.tmp").mkdir()  # a directory named like a leftover
    # `flushed.json.backup.tmp` matches the mkstemp shape `<name>.<random>.tmp` of one
    # of the four names exactly, so it is indistinguishable from a real leftover and is
    # swept with the rest; anything that does not match that shape stays.
    swept = state / "flushed.json.backup.tmp"
    swept.write_text("looks like a leftover")
    with _open_writer(raw, state):
        pass
    for path in keep:
        assert path.exists(), f"{path.name} was removed"
    assert (raw / ".crash_gaps.json.xyz.tmp").is_dir()
    assert not swept.exists()


def test_a_symlink_leftover_is_removed_itself_but_never_its_target(
    store: tuple[Path, Path],
) -> None:
    raw, state = store
    target = raw / "target.txt"
    target.write_text("precious")
    link = raw / ".crash_gaps.json.sym.tmp"
    os.symlink(target, link)
    outside = raw / "outside-target.txt"
    outside.write_text("also precious")
    escaping = raw / ".restart_skips.json.out.tmp"
    os.symlink(outside, escaping)
    with _open_writer(raw, state):
        pass
    assert not link.exists() and not escaping.exists()
    assert target.read_text(encoding="utf-8") == "precious"
    assert outside.read_text(encoding="utf-8") == "also precious"


def test_a_real_leftover_written_by_the_writer_itself_is_not_confused(
    store: tuple[Path, Path],
) -> None:
    raw, state = store
    with _open_writer(raw, state) as w:
        w.append("control", "k1", {"value": 1})
        w.flush()
    # A clean close leaves no leftovers of the four names behind.
    for subdir, name in LEFTOVERS:
        directory = raw if subdir == "raw" else state
        assert not list(directory.glob(f"{name}.*.tmp"))
    # A writer killed between mkstemp and os.replace leaves its own leftover:
    # same name shape as atomic_write_bytes, real marker bytes it had written.
    killed_fd, killed_name = tempfile.mkstemp(prefix="flushed.json.", suffix=".tmp", dir=state)
    with os.fdopen(killed_fd, "w", encoding="utf-8") as fh:
        json.dump({"seq": 1, "t": 1}, fh)
    with _open_writer(raw, state) as w:
        w.append("control", "k2", {"value": 2})
        w.flush()
    assert not Path(killed_name).exists()


def test_a_second_writer_cannot_open_so_no_live_tmp_is_swept(
    store: tuple[Path, Path],
) -> None:
    from rawseal import InstanceLocked

    raw, state = store
    with _open_writer(raw, state), pytest.raises(InstanceLocked):
        # While the first writer holds both locks, no second writer can exist in this
        # store, so the startup sweep can never race a live ``atomic_write_bytes``.
        _open_writer(raw, state)
