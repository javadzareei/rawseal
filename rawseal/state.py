"""Compare the state files of a writer with the archive, without changing anything.

``state/`` tells the next writer which number comes next (``seq_hwm``) and which bytes a
flush confirmed (``flushed.json``). After a restored backup or a copied folder these files
can be older or newer than the archive next to them.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from .fsutil import read_json, read_json_dict
from .paths import (
    CLOSED,
    PART,
    SEAL_META,
    RawFileId,
    days_present,
    list_files,
    parse_path,
    read_crash_gaps,
)
from .record import RecordTooLong, seq_t
from .writer import MARKER_NAME, _last_line, _opt_int, check_marker


def verify_state(raw_dir: Path, state_dir: Path) -> list[str]:
    """Return what does not fit between the files in ``state_dir`` and the archive.

    Reported are a state file that cannot be read, bytes or records that ``flushed.json``
    confirms and the archive does not hold, a ``flushed.json`` older than the closed files,
    and a ``seq_hwm`` that is not above every number in use. A missing file or directory is
    not a problem: a copy of an archive does not need them.

    A ``flushed.json`` from earlier in the hour that is still open is not reported. It looks
    like the state after a crash, in which the records past the marker are cut on purpose.

    It can run next to a writer and a sealer. What the marker confirmed before the archive is
    read must be there, and after that the state files can only be newer.
    """
    raw_dir, state_dir = Path(raw_dir), Path(state_dir)
    if not state_dir.is_dir():
        return []
    problems: list[str] = []
    marker_path = state_dir / MARKER_NAME
    marker, error = _read_marker(marker_path)
    if error is not None:
        problems.append(f"{marker_path}: {error}")
    elif marker:
        problems.extend(f"{marker_path}: {text}" for text in _not_on_disk(raw_dir, marker))

    closed_seq = _newest_seq(raw_dir, (CLOSED, SEAL_META))
    newest = max(closed_seq, _newest_seq(raw_dir, (PART,)))
    marker, _error = _read_marker(marker_path)
    seq = _opt_int(marker.get("seq"))
    if seq is not None:
        newest = max(newest, seq)
        # unflushed="keep" closes hours with records past the marker and writes down which.
        kept = any(a <= seq + 1 and closed_seq <= b for a, b in read_crash_gaps(raw_dir))
        if seq < closed_seq and not kept:
            problems.append(
                f"{marker_path}: confirms records up to seq {seq}, but closed files hold seq "
                f"{closed_seq}; it is older than the archive, and a writer that starts with it cuts "
                "every later record from the open files"
            )
    hwm_path = state_dir / "seq_hwm"
    try:
        hwm = int(hwm_path.read_text(encoding="utf-8").strip() or 0)
    except FileNotFoundError:
        pass
    except OSError as exc:
        problems.append(f"{hwm_path}: {_unreadable(exc)}")
    except ValueError:
        problems.append(f"{hwm_path}: not a whole number")
    else:
        if newest and hwm <= newest:
            problems.append(f"{hwm_path}: the next number is {hwm}, but seq {newest} is already in use")
    status_path = state_dir / "sealer_status.json"
    try:
        if os.path.lexists(status_path) and not isinstance(read_json(status_path), dict):
            problems.append(f"{status_path}: not a JSON object")
    except OSError as exc:
        problems.append(f"{status_path}: {_unreadable(exc)}")
    return problems


def _unreadable(exc: OSError) -> str:
    return f"cannot be read ({exc.strerror})"


def _read_marker(path: Path) -> tuple[dict[str, Any], str | None]:
    """Like ``check_marker``, also for a file that this user may not read."""
    try:
        return check_marker(path)
    except OSError as exc:
        return {}, _unreadable(exc)


def _not_on_disk(raw_dir: Path, marker: dict[str, Any]) -> Iterator[str]:
    """Say which bytes and records the marker confirms and the archive does not hold."""
    found = 0
    complete = True
    for name, end in sorted((marker.get("file_ends") or {}).items()):
        parsed = parse_path(raw_dir / name)
        if parsed is None or parsed[1] != PART or _opt_int(end) is None:
            yield f"unusable entry for {name!r} in 'file_ends'"
            complete = False
            continue
        try:
            size, seq = _confirmed(raw_dir, parsed[0], end)
        except RecordTooLong:
            complete = False  # the size of a record says nothing about the state files
            continue
        except (OSError, ValueError) as exc:
            yield f"confirms {end} bytes of {name}, but they cannot be read: {exc}"
            complete = False
            continue
        if size < end:
            yield f"confirms {end} bytes of {name}, but the archive holds {size}"
            complete = False
        found = max(found, seq)
    if not marker.get("file_ends"):  # written by an older version
        found = _newest_seq(raw_dir, (CLOSED, SEAL_META, PART))
    if complete and found < marker["seq"]:
        yield f"confirms records up to seq {marker['seq']}, but the newest one in the archive is {found}"


def _confirmed(raw_dir: Path, fid: RawFileId, end: int) -> tuple[int, int]:
    """Return the size of an hour's content and the last ``seq`` in its first ``end`` bytes.

    The states are looked up in the order in which a file goes through them, so an hour that
    is closed or sealed in the meantime is still found. Size and ``seq`` may come from two
    states: a writer that restarts after a crash cuts the open file before it closes it.
    """
    size = seq = 0
    for path in (fid.part_path(raw_dir), fid.closed_path(raw_dir)):
        try:
            found = os.path.getsize(path)
            line = _last_line(path, first_bytes=end)
        except FileNotFoundError:
            continue
        size, seq = max(size, found), max(seq, seq_t(line)[0] if line else 0)
    meta = read_json_dict(fid.seal_meta_path(raw_dir))
    return (
        max(size, _opt_int(meta.get("content_bytes")) or 0),
        max(seq, _opt_int(meta.get("last_seq")) or 0),
    )


def _newest_seq(raw_dir: Path, states: tuple[str, ...]) -> int:
    """Return the highest ``seq`` on the newest day with such files, 0 without any.

    Files that cannot be read are left out. An open file may end in damaged lines after a
    crash, and the next writer repairs them; other files are checked by the sealer.
    """
    for day in reversed(days_present(raw_dir)):
        newest = 0
        for _fid, path, state in list_files(raw_dir, days=[day], states=states):
            try:
                if state == SEAL_META:
                    seq = _opt_int(read_json_dict(path).get("last_seq"))
                else:
                    line = _last_line(path)
                    seq = seq_t(line)[0] if line else None
            except (OSError, ValueError):
                continue
            newest = max(newest, seq or 0)
        if newest:
            return newest
    return 0
