"""Command-line interface for rawseal.

Subcommands:
* ``rawseal seal``: compress and verify pending closed hour files.
* ``rawseal manifest``: build or list daily hash-chained manifests.
* ``rawseal verify``: verify manifest hash chain and sealed file digests.
* ``rawseal cat``: stream events in global ``seq`` order for a time window or day.
* ``rawseal tail``: read durable events up to ``state/flushed.json`` (optionally following).
* ``rawseal check``: look for gaps, damage and thin files in JSON Lines files of other recorders.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
import time
from collections import Counter
from collections.abc import Iterable, Sequence
from decimal import Decimal, DecimalException
from pathlib import Path
from typing import Any

from . import __version__
from .check import NS_PER_UNIT, TIME_UNITS, FileReport, check_files, iso_ns
from .fsutil import InstanceLocked, LockFileError
from .manifest import (
    DEFAULT_RESTART_EVENT,
    NotReady,
    build_manifest,
    compare_anchors,
    days_without_manifest,
    inventory_problems,
    load_checked_manifest,
    manifest_days,
    parse_anchors,
    read_chain,
    record_problems,
    verify_files,
    verify_volume,
)
from .paths import PART, list_files, validate_key, validate_stream
from .reader import TailReader, iter_events
from .record import DEFAULT_MAX_RECORD_BYTES, DamagedFile, DamagedRecord, RecordTooLong, encode
from .sealer import Ownership, seal_pending
from .state import verify_state
from .timeutil import day_start_ms, next_day, parse_time_ms, validate_day
from .writer import MARKER_NAME, check_marker
from .zst import (
    DEFAULT_LEVEL,
    DEFAULT_WINDOW_LOG,
    MAX_LEVEL,
    MAX_WINDOW_LOG,
    MIN_LEVEL,
    MIN_WINDOW_LOG,
    check_level,
    check_window_log,
)


def _level_arg(text: str) -> int:
    try:
        return check_level(int(text))
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"must be an integer from {MIN_LEVEL} to {MAX_LEVEL}"
        ) from None


def _window_log_arg(text: str) -> int:
    try:
        return check_window_log(int(text))
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"must be an integer from {MIN_WINDOW_LOG} to {MAX_WINDOW_LOG}"
        ) from None


def _store_dirs(args: argparse.Namespace) -> tuple[Path, Path, Path, Path]:
    store = Path(args.store)
    raw_dir = Path(args.raw_dir) if getattr(args, "raw_dir", None) else store / "raw"
    state_dir = Path(args.state_dir) if getattr(args, "state_dir", None) else store / "state"
    manifest_dir = (
        Path(args.manifest_dir) if getattr(args, "manifest_dir", None) else store / "manifests"
    )
    return store, raw_dir, state_dir, manifest_dir


def _validate_streams_and_keys(
    streams: Sequence[str] | None = None,
    keys: Sequence[str] | None = None,
) -> None:
    if streams:
        for stream in streams:
            validate_stream(stream)
    if keys:
        for key in keys:
            validate_key(key)


def _cmd_seal(args: argparse.Namespace) -> int:
    _store, raw_dir, _state_dir, _manifest_dir = _store_dirs(args)
    if args.owner_group and not args.owner_user:
        print("error: --owner-group requires --owner-user", file=sys.stderr)
        return 2
    if args.max_files is not None and args.max_files < 0:
        print("error: --max-files must be non-negative", file=sys.stderr)
        return 2
    try:
        _validate_streams_and_keys(streams=args.stream)
        owner = (
            Ownership.from_names(args.owner_user, args.owner_group or "")
            if args.owner_user
            else None
        )
    except (KeyError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    try:
        report = seal_pending(
            raw_dir,
            level=args.level,
            window_log=args.window_log,
            owner=owner,
            max_files=args.max_files,
            streams=args.stream,
            max_record_bytes=args.max_record_bytes,
            adopt_orphans=args.adopt_orphans,
        )
    except (InstanceLocked, LockFileError) as exc:
        if args.json:
            print(
                json.dumps(
                    {"sealed": [], "repaired": [], "errors": [str(exc)], "cpu_s": 0.0},
                    indent=2,
                )
            )
        else:
            print(f"error: {exc}", file=sys.stderr)
        return 1
    payload = {
        "sealed": report.sealed,
        "repaired": report.repaired,
        "errors": report.errors,
        "cpu_s": round(report.cpu_s, 3),
    }
    if args.json:
        print(json.dumps(payload, indent=2))
    else:
        print(
            f"sealed={len(report.sealed)} repaired={len(report.repaired)} "
            f"errors={len(report.errors)} cpu_s={payload['cpu_s']}"
        )
        for item in report.repaired:
            print(f"repaired: {item}")
        for err in report.errors:
            print(f"error: {err}", file=sys.stderr)
    return 1 if report.errors else 0


def _cmd_manifest(args: argparse.Namespace) -> int:
    _store, raw_dir, _state_dir, manifest_dir = _store_dirs(args)
    if args.list:
        days = manifest_days(manifest_dir)
        if args.json:
            print(json.dumps(days, indent=2))
        else:
            for day in days:
                print(day)
        return 0
    if not args.day:
        print("error: specify --day YYYY-MM-DD or --list", file=sys.stderr)
        return 2
    try:
        validate_day(args.day)
        _validate_streams_and_keys(streams=args.stream)
        _validate_streams_and_keys(streams=args.required_stream)
        if args.restart_stream is not None:
            validate_stream(args.restart_stream)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    if args.stream is not None and not args.dry_run:
        print("error: --stream needs --dry-run; a manifest file covers all streams", file=sys.stderr)
        return 2
    restart_event: str | None = args.restart_event if args.restart_event != "" else None
    try:
        manifest = build_manifest(
            raw_dir,
            manifest_dir,
            args.day,
            write=not args.dry_run,
            streams=args.stream,
            required_streams=args.required_stream,
            restart_stream=args.restart_stream,
            restart_event=restart_event,
            provisional=args.provisional,
            strict=args.strict and not args.dry_run,
            max_record_bytes=args.max_record_bytes,
        )
    except (NotReady, InstanceLocked, OSError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    if args.json:
        print(json.dumps(manifest, indent=2))
    else:
        comp = manifest["completeness"]
        totals = manifest["totals"]
        action = "checked (dry-run)" if args.dry_run else "wrote"
        kind = "provisional manifest" if args.provisional else "manifest"
        print(
            f"{action} {kind} {args.day}: files={totals['files']} "
            f"lines={totals['lines']} complete={comp['complete']}"
        )
        for prob in comp["problems"]:
            print(f"problem: {prob}", file=sys.stderr)
    if args.strict and not manifest["completeness"]["complete"]:
        return 1
    return 0


def _is_listed_in(directory: Path, info: os.stat_result) -> bool:
    """Whether the file behind ``info`` also has a name directly in ``directory``."""
    if not directory.is_dir():
        return False
    with os.scandir(directory) as entries:
        for entry in entries:
            try:
                if os.path.samestat(entry.stat(follow_symlinks=False), info):
                    return True
            except FileNotFoundError:  # a temporary file of a manifest that is being written
                continue
    return False


def _read_anchors(source: str, store_dirs: tuple[Path, ...], manifest_dir: Path) -> list[tuple[str, str]]:
    """Read saved manifest digests from a file, or from standard input for ``-``."""
    if source == "-":
        return parse_anchors(sys.stdin.read())
    path = Path(source).resolve()
    if any(path.is_relative_to(directory.resolve()) for directory in store_dirs):
        raise ValueError(
            f"{source} is inside the store; whoever can change the store can change it too, "
            "so keep it somewhere else"
        )
    # Open the name as given: a pipe such as /dev/fd/63 has no resolved path that can be opened.
    with Path(source).open(encoding="utf-8") as handle:
        if _is_listed_in(manifest_dir, os.fstat(handle.fileno())):
            raise ValueError(
                f"{source} is the same file as one in {manifest_dir}, for example a hard link; whoever "
                "can change the store can change it too, so save a separate copy"
            )
        return parse_anchors(handle.read())


def _cmd_verify(args: argparse.Namespace) -> int:
    store, raw_dir, state_dir, manifest_dir = _store_dirs(args)
    if args.strict and args.chain_only:
        print("error: --strict requires the archive inventory; omit --chain-only", file=sys.stderr)
        return 2
    if args.day:
        try:
            for day in args.day:
                validate_day(day)
        except ValueError as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 2
    if args.min_volume_ratio is not None:
        if args.chain_only:
            print("error: --min-volume-ratio needs the manifests; omit --chain-only", file=sys.stderr)
            return 2
        if not 0 < args.min_volume_ratio <= 1:
            print("error: --min-volume-ratio must be greater than 0 and at most 1", file=sys.stderr)
            return 2
    if args.baseline_days < 1:
        print("error: --baseline-days must be at least 1", file=sys.stderr)
        return 2
    expected_low = frozenset(args.expect_low_volume or ())
    if expected_low:
        if args.min_volume_ratio is None:
            print("error: --expect-low-volume needs --min-volume-ratio", file=sys.stderr)
            return 2
        try:
            for day in expected_low:
                validate_day(day)
        except ValueError as exc:
            print(f"error: --expect-low-volume: {exc}", file=sys.stderr)
            return 2

    anchors: list[tuple[str, str]] = []
    if args.anchors is not None:
        try:
            anchors = _read_anchors(args.anchors, (store, raw_dir, state_dir, manifest_dir), manifest_dir)
        except (OSError, ValueError) as exc:
            print(f"error: --anchors: {exc}", file=sys.stderr)
            return 2

    chain_problems: list[str] = []
    file_problems: list[str] = []
    coverage_problems: list[str] = []
    checked_days: list[str] = []
    digests: dict[str, str | None] = {}
    inventory: dict[str, list[str]] = {}
    raw_override = Path(args.raw_dir) if args.raw_dir else None

    if not manifest_dir.is_dir():
        chain_problems.append(f"manifest directory does not exist: {manifest_dir}")
    else:
        existing_days = manifest_days(manifest_dir)
        chain_problems, digests = read_chain(manifest_dir)
        days = args.day if args.day else existing_days
        volume_cache: dict[str, dict[str, int] | None] = {}
        if not days and not args.allow_empty:
            chain_problems.append(f"no manifests found in {manifest_dir}")
        elif not args.chain_only:
            for day in days:
                man = load_checked_manifest(manifest_dir, day, digests.get(day))
                if man is None:
                    file_problems.append(f"{day}: manifest missing or unreadable")
                    coverage_problems.append(f"{day}: manifest missing or unreadable")
                    continue
                checked_days.append(day)
                file_problems.extend(verify_files(store, man, raw_dir=raw_override))
                inventory[day] = inventory_problems(raw_dir, day, man)
                coverage_problems.extend(inventory[day] + record_problems(day, man))
                if args.min_volume_ratio is not None:
                    coverage_problems.extend(
                        verify_volume(
                            manifest_dir,
                            day,
                            man,
                            min_ratio=args.min_volume_ratio,
                            baseline_days=args.baseline_days,
                            days=existing_days,
                            cache=volume_cache,
                            expected_low_days=expected_low,
                        )
                    )
        else:
            checked_days = existing_days
    if not args.chain_only and not args.day:
        if args.state_dir and not state_dir.is_dir():
            coverage_problems.append(f"state directory does not exist: {state_dir}")
        coverage_problems.extend(verify_state(raw_dir, state_dir))

    anchor_problems = compare_anchors(digests, anchors)
    anchored_through = max((day for day, _ in anchors), default=None)
    not_anchored: list[str] = []
    if chain_problems or anchor_problems:
        anchored_through = None
    if anchored_through is not None:
        not_anchored = [day for day in digests if day > anchored_through]
        if not args.chain_only:
            # A saved digest vouches for the files that its manifest lists. On the days it covers, any
            # other file could be served in their place, so it is an error here, not a gap.
            for day in sorted(digests):
                if day > anchored_through:
                    break
                if day not in inventory:
                    man = load_checked_manifest(manifest_dir, day, digests[day])
                    inventory[day] = (
                        [f"{day}: manifest missing or unreadable"]
                        if man is None
                        else inventory_problems(raw_dir, day, man)
                    )
                anchor_problems.extend(inventory[day])
            for day in days_without_manifest(raw_dir, digests):
                if min(digests) < day < anchored_through:
                    anchor_problems.append(f"{day}: archive files but no manifest")
                else:
                    not_anchored.append(day)
        not_anchored.sort()
        if anchor_problems:
            anchored_through, not_anchored = None, []
    all_problems = chain_problems + anchor_problems + file_problems
    checksums_ok = not all_problems
    complete = None if args.chain_only else bool(checked_days) and not coverage_problems
    result: dict[str, Any] = {
        "ok": checksums_ok and (not args.strict or complete is True),
        "checksums_ok": checksums_ok,
        "complete": complete,
        "coverage_problems": coverage_problems,
        "days_checked": checked_days,
        "chain_problems": chain_problems,
        "file_problems": file_problems,
    }
    if anchors:
        result["anchor_problems"] = anchor_problems
        result["anchored_through"] = anchored_through
        result["days_not_anchored"] = not_anchored
    if args.json:
        print(json.dumps(result, indent=2))
    else:
        print(
            f"checksums: {'ok' if checksums_ok else 'failed'} ({len(checked_days)} manifest day(s)); "
            f"completeness: {'not checked' if complete is None else 'complete' if complete else 'incomplete'}"
        )
        if anchored_through is not None:
            rest = f"; {len(not_anchored)} day(s) not covered" if not_anchored else ""
            print(f"saved digests: match from {min(digests)} through {anchored_through}{rest}")
        elif anchors:
            print("saved digests: failed" if anchor_problems else "saved digests: chain is broken")
        for prob in all_problems:
            print(f"error: {prob}", file=sys.stderr)
        for prob in coverage_problems:
            if prob not in anchor_problems:
                print(f"incomplete: {prob}", file=sys.stderr)
    return 0 if result["ok"] else 1


def _handle_broken_pipe() -> int:
    """Redirect stdout to os.devnull after BrokenPipeError so Python teardown stays silent."""
    try:
        devnull_fd = os.open(os.devnull, os.O_WRONLY)
        try:
            os.dup2(devnull_fd, sys.stdout.fileno())
        finally:
            os.close(devnull_fd)
    except (OSError, ValueError, AttributeError):
        pass
    return 0


def _write_stdout_bytes(data: bytes) -> bool:
    try:
        sys.stdout.buffer.write(data)
        return True
    except BrokenPipeError:
        return False


def _flush_stdout() -> bool:
    try:
        sys.stdout.buffer.flush()
        return True
    except BrokenPipeError:
        return False


def _cmd_cat(args: argparse.Namespace) -> int:
    _store, raw_dir, state_dir, _manifest_dir = _store_dirs(args)
    if args.day and (args.start is not None or args.end is not None):
        print("error: --day cannot be combined with --start or --end", file=sys.stderr)
        return 2
    try:
        _validate_streams_and_keys(streams=args.stream, keys=args.key)
        if args.day:
            start_ms = day_start_ms(args.day)
            end_ms: int | None = day_start_ms(next_day(args.day))
        else:
            start_ms = parse_time_ms(args.start) if args.start is not None else 0
            end_ms = parse_time_ms(args.end) if args.end is not None else None
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    if args.limit is not None and args.limit <= 0:
        return 0
    horizon_dir: Path | None = None
    if not args.include_unflushed:
        marker, problem = check_marker(state_dir / MARKER_NAME)
        if problem is None and marker:
            horizon_dir = state_dir
        elif raw_dir.is_dir() and list_files(raw_dir, states=(PART,)):
            print(
                f"warning: no usable flush marker in {state_dir} ({problem or 'missing'}); "
                "reading open .part files in full",
                file=sys.stderr,
            )
    for emitted, ev in enumerate(
        iter_events(
            raw_dir,
            start_ms=start_ms,
            end_ms=end_ms,
            streams=args.stream,
            keys=args.key,
            max_record_bytes=args.max_record_bytes,
            state_dir=horizon_dir,
        ),
        start=1,
    ):
        if not _write_stdout_bytes(encode(ev)):
            return _handle_broken_pipe()
        if args.limit is not None and emitted >= args.limit:
            break
    if not _flush_stdout():
        return _handle_broken_pipe()
    return 0


def _cmd_tail(args: argparse.Namespace) -> int:
    _store, raw_dir, state_dir, _manifest_dir = _store_dirs(args)
    if not math.isfinite(args.poll_interval) or args.poll_interval <= 0:
        print("error: --poll-interval must be positive", file=sys.stderr)
        return 2
    if args.max_events <= 0:
        print("error: --max-events must be positive", file=sys.stderr)
        return 2
    try:
        _validate_streams_and_keys(streams=args.stream, keys=args.key)
        start_ms = parse_time_ms(args.start) if args.start is not None else 0
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    emitted = 0
    with TailReader(
        raw_dir,
        state_dir,
        start_ms=start_ms,
        streams=args.stream,
        keys=args.key,
        max_record_bytes=args.max_record_bytes,
    ) as reader:
        try:
            while True:
                batch_limit = args.max_events
                if args.limit is not None:
                    remaining = args.limit - emitted
                    if remaining <= 0:
                        break
                    batch_limit = min(batch_limit, remaining)
                events = reader.poll(max_events=batch_limit)
                for ev in events:
                    if not _write_stdout_bytes(encode(ev)):
                        return _handle_broken_pipe()
                    emitted += 1
                if events and not _flush_stdout():
                    return _handle_broken_pipe()
                if args.limit is not None and emitted >= args.limit:
                    break
                if not args.follow:
                    if not events:
                        break
                    continue
                if not events:
                    time.sleep(args.poll_interval)
        except KeyboardInterrupt:
            return 0
    return 0


def _seconds_arg(text: str) -> int:
    """Parse seconds with optional decimals into whole nanoseconds."""
    try:
        value = Decimal(text) * NS_PER_UNIT["s"]
        if 0 <= value <= Decimal(10) ** 20:
            return int(value)
    except DecimalException:
        pass
    raise argparse.ArgumentTypeError("must be a number of seconds, 0 or more")


def _check_lines(report: FileReport) -> list[str]:
    """Describe one checked file: a line for each listed problem, or one line without problems."""
    out = []
    for problem in report.problems:
        where = "" if problem.line is None else f"line {problem.line:,}: "
        out.append(where + problem.message)
    listed = Counter(problem.kind for problem in report.problems)
    for kind, count in report.counts.items():
        if count > listed[kind]:
            out.append(f"{count - listed[kind]:,} more of the kind {kind}")
    if not out:
        span = ""
        if report.earliest_ns is not None and report.latest_ns is not None:
            first, last = iso_ns(report.earliest_ns), iso_ns(report.latest_ns)
            span = f", {first} to {last[11:] if last[:11] == first[:11] else last}"
        out.append(f"{report.lines:,} lines{span}, ok" if report.lines else "empty, nothing to check")
    path = str(report.path).encode("utf-8", "backslashreplace").decode("utf-8")
    return [f"{path}: {line}" for line in out]


def _count(number: int, what: str) -> str:
    return f"{number:,} {what}{'' if number == 1 else 's'}"


def _check_json(report: FileReport) -> dict[str, Any]:
    return {
        "path": str(report.path),
        "lines": report.lines,
        "earliest": None if report.earliest_ns is None else iso_ns(report.earliest_ns),
        "latest": None if report.latest_ns is None else iso_ns(report.latest_ns),
        "problem_counts": dict(report.counts),
        "problems": [
            {"kind": problem.kind, "line": problem.line, "message": problem.message}
            for problem in report.problems
        ],
    }


def _cmd_check(args: argparse.Namespace) -> int:
    if "" in (args.seq_field, args.time_field):
        print("error: --seq-field and --time-field must not be empty", file=sys.stderr)
        return 2
    if args.time_field is None and (args.time_unit is not None or args.max_back is not None):
        print("error: --time-unit and --max-back need --time-field", file=sys.stderr)
        return 2
    if args.baseline_files is not None and args.min_volume_ratio is None:
        print("error: --baseline-files needs --min-volume-ratio", file=sys.stderr)
        return 2
    if args.volume_by is not None and args.min_volume_ratio is None:
        print("error: --volume-by needs --min-volume-ratio", file=sys.stderr)
        return 2
    if args.volume_by_min_median is not None and args.volume_by is None:
        print("error: --volume-by-min-median needs --volume-by", file=sys.stderr)
        return 2
    reports = check_files(
        [Path(name) for name in args.files],
        seq_field=args.seq_field,
        time_field=args.time_field,
        time_unit=args.time_unit or "ms",
        max_back_ns=args.max_back or 0,
        min_volume_ratio=args.min_volume_ratio,
        baseline_files=7 if args.baseline_files is None else args.baseline_files,
        per_file=args.per_file,
        max_problems=args.max_problems,
        max_record_bytes=args.max_record_bytes,
        volume_by=args.volume_by,
        volume_min_median=10 if args.volume_by_min_median is None else args.volume_by_min_median,
    )
    try:
        return _print_check(reports, [f for f in (args.seq_field, args.time_field) if f], as_json=args.json)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except BrokenPipeError:
        _handle_broken_pipe()
        return 1  # nobody saw the whole result, so do not report success


def _print_check(reports: Iterable[FileReport], fields: list[str], *, as_json: bool) -> int:
    """Print each report when its file is done, then the totals, and return the exit code."""
    done: list[dict[str, Any]] = []
    totals: Counter[str] = Counter()
    found: set[str] = set()
    for report in reports:
        totals["files"] += 1
        totals["lines"] += report.lines
        totals["problems"] += report.problem_count
        totals["unreadable"] += report.counts["unreadable"]
        found |= report.fields_found
        if as_json:
            done.append(_check_json(report))
        else:
            print("\n".join(_check_lines(report)), flush=True)
    missing = [repr(name) for name in fields if name not in found]
    error = None
    if not totals["lines"] and totals["problems"] == totals["unreadable"]:
        error = "nothing was checked: no file could be read, or all are empty"
    elif totals["lines"] and missing:
        error = f"no line has the field {' or '.join(missing)}"
    if as_json:
        result = {"ok": not totals["problems"] and error is None, "error": error, "files": done}
        print(json.dumps(result, indent=2), flush=True)
    else:
        print(f"{_count(totals['problems'], 'problem')} in {_count(totals['files'], 'file')}", flush=True)
    if error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    return 1 if totals["problems"] else 0


def build_parser() -> argparse.ArgumentParser:
    """Build and return the top-level ``rawseal`` CLI argument parser."""
    parser = argparse.ArgumentParser(
        prog="rawseal",
        description="Crash-safe, append-only raw event archive with zstd sealing and manifests.",
    )
    parser.add_argument("--version", action="version", version=f"rawseal {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    # seal
    p_seal = sub.add_parser("seal", help="Compress and verify closed hourly files.")
    p_seal.add_argument("--store", default=".", help="Archive store root directory (default: .)")
    p_seal.add_argument("--raw-dir", help="Override raw directory (default: <store>/raw)")
    p_seal.add_argument(
        "--level",
        type=_level_arg,
        default=DEFAULT_LEVEL,
        help=f"zstd level from {MIN_LEVEL} to {MAX_LEVEL} (default: {DEFAULT_LEVEL})",
    )
    p_seal.add_argument(
        "--window-log",
        type=_window_log_arg,
        default=DEFAULT_WINDOW_LOG,
        help=f"zstd LDM window log, {MIN_WINDOW_LOG}-{MAX_WINDOW_LOG} (default: {DEFAULT_WINDOW_LOG})",
    )
    p_seal.add_argument("--stream", action="append", help="Restrict sealing to stream (repeatable)")
    p_seal.add_argument("--max-files", type=int, help="Maximum closed files to seal in one pass")
    p_seal.add_argument("--owner-user", help="POSIX user to hand sealed files over to")
    p_seal.add_argument(
        "--owner-group", help="POSIX group for ownership handoff (requires --owner-user)"
    )
    p_seal.add_argument(
        "--adopt-orphans",
        action="store_true",
        help="Rebuild seal.json for sealed files that lost it, and set aside seal.json of lost files",
    )
    p_seal.add_argument("--json", action="store_true", help="Output report as JSON")
    p_seal.set_defaults(func=_cmd_seal)

    # manifest
    p_man = sub.add_parser("manifest", help="Build or list daily hash-chained manifests.")
    p_man.add_argument("--store", default=".", help="Archive store root directory (default: .)")
    p_man.add_argument("--raw-dir", help="Override raw directory (default: <store>/raw)")
    p_man.add_argument(
        "--manifest-dir", help="Override manifest directory (default: <store>/manifests)"
    )
    p_man.add_argument("--day", help="UTC date YYYY-MM-DD to build a manifest for")
    p_man.add_argument("--list", action="store_true", help="List existing manifest dates")
    p_man.add_argument("--dry-run", action="store_true", help="Compute manifest without writing")
    p_man.add_argument("--strict", action="store_true", help="Refuse to publish an incomplete manifest")
    p_man.add_argument(
        "--provisional", action="store_true", help="Build a separate day snapshot outside the final chain",
    )
    p_man.add_argument(
        "--stream",
        action="append",
        help="Restrict dry-run manifest inspection to stream (repeatable; requires --dry-run)",
    )
    p_man.add_argument(
        "--required-stream",
        action="append",
        help="Require at least one file per active hour for stream (repeatable)",
    )
    p_man.add_argument("--restart-stream", help="Only match restart events in this stream")
    p_man.add_argument(
        "--restart-event",
        default=DEFAULT_RESTART_EVENT,
        help=f"Control event name marking restarts (default: {DEFAULT_RESTART_EVENT}; '' disables)",
    )
    p_man.add_argument("--json", action="store_true", help="Output manifest as JSON")
    p_man.set_defaults(func=_cmd_manifest)

    # verify
    p_ver = sub.add_parser("verify", help="Verify manifest hash chain and sealed file digests.")
    p_ver.add_argument("--store", default=".", help="Archive store root directory (default: .)")
    p_ver.add_argument("--raw-dir", help="Override raw directory (default: <store>/raw)")
    p_ver.add_argument(
        "--manifest-dir", help="Override manifest directory (default: <store>/manifests)"
    )
    p_ver.add_argument("--state-dir", help="Override state directory (default: <store>/state)")
    p_ver.add_argument(
        "--day", action="append",
        help="Specific UTC day to verify (repeatable); leaves out the state directory",
    )
    p_ver.add_argument(
        "--chain-only",
        action="store_true",
        help="Verify manifest hash chain and sidecars without re-hashing sealed files",
    )
    p_ver.add_argument(
        "--allow-empty",
        action="store_true",
        help="Treat an existing manifest directory with 0 manifests as OK",
    )
    p_ver.add_argument(
        "--anchors",
        metavar="FILE",
        help=(
            "Also compare the manifests with digests saved outside the store: copies of the lines in "
            "<manifest-dir>/YYYY-MM-DD.json.sha256 ('-' reads standard input). Without it, a store "
            "that was rebuilt as a whole is not noticed"
        ),
    )
    p_ver.add_argument("--strict", action="store_true", help="Require checksum integrity and completeness")
    p_ver.add_argument(
        "--min-volume-ratio",
        type=float,
        default=None,
        metavar="R",
        help=(
            "Also report a day as incomplete when a stream has fewer than R x the median lines "
            "of the earlier days (for example 0.5); off by default"
        ),
    )
    p_ver.add_argument(
        "--baseline-days",
        type=int,
        default=7,
        metavar="N",
        help="Number of earlier manifest days used as the baseline for --min-volume-ratio (default: 7)",
    )
    p_ver.add_argument(
        "--expect-low-volume",
        action="append",
        default=None,
        metavar="YYYY-MM-DD",
        help=(
            "A day known to be quiet (holiday, short trading session): --min-volume-ratio does not "
            "compare it and leaves it out of other days' baselines; repeat for more days"
        ),
    )
    p_ver.add_argument("--json", action="store_true", help="Output verification result as JSON")
    p_ver.set_defaults(func=_cmd_verify)

    # cat
    p_cat = sub.add_parser("cat", help="Emit events in exact global seq order as JSONL.")
    p_cat.add_argument("--store", default=".", help="Archive store root directory (default: .)")
    p_cat.add_argument("--raw-dir", help="Override raw directory (default: <store>/raw)")
    p_cat.add_argument(
        "--day",
        help="UTC date YYYY-MM-DD (shorthand for [day, next_day); cannot combine with --start/--end)",
    )
    p_cat.add_argument("--start", help="Inclusive start time (epoch ms or ISO-8601 UTC)")
    p_cat.add_argument("--end", help="Exclusive end time (epoch ms or ISO-8601 UTC)")
    p_cat.add_argument("--stream", action="append", help="Filter to stream (repeatable)")
    p_cat.add_argument("--key", action="append", help="Filter to partition key (repeatable)")
    p_cat.add_argument("--limit", type=int, help="Stop after emitting N events")
    p_cat.add_argument("--state-dir", help="Override state directory (default: <store>/state)")
    p_cat.add_argument(
        "--include-unflushed",
        action="store_true",
        help="Also read lines in open .part files past the flush marker (a stopped archive only)",
    )
    p_cat.set_defaults(func=_cmd_cat)

    # tail
    p_tail = sub.add_parser("tail", help="Tail durable events up to state/flushed.json as JSONL.")
    p_tail.add_argument("--store", default=".", help="Archive store root directory (default: .)")
    p_tail.add_argument("--raw-dir", help="Override raw directory (default: <store>/raw)")
    p_tail.add_argument("--state-dir", help="Override state directory (default: <store>/state)")
    p_tail.add_argument("--start", help="Inclusive start time (epoch ms or ISO-8601 UTC)")
    p_tail.add_argument("--stream", action="append", help="Filter to stream (repeatable)")
    p_tail.add_argument("--key", action="append", help="Filter to partition key (repeatable)")
    p_tail.add_argument(
        "--max-events", type=int, default=100_000, help="Max events per poll (default: 100000)"
    )
    p_tail.add_argument("--follow", action="store_true", help="Keep polling for new events")
    p_tail.add_argument(
        "--poll-interval",
        type=float,
        default=0.5,
        help="Positive seconds to sleep between idle polls when --follow is set (default: 0.5)",
    )
    p_tail.add_argument(
        "--limit",
        type=int,
        help="Emit the first N matching events from --start (the beginning by default), not the last N",
    )
    p_tail.set_defaults(func=_cmd_tail)

    # check
    p_check = sub.add_parser(
        "check", help="Check JSON Lines files of any recorder for gaps, damage and thin files.",
        description=(
            "Read JSON Lines files that any program wrote (plain, gzip or Zstandard) and report lines that "
            "are not JSON, a cut-off end, and the checks chosen below. Writes nothing. Exit code 0: no "
            "problems, 1: problems, 2: nothing could be checked."
        ),
    )
    p_check.add_argument("files", nargs="+", metavar="FILE", help="Files in time order, such as one per day")
    p_check.add_argument(
        "--seq-field", metavar="NAME",
        help="Whole number that grows by one per line: report missing, repeated and decreasing numbers "
        "(use dots for nested fields: data.u)",
    )
    p_check.add_argument("--time-field", metavar="NAME", help="Time of a line: report time that goes back")
    p_check.add_argument(
        "--time-unit", choices=TIME_UNITS, help="Unit of --time-field since 1970, or iso (default: ms)"
    )
    p_check.add_argument(
        "--max-back", type=_seconds_arg, metavar="SECONDS",
        help="Accept time that goes back by at most this much (default: 0)",
    )
    p_check.add_argument(
        "--min-volume-ratio", type=float, metavar="R",
        help="Report a file with fewer than R x the median lines of the files before it (for example 0.5)",
    )
    p_check.add_argument(
        "--baseline-files", type=int, metavar="N",
        help="Number of earlier files used as the baseline for --min-volume-ratio (default: 7)",
    )
    p_check.add_argument(
        "--volume-by", metavar="NAME",
        help="Field whose values are counted per line: report a value with fewer than "
        "--min-volume-ratio x its own median in the files before it (use dots for nested fields)",
    )
    p_check.add_argument(
        "--volume-by-min-median", type=int, metavar="N",
        help="Leave values out of --volume-by whose median in the earlier files is below N lines "
        "(default: 10)",
    )
    p_check.add_argument(
        "--per-file", action="store_true",
        help="Start numbers and times again in each file, for files that do not continue each other",
    )
    p_check.add_argument(
        "--max-problems", type=int, default=10, metavar="N",
        help="List at most N problems of each kind per file; all are counted (default: 10)",
    )
    p_check.add_argument("--json", action="store_true", help="Output the result as JSON")
    p_check.set_defaults(func=_cmd_check)

    for command in (p_seal, p_man, p_cat, p_tail, p_check):
        command.add_argument(
            "--max-record-bytes", type=int, default=DEFAULT_MAX_RECORD_BYTES,
            help=f"Maximum JSON record bytes excluding newline (default: {DEFAULT_MAX_RECORD_BYTES})",
        )

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Entry point for the ``rawseal`` CLI."""
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    if getattr(args, "max_record_bytes", DEFAULT_MAX_RECORD_BYTES) <= 0:
        print("error: --max-record-bytes must be positive", file=sys.stderr)
        return 2
    try:
        return int(args.func(args))
    except (DamagedFile, DamagedRecord, RecordTooLong, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
