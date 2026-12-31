# rawseal

[![PyPI](https://img.shields.io/pypi/v/rawseal)](https://pypi.org/project/rawseal/)
[![Python](https://img.shields.io/pypi/pyversions/rawseal)](https://pypi.org/project/rawseal/)
[![CI](https://github.com/javadzareei/rawseal/actions/workflows/ci.yml/badge.svg)](https://github.com/javadzareei/rawseal/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/javadzareei/rawseal/blob/main/LICENSE)

**Record raw event streams on one machine. If the process or the power dies, you lose nothing that was flushed, and you can prove the archive is intact.**

![Terminal recording: rawseal records, seals and verifies a store, then names the one file whose byte was changed and exits 1](https://raw.githubusercontent.com/javadzareei/rawseal/main/docs/demo/quickstart.gif)

<sub>A real run of the offline quick start on the repository's synthetic example data. To redraw it after a change, run `vhs docs/demo/quickstart.tape` from the repository root ([VHS](https://github.com/charmbracelet/vhs)).</sub>

Market data, telemetry and sensor feeds are only worth keeping if every line is there and unchanged. `rawseal` appends JSON lines with strictly increasing sequence numbers, cuts off a half-written line after a crash, seals finished hours into Zstandard files that are checked by decompressing them, and links each day's manifest to the one before it by hash. One command tells you whether anything is missing or was changed. Here it is after one bit was flipped in one sealed file:

```console
$ rawseal verify --store "$DEMO_DIR" --strict
checksums: failed (1 manifest day(s)); completeness: complete
error: hash mismatch raw/telemetry/sensor-a/2026-01-15/01.jsonl.zst
```

It exits with status 1. On an intact store it prints `checksums: ok` and exits 0.

Linux and macOS, Python 3.11+, one dependency (`zstandard`): `pip install rawseal`.

You already record with something else? [`rawseal check`](https://github.com/javadzareei/rawseal#check-files-from-another-recorder) finds gaps, damage and thin days in JSON Lines files of any recorder.

A longer description: writers append compact JSON Lines to hourly files per `(stream, key)` with block-allocated monotonic sequence numbers (`seq`) and non-decreasing UTC receive times (`t`). A durable flush horizon (`state/flushed.json`) lets live consumers tail committed events safely. Completed hours are sealed once into Zstandard (`.jsonl.zst`) archives with verify-by-decompression integrity checks, optional POSIX ownership handoff, and hash-chained daily manifests.

> **Platform requirement:** `rawseal` relies on POSIX file semantics (`fcntl.flock`, `os.fsync` on directories, atomic `os.replace`/`os.link`, `os.pread`, `O_NOFOLLOW`, and POSIX permissions/ownership) and targets **Linux and macOS**. Windows and other non-POSIX platforms are not supported: `fcntl` is unavailable there, so importing `rawseal` fails immediately (`ModuleNotFoundError`) rather than running without store locks.

## Start here: first contributions

- **Python + one test:** pick one of the [good first issues nobody has opened a pull request for yet](https://github.com/javadzareei/rawseal/issues?q=is%3Aissue%20is%3Aopen%20label%3A%22good%20first%20issue%22%20-linked%3Apr). Each one names the code to change and how to check the result.
- **No setup:** [try the low-volume demo](https://github.com/javadzareei/rawseal/blob/main/docs/low-volume-demo.md) and [open an issue](https://github.com/javadzareei/rawseal/issues/new/choose) about anything that was unclear.

Leave a comment on the issue before starting so two people don't work on the same change. See [CONTRIBUTING.md](https://github.com/javadzareei/rawseal/blob/main/CONTRIBUTING.md) for setup.

## Features

- **Crash-safe append-only writer (`RawWriter`)**: single-instance `fcntl.flock` (`state/writer.lock` and `raw/.writer.lock`), closed-writer guards, serialized `flush()`/`flush_async()`, buffered `O_APPEND` writes with `fsync`, automatic partial-line truncation on restart, and strict non-decreasing receive timestamps.
- **Block-allocated global sequence (`SeqAllocator`)**: strictly increasing `seq` across crashes and restarts; unused numbers from a previous block are skipped on restart and reported as `restart_skips` in daily manifests, with or without a restart event.
- **Durable flush horizon (`TailReader`)**: live consumers merge streams in exact global `seq` order up to `state/flushed.json` and stream sealed `.jsonl.zst` files incrementally in bounded memory without scanning empty calendar ranges.
- **Verify-by-decompression sealer (`seal_pending`)**: single-instance `fcntl.flock` (`raw/.sealer.lock`), full JSON-object validation per line before sealing, Zstandard LDM (`zstd -19 --long=27` by default), verify-by-decompression SHA-256 and byte-length checks, symlink-safe locking, per-hour `.seal.json` sidecars, and crash repair.
- **Hash-chained daily manifests (`build_manifest`, `verify_chain`, `verify_files`)**: verifies every sealed file's content and compressed SHA-256 against decompressed bytes, checks sequence continuity and timestamp monotonicity, rejects backfilling older days or prefix truncation by default, and chains each day to the previous manifest's SHA-256.
- **Data-driven streams**: stream names are discovered from disk (any `[a-z0-9_-]{1,64}`) or optionally constrained by a caller-supplied allowlist.
- **Minimal dependencies**: Python 3.11+ standard library plus `zstandard`.

## Quickstart

`python -m pip install -e .` requires network access once to install `zstandard` (and the build backend `setuptools>=77`) unless those wheels are already cached locally. Every demo and CLI command after installation runs completely offline on a fresh clone.

Run the following from the checkout in Bash. The demo uses an empty temporary directory.

```bash
python -m pip install -e .
DEMO_DIR="$(mktemp -d)"
python examples/record_feed.py --store "$DEMO_DIR"
rawseal seal --store "$DEMO_DIR" --level 3 --window-log 20
rawseal manifest --store "$DEMO_DIR" --day 2026-01-15 --required-stream control --strict
rawseal verify --store "$DEMO_DIR" --strict
rawseal cat --store "$DEMO_DIR" --day 2026-01-15 --stream telemetry --limit 5
rawseal tail --store "$DEMO_DIR" --limit 5
python examples/replay_feed.py --store "$DEMO_DIR"
```

Clean up the temporary demo store when finished:

```bash
rm -rf "$DEMO_DIR"
```

## Check files from another recorder

`rawseal check` looks for missing data in JSON Lines files that any program wrote, plain or compressed with gzip or Zstandard. It needs no rawseal store and writes nothing. It is new in 0.5.0; if `rawseal` does not know the command, run `pip install --upgrade rawseal`.

Here every line of a recording has a number `u` that grows by one and a time `E` in milliseconds:

```console
$ rawseal check data/*.jsonl.gz --seq-field u --time-field E --min-volume-ratio 0.5
data/2026-01-18.jsonl.gz: 1,440 lines, 2026-01-18T00:00:00Z to 23:59:00Z, ok
data/2026-01-19.jsonl.gz: line 701: 3 numbers missing (2141 to 2143)
data/2026-01-20.jsonl.gz: 120 lines, below 0.5 x the median 1,440 of the 2 earlier files
2 problems in 3 files
```

Without options it reports lines that are not JSON, a last line without a newline, and compressed files that are cut off or damaged. The options add checks:

- `--seq-field NAME`: missing, repeated and decreasing numbers. Each number is compared with the one in the line before, so a line that arrived late shows up as a gap, a step back and a second gap.
- `--time-field NAME`: time that goes back, by more than `--max-back SECONDS` (default 0) from the latest time so far. `--time-unit` is `ms` (default), `s`, `us`, `ns` or `iso`.
- `--min-volume-ratio R`: a file with fewer than `R` times the median line count of up to `--baseline-files` files before it (default 7). It finds a day that has no gap but is much thinner than usual. Empty files and files that could not be read to the end are left out of the median.
- `--volume-by NAME` (needs `--min-volume-ratio`): counts the lines per value of a field, so that one instrument in a file of many is found when it goes quiet. Each value is compared with its own median in the files before it: `contract C17 has 5 lines, below 0.5 x the median 375 of the 7 earlier files`. A value is compared once it appears in at least half of the baseline files, and values whose median is below `--volume-by-min-median` lines (default 10) are left out, so a contract with 3 lines a day does not trip the check by chance. A value that was in the previous file but is missing now is reported once as not seen today, in its own kind (`volume-gone`), because an expired contract and a lost one look the same in the files. A field whose value differs on more than 100,000 lines of one file stops the per-value count for that file with a clear message instead of filling the memory.

Name the files in time order: numbers and times go on from one file to the next. Use `--per-file` if they start again in each file or if the files hold different feeds. Write nested fields with dots (`data.u`). A file in which several feeds with their own numbers are mixed has to be split first.

Exit codes: `0` no problems, `1` problems, `2` nothing could be checked (no readable line, or no line has the field) or a wrong option. `--json` prints the result for scripts, and `--max-problems N` lists more than 10 problems of each kind per file.

## Python API overview

```python
from pathlib import Path
from rawseal import (
    ALL,
    DAY_MS,
    FakeClock,
    RawWriter,
    TailReader,
    build_manifest,
    control_payload,
    iter_events,
    seal_pending,
    verify_chain,
    verify_coverage,
    verify_files,
)
from rawseal.timeutil import day_start_ms

store = Path("./my-archive")
raw_dir, state_dir, manifest_dir = store / "raw", store / "state", store / "manifests"
clock = FakeClock(day_start_ms("2026-01-15"))

with RawWriter(raw_dir, state_dir, clock=clock, streams=["control", "telemetry"]) as writer:
    writer.append("control", ALL, control_payload("writer_start"))
    writer.append("telemetry", "sensor-01", {"temp_c": 21.4}, meta={"unit": "C"})
    writer.close_all()  # close current hour files so seal_pending() can seal them

# Seal closed hours, then finalize the complete UTC day and verify it:
report = seal_pending(raw_dir, level=3, window_log=20, clock=clock)
assert not report.errors
clock.advance(DAY_MS)  # The fixture day must end before finalization.
manifest = build_manifest(raw_dir, manifest_dir, "2026-01-15", clock=clock)
assert manifest["completeness"]["complete"]
assert verify_chain(manifest_dir) == []
assert verify_files(store, manifest) == []
assert verify_coverage(raw_dir, "2026-01-15", manifest) == []

# Live incremental reading up to state/flushed.json:
with TailReader(raw_dir, state_dir, start_ms=0) as tail:
    events = tail.poll(max_events=1_000)

# Batch reading across open, closed, and sealed files in exact seq order:
all_events = list(iter_events(raw_dir, start_ms=0))
assert [e.seq for e in events] == [e.seq for e in all_events]
```

`count_lines_bytes()` includes complete blank lines in open part files, but not an
unterminated tail. Event readers still skip blank lines.

## Storage layout and lifecycle

```text
<store>/
  state/
    writer.lock          # exclusive flock held by the single active RawWriter
    seq_hwm              # durably persisted upper bound of the reserved seq block
    flushed.json         # {"seq": ..., "t": ...} durable flush horizon for TailReader
  raw/
    .sealer.lock         # exclusive flock held by the single active seal_pending() pass
    .crash_gaps.json     # seq ranges kept past a crashed flush (RawWriter(unflushed="keep") only)
    .restart_skips.json  # seq ranges that earlier writers reserved and never confirmed
    .YYYY-MM-DD.publication.lock  # serializes final publication with the creation of hour files
    .YYYY-MM-DD.finalized # durable fence against creating new files for that day
    {stream}/{key}/{YYYY-MM-DD}/
      {HH}.jsonl.part    # open UTC hour: uncompressed, append-only
      {HH}.jsonl         # closed UTC hour: read-only (0444), ready to seal
      {HH}.jsonl.zst     # sealed UTC hour: single-frame zstd with checksum (0444)
      {HH}.seal.json     # per-hour metadata and SHA-256 digests (0444)
  manifests/
    {YYYY-MM-DD}.json        # immutable daily manifest chained to previous day
    {YYYY-MM-DD}.json.sha256 # SHA-256 digest of the manifest file
    {YYYY-MM-DD}.provisional.json # optional snapshot outside the finalized chain
```

Every file the writer and sealer leave behind — state files, locks, hour files and their
endings, the daily manifests — is listed and described in
[Store format](https://github.com/javadzareei/rawseal/blob/main/docs/FORMAT.md), together
with every field of every file and a step-by-step day check with standard tools. Lifecycle:
an hour moves `.part` (open, append-only) → `.jsonl` (closed, read-only) → `.jsonl.zst`
with its `.seal.json` (sealed, read-only); manifests are published once a UTC day has
ended and never change afterwards.

Record envelope and every file's fields are specified in the format page —
everything a program needs to read and check a store without rawseal's code.

## CLI reference

Run `rawseal --help` or `rawseal <command> --help` for full flag details.

| Command | Purpose | Key flags |
|---|---|---|
| `rawseal seal` | Compress and verify closed `.jsonl` hour files | `--store`, `--raw-dir`, `--level` (default `19`), `--window-log` (default `27`), `--stream`, `--max-files`, `--owner-user`, `--owner-group`, `--max-record-bytes`, `--adopt-orphans`, `--json` |
| `rawseal manifest` | Build or list hash-chained daily manifests | `--store`, `--raw-dir`, `--manifest-dir`, `--day YYYY-MM-DD`, `--list`, `--dry-run`, `--provisional`, `--strict`, `--max-record-bytes`, `--stream`, `--required-stream`, `--restart-stream`, `--restart-event`, `--json` |
| `rawseal verify` | Verify manifest hash chain, re-hash sealed files and compare the state files with the archive | `--store`, `--raw-dir`, `--manifest-dir`, `--state-dir`, `--day`, `--chain-only`, `--anchors`, `--strict`, `--allow-empty`, `--min-volume-ratio`, `--baseline-days`, `--expect-low-volume`, `--json` |
| `rawseal cat` | Stream events in exact global `seq` order as JSONL | `--store`, `--raw-dir`, `--state-dir`, `--day`, `--start`, `--end`, `--stream`, `--key`, `--limit`, `--include-unflushed`, `--max-record-bytes` |
| `rawseal tail` | Tail durable events up to `state/flushed.json` as JSONL; `--limit N` emits the first N matching events from `--start` (the beginning by default), not the last N | `--store`, `--raw-dir`, `--state-dir`, `--start`, `--stream`, `--key`, `--max-events`, `--follow`, `--poll-interval`, `--limit`, `--max-record-bytes` |
| `rawseal check` | [Check JSON Lines files of another recorder](https://github.com/javadzareei/rawseal#check-files-from-another-recorder) for gaps, damage and thin files | `--seq-field`, `--time-field`, `--time-unit`, `--max-back`, `--min-volume-ratio`, `--baseline-files`, `--volume-by`, `--volume-by-min-median`, `--per-file`, `--max-problems`, `--max-record-bytes`, `--json` |

`--start` and `--end` accept integer UTC epoch milliseconds, `YYYY-MM-DD`, or ISO-8601 UTC strings (for example `2026-01-15T01:00:00Z`).

### CLI exit codes and flag rules

- **Exit codes**:
  - `0`: success (also returned cleanly by `cat` and `tail` when downstream closes stdout with a broken pipe, such as `| head -n 1`).
  - `1`: runtime, lock, sealing, verification, or strict completeness failure (`InstanceLocked`, `NotReady`, `FileExistsError`, hash/chain mismatch, missing manifest directory, or `--strict` incomplete day).
  - `2`: invalid arguments or flag combinations (malformed `--day`, `--stream`, `--key`, unknown `--owner-user`, negative `--max-files`, non-positive `--poll-interval`, conflicting flags), or a `check` that found nothing to check.
- **Flag interactions**:
  - `rawseal cat`: `--day` is a shorthand for `[day, next_day)` and cannot be combined with `--start` or `--end`. Open `.jsonl.part` files are read only up to the flush marker in `--state-dir` (default `<store>/state`), so lines a running writer has not confirmed are left out. `--include-unflushed` reads them too, which suits an archive no writer is using. With no usable marker, `cat` warns and reads open files in full.
  - `rawseal tail`: `--max-events` caps events returned per `poll()` call; `--limit` caps total emitted events across polls; `--poll-interval` must be finite and `> 0`.
  - `rawseal seal`: `--owner-group` requires `--owner-user`; `--max-files` must be `>= 0`; `--window-log` must be from 10 to 27.
    `--level` accepts -131072 through 22, including negative fast levels and 0 for the
    zstd default. Out-of-range values are rejected before compression so the archive
    metadata cannot record a level that zstd silently clamped.
  - `rawseal manifest`: `--stream` is only allowed with `--dry-run` (persistent daily manifests must cover all streams in the store).
  - `rawseal verify`: use `--raw-dir` for a custom raw directory. The JSON result separates
    `checksums_ok` from `complete` and lists uncovered paths in `coverage_problems`. Use
    `--strict` to require both checks. `--chain-only` checks only the chain and cannot be
    combined with `--strict`. `--allow-empty` permits checksum verification of an empty manifest directory.
    Without `--day` and `--chain-only` it also compares the files in `--state-dir` (default
    `<store>/state`) with the archive and lists in `coverage_problems` a file that cannot be read,
    records that `flushed.json` confirms and the archive does not hold, and files that are older
    than the archive, for example after a restored backup. A `flushed.json` from earlier in the hour
    that is still open looks like a crash and is not reported: after restoring `state/` alone, move
    `flushed.json` away before you start a writer. The check changes nothing and can run next to a
    writer. An archive without a state directory passes. To verify a copy with `--raw-dir`, name its
    state directory too.
    `--min-volume-ratio R` (off by default) also reports a day as incomplete when a stream has
    fewer than `R` times the median line count of the previous `--baseline-days` manifest days
    (default 7). A stream missing that day counts as 0 lines. Earlier days on which a stream had
    0 lines are left out of its median, a stream with no earlier lines is not compared, and an
    unreadable baseline manifest is reported. Use it for a day that has no sequence
    gaps but is much thinner than usual, for example when an upstream source silently served less
    data. Days that are always quiet, such as weekends for market data, are better verified without it.
    For a day known in advance to be quiet, such as a holiday or a short trading session, pass
    `--expect-low-volume YYYY-MM-DD` (repeatable): that day is not compared, and it is left out of
    other days' baselines, which reach further back to find ordinary days instead.

## Limits and design boundaries

- **Single machine, per-store locking**:
  - **Writer**: one active `RawWriter` per raw directory and per state directory at a time, enforced by exclusive non-blocking `fcntl.flock` on `raw/.writer.lock` and `state/writer.lock`. Calling `append()`, `flush()`, `flush_async()`, or `close_all()` after `close()` raises `ValueError("writer is closed")`; concurrent `flush()`/`flush_async()` calls are serialized internally.
  - **Sealer**: one active `seal_pending()` / `rawseal seal` pass per `raw_dir` at a time, enforced by exclusive non-blocking `fcntl.flock` on `raw/.sealer.lock` (concurrent runs fail fast with `InstanceLocked`). Running `seal_pending()` alongside a live `RawWriter` is safe because the writer only appends to `.jsonl.part` files while the sealer only seals closed `.jsonl` hours.
  - **Closed hours are immutable**: once an hour file is closed (via hour rollover or `RawWriter.close_all()`) or sealed, `RawWriter` refuses to reopen or overwrite that `(stream, key, day, hour)` (`FileExistsError`). Call `close_all()` only at the end of a batch job or before advancing into a new UTC hour.
- **POSIX only**: Linux and macOS; `fcntl.flock`, `pread`, directory `fsync`, `O_NOFOLLOW`, and sticky-bit ownership semantics are not portable to Windows, where importing `rawseal` fails immediately (`ModuleNotFoundError: No module named 'fcntl'`).
- **UTC millisecond timestamps**: `t` is integer UTC milliseconds. Sub-millisecond ordering still relies on `seq`, which is strictly monotonic.
- **Durability and shutdown**: `append()` accepts an event into memory. A successful flush
  establishes the durable boundary. A write or sync failure makes that writer instance unusable,
  and `close()` then raises `ValueError` after releasing its locks, because the events buffered
  since the last good flush were lost. On macOS, syncs use `F_FULLFSYNC`.
- **After a crash**: a writer killed in the middle of a flush can leave some lines on disk that
  no flush confirmed, for example a later line of one key without an earlier line of another
  key. By default the next `RawWriter` cuts every such line, so the archive holds exactly what
  `state/flushed.json` confirmed and daily manifests stay gap-free. Pass `unflushed="keep"` to
  keep them instead: the writer records the range in `raw/.crash_gaps.json`, and manifests list
  holes inside it as `crash_skips` rather than `missing_seq`, so the day still counts as
  complete. Nothing is cut or recorded when `flushed.json` is missing or unusable.
- **Restarts**: a new `RawWriter` records the numbers that the previous one reserved and never
  confirmed in `raw/.restart_skips.json`, so manifests list that jump as `restart_skips` and the
  day stays complete. Still append a restart event first, as in the example above
  (`control_payload("writer_start")`): only that event tells a manifest when the writer started
  again, for `restarts` and `downtime`. When `flushed.json` is missing or unusable, nothing is
  recorded, and without a restart event the jump is reported as `missing_seq`.
- **Damaged bytes after a power cut**: if a line after the last confirmed flush cannot be read, the
  next `RawWriter` cuts the file before that line, logs a warning with the file name and reports
  `damaged_bytes` in `RawWriter.recovery.files`. Damage to a confirmed line is never cut away:
  opening the writer raises `DamagedRecord`, which names the file and the line.
- **Explicit timestamps**: `append(..., t=...)` refuses a `t` more than one hour ahead of the
  clock, because receive time never goes back and one bad timestamp would hold every later event
  at it. Pass `max_future_ms=` to `RawWriter` to change the limit, or `None` to turn it off.
  Close it and open a new writer to recover the on-disk state. `close()` and `close_all()` refuse
  new appends during their final flush. After a successful `close_all()`, later hour files can open.
- **Record size**: The default maximum JSONL record length is 16 MiB, excluding the newline.
  Configure it consistently for writers, readers, sealers, and manifest scans through
  `max_record_bytes` or the corresponding CLI flag. A writer opened with a smaller limit than
  before keeps the longer records that a flush confirmed and applies the limit to new ones;
  readers, sealers and manifests still need the larger limit for them. A longer record past the
  last confirmed flush is cut like a damaged one, with every line after it. That is also so with
  `unflushed="keep"`: to keep such records after a crash, start once with the old limit first.
- **Finalized days**: A final manifest requires an elapsed UTC day and a fully sealed inventory.
  It creates a durable fence against new hour files for that day. Use `manifest --provisional`
  to inspect a day that is still active. The provisional snapshot has its own filename, is
  outside the final chain, and is replaced by each new provisional build. `manifest --strict` refuses incomplete data before publication.
  Manifests and sidecars are created exclusively. If a final manifest is missing its digest,
  rerun the build with the original settings to reverify the snapshot before restoring the digest.
- **Out of scope for 0.1.x**: off-host replication, SSH transfer gates, disk-pressure pruning, retention policies, and downstream rebuild/feature pipelines (see [ROADMAP.md](https://github.com/javadzareei/rawseal/blob/main/ROADMAP.md)).

## Troubleshooting

- **`InstanceLocked: another process holds .../writer.lock` or `.../.sealer.lock`**: another `RawWriter` or `seal_pending` process is running against the same store directory. Wait for it to exit or inspect the PID written inside the lock file. After an unclean kill (`SIGKILL`), the OS releases the `flock` automatically and the next `RawWriter` / `seal_pending` repairs any leftover `.part` or `.tmp` files.
- **`NotReady: N unsealed file(s) for YYYY-MM-DD`**: `build_manifest` requires every hour file of the day to be sealed. Wait for the UTC day to end and seal closed hours before building its final manifest.
- **`FileExistsError: manifest for YYYY-MM-DD already exists`**: manifests are write-once. Use `--dry-run` to inspect completeness without writing.
- **`FileExistsError: hour already closed or sealed`**: a writer attempted to append to a `(stream, key, day, hour)` that already has a closed `.jsonl` or sealed `.jsonl.zst` file (for example after `close_all()` within the same UTC hour). Advance to a new hour or write to a fresh store.
- **`sealed file has no seal.json` or `seal.json present but the sealed file and its closed copy are gone`**: an hour lost one of its files, for example after a manual cleanup or a restore. Restore the missing file from a backup if you have one. Otherwise `rawseal seal --adopt-orphans` writes a new `seal.json` from the sealed file (marked `"adopted": true`), or keeps the orphaned `seal.json` as `HH.seal.json.lost` so the day can be published.
- **`earlier manifest is damaged and its last sequence number is unknown`**: the days in between had no events, so this manifest is the one that the new day has to be compared with. Restore `manifests/{DAY}.json` from a backup before you build the new day: `--dry-run` shows the problem without writing, and a manifest that is already written never changes.
- **`earlier day ... has archive files but no manifest`**: build the manifests in day order. A final manifest is refused while an earlier day after the previous manifest still has data without one.
- **`the compressed file is cut off`**: a sealed `.jsonl.zst` ends too early, for example because a copy broke off or the disk was full. `rawseal cat` prints the records before the cut and then this error. Restore the file from a backup; `--adopt-orphans` refuses it.
- **`manifest differs from the saved digest` in `rawseal verify --anchors`**: the manifest of that day is not the one whose digest you saved, although the store may be consistent in itself. That day changed, or a day before it: look between it and the last day whose saved digest still matches, and compare with a backup.
- **Hash mismatch in `rawseal verify`**: a sealed `.jsonl.zst` or `.seal.json` file was modified or corrupted after manifest creation, or a manifest in the chain was edited or truncated. Inspect the reported path and restore from backup.
- **`refusing to follow a symlink`**: the file that the error names is a symlink. `rawseal verify` and `rawseal manifest` accept a sealed file and its `seal.json` only as regular files, and a final `rawseal manifest` also the newest earlier manifest (`--dry-run` and `--provisional` still follow that link). If you made the link yourself, put a copy in its place, for example with `cp -pL FILE NEW && mv -f NEW FILE`, where `NEW` is an unused name in the same folder. Then run the command again. Otherwise find out first who made it.
- **`rawseal verify` reports `state/flushed.json` or `state/seq_hwm`**: the state directory and the archive do not belong to the same moment, for example after a backup of only one of them was restored. Do not start a writer before you know which one is right: a writer that starts with a `flushed.json` older than the archive cuts every later record from the open files. Without `flushed.json` no whole record is cut, so moving the old file away is the safe choice when the archive is right.
- **Sealer reported `sealed content differs from closed file; both kept`**: a crash or external edit left mismatched `.jsonl` and `.jsonl.zst` files for the same hour. Both files are preserved untouched for manual inspection. When only the `.jsonl.zst` is damaged and the closed `.jsonl` still matches `seal.json`, the sealer redoes the sealed copy itself and reports `damaged sealed copy redone from the closed file`.

## Security notes

- Stream names, partition keys, UTC dates (`YYYY-MM-DD`), and `RawFileId` components are validated against strict allowlists before path construction, rejecting `/`, `\`, `.`, `..`, and impossible calendar dates.
- `verify_entries()` / `verify_files()` confine every manifest `path` and `seal_meta` entry inside the store root (or `--raw-dir`), rejecting absolute paths, `..` traversal, and symlinks pointing outside the store. A listed file that is itself a symlink is refused wherever it points.
- The entire store tree must be trusted, including the raw and state roots, manifests, parents,
  and mounted paths. Keep archive roots under an administrator or archive account. Allow only
  trusted processes and accounts to change them.
- Sealed files and manifests are read-only for ordinary writes. For an ownership handoff, give
  the dedicated archive account control of the raw root and its parents so the writer cannot
  rename or replace stream directories. Give the writer only the directory access it needs.
  The sealer sets sticky permissions on stream, key, and day directories and checks the
  requested UID and GID. Verify permissions with the actual service accounts.
- `rawseal` makes no network connections. Sealed files use a Zstandard window of at most 128 MiB, and every reader refuses a frame that needs more, so a crafted `.jsonl.zst` cannot make a reader reserve more memory than that. High-level readers (`iter_events`, `TailReader`, `seal_file`, `build_manifest`, and CLI commands) do not yet take a smaller `max_window_size` (tracked in [ROADMAP.md](https://github.com/javadzareei/rawseal/blob/main/ROADMAP.md)); use `rawseal.zst.decompressor(max_window_size=...)` directly for that.
- **The archive cannot vouch for itself.** On its own, `rawseal verify` finds accidents and edits that leave the rest of the store as it was. It does not find a change by somebody who can write to the store and then seals and builds the manifests again, or deletes the newest manifest: everything it compares lies in the store. To find that too, save each day's digest where the recording account cannot change it, and verify against the copy:

  ```bash
  # after each day's manifest; /mnt/elsewhere stands for another host, account or service
  cat ./my-archive/manifests/2026-01-15.json.sha256 >> /mnt/elsewhere/my-archive.sha256
  rawseal verify --store ./my-archive --strict --anchors /mnt/elsewhere/my-archive.sha256
  ```

  Add a line each day and keep the old ones: a store that was rebuilt does not match them, so a new line cannot hide the change. A matching digest covers its own day and every day before it, back to the first manifest. On those days `--anchors` also makes every file that no manifest lists an error, with or without `--strict`. Days after the last saved digest, and days with files from before the first manifest, are not covered. That is not an error, since the newest day is often not saved yet, so let the job that verifies watch `days_not_anchored` in the `--json` result: a list that grows means that no digests are being saved. `--day` hashes only the files of those days, and `--chain-only` looks at no data files at all. Save only final digests, not `{DAY}.provisional.json.sha256`. It also cannot show that a digest was right when you saved it, so save it soon after the day ends. A copy that the same account can change proves nothing; `verify` refuses a file inside the store, and a hard link to a file in its manifest directory. `--anchors -` reads standard input, for example from `ssh` or `git show`.
- If the state directory is lost, the writer takes its sequence floor from leftover `.part` files and only the newest two days of closed and sealed files. Keep `state/` with the archive, or start a fresh store, so sequence numbers are never reused.
- See [SECURITY.md](https://github.com/javadzareei/rawseal/blob/main/SECURITY.md) for reporting vulnerabilities.

## Documentation

- [Architecture and durability invariants](https://github.com/javadzareei/rawseal/blob/main/docs/DESIGN.md)
- [Store format: every file, field and hash](https://github.com/javadzareei/rawseal/blob/main/docs/FORMAT.md)
- [Roadmap and good first issues](https://github.com/javadzareei/rawseal/blob/main/ROADMAP.md)
- [Contributing guidelines](https://github.com/javadzareei/rawseal/blob/main/CONTRIBUTING.md)
- [Security policy](https://github.com/javadzareei/rawseal/blob/main/SECURITY.md)

## Related tools

- [overfit-audit](https://github.com/javadzareei/overfit-audit): how much of your best backtest is luck.
- [vintagelog](https://github.com/javadzareei/vintagelog): point-in-time store for external data, so a backtest only sees what was known at the time.

## Contributing

Start with the [first contributions](https://github.com/javadzareei/rawseal#start-here-first-contributions) above, or the [help wanted](https://github.com/javadzareei/rawseal/issues?q=is%3Aissue%20is%3Aopen%20label%3A%22help%20wanted%22%20-linked%3Apr) issues for larger tasks, and read the [contributing guide](https://github.com/javadzareei/rawseal/blob/main/CONTRIBUTING.md) before proposing a change. Every merged pull request is credited to its author in the GitHub release notes.

## AI use

AI coding agents helped write this software. People and other AI reviewers reviewed it. The software is provided under the MIT License without warranty.

## License

MIT — see [LICENSE](https://github.com/javadzareei/rawseal/blob/main/LICENSE).
