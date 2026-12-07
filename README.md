# rawseal

A crash-safe, append-only archive for raw event streams on a single POSIX machine.

Writers append compact JSON Lines to hourly files per `(stream, key)` with block-allocated monotonic sequence numbers (`seq`) and non-decreasing UTC receive times (`t`). A durable flush horizon (`state/flushed.json`) lets live consumers tail committed events safely. Completed hours are sealed once into Zstandard (`.jsonl.zst`) archives with verify-by-decompression integrity checks, optional POSIX ownership handoff, and hash-chained daily manifests.

> **Platform requirement:** `rawseal` relies on POSIX file semantics (`fcntl.flock`, `os.fsync` on directories, atomic `os.replace`/`os.link`, `os.pread`, `O_NOFOLLOW`, and POSIX permissions/ownership) and targets **Linux and macOS**. Windows and other non-POSIX platforms are not supported: `fcntl` is unavailable there, so importing `rawseal` fails immediately (`ModuleNotFoundError`) rather than running without store locks.

## Features

- **Crash-safe append-only writer (`RawWriter`)**: single-instance `fcntl.flock` (`state/writer.lock`), closed-writer guards, serialized `flush()`/`flush_async()`, buffered `O_APPEND` writes with `fsync`, automatic partial-line truncation on restart, and strict non-decreasing receive timestamps.
- **Block-allocated global sequence (`SeqAllocator`)**: strictly increasing `seq` across crashes and restarts; unused numbers from a previous block are skipped on restart and accounted for in daily manifests.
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

## Storage layout and lifecycle

```text
<store>/
  state/
    writer.lock          # exclusive flock held by the single active RawWriter
    seq_hwm              # durably persisted upper bound of the reserved seq block
    flushed.json         # {"seq": ..., "t": ...} durable flush horizon for TailReader
  raw/
    .sealer.lock         # exclusive flock held by the single active seal_pending() pass
    .day-publication.lock  # serializes final publication with the creation of hour files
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

Record envelope (compact UTF-8 JSON, one object per line):

```json
{"seq":1,"t":1768435200000,"stream":"telemetry","key":"sensor-a","payload":{"temp_c":20.0},"meta":{"source":"synthetic-sim"}}
```

- `seq`: strictly increasing global integer sequence number.
- `t`: non-decreasing UTC receive time in integer milliseconds since the Unix epoch.
- `stream`: stream name matching `[a-z0-9_-]{1,64}`.
- `key`: partition key matching `[A-Za-z0-9._:@+-]{1,128}` (cannot be `.` or `..`).
- `payload`: any JSON-serializable value (`dict`, `str`, `list`, number, `bool`, or `null`).
- `meta`: optional JSON object with transport or encoding metadata (omitted when `None`).

## CLI reference

Run `rawseal --help` or `rawseal <command> --help` for full flag details.

| Command | Purpose | Key flags |
|---|---|---|
| `rawseal seal` | Compress and verify closed `.jsonl` hour files | `--store`, `--raw-dir`, `--level` (default `19`), `--window-log` (default `27`), `--stream`, `--max-files`, `--owner-user`, `--owner-group`, `--max-record-bytes`, `--json` |
| `rawseal manifest` | Build or list hash-chained daily manifests | `--store`, `--raw-dir`, `--manifest-dir`, `--day YYYY-MM-DD`, `--list`, `--dry-run`, `--provisional`, `--strict`, `--max-record-bytes`, `--stream`, `--required-stream`, `--restart-stream`, `--restart-event`, `--json` |
| `rawseal verify` | Verify manifest hash chain and re-hash sealed files | `--store`, `--raw-dir`, `--manifest-dir`, `--day`, `--chain-only`, `--strict`, `--allow-empty`, `--json` |
| `rawseal cat` | Stream events in exact global `seq` order as JSONL | `--store`, `--raw-dir`, `--day`, `--start`, `--end`, `--stream`, `--key`, `--limit`, `--max-record-bytes` |
| `rawseal tail` | Tail durable events up to `state/flushed.json` as JSONL | `--store`, `--raw-dir`, `--state-dir`, `--start`, `--stream`, `--key`, `--max-events`, `--follow`, `--poll-interval`, `--limit`, `--max-record-bytes` |

`--start` and `--end` accept integer UTC epoch milliseconds, `YYYY-MM-DD`, or ISO-8601 UTC strings (for example `2026-01-15T01:00:00Z`).

### CLI exit codes and flag rules

- **Exit codes**:
  - `0`: success (also returned cleanly by `cat` and `tail` when downstream closes stdout with a broken pipe, such as `| head -n 1`).
  - `1`: runtime, lock, sealing, verification, or strict completeness failure (`InstanceLocked`, `NotReady`, `FileExistsError`, hash/chain mismatch, missing manifest directory, or `--strict` incomplete day).
  - `2`: invalid arguments or flag combinations (malformed `--day`, `--stream`, `--key`, unknown `--owner-user`, negative `--max-files` or `--poll-interval`, conflicting flags).
- **Flag interactions**:
  - `rawseal cat`: `--day` is a shorthand for `[day, next_day)` and cannot be combined with `--start` or `--end`.
  - `rawseal tail`: `--max-events` caps events returned per `poll()` call; `--limit` caps total emitted events across polls; `--poll-interval` must be `>= 0`.
  - `rawseal seal`: `--owner-group` requires `--owner-user`; `--max-files` must be `>= 0`.
  - `rawseal manifest`: `--stream` is only allowed with `--dry-run` (persistent daily manifests must cover all streams in the store).
  - `rawseal verify`: use `--raw-dir` for a custom raw directory. The JSON result separates
    `checksums_ok` from `complete` and lists uncovered paths in `coverage_problems`. Use
    `--strict` to require both checks. `--chain-only` checks only the chain and cannot be
    combined with `--strict`. `--allow-empty` permits checksum verification of an empty manifest directory.

## Limits and design boundaries

- **Single machine, per-store locking**:
  - **Writer**: one active `RawWriter` per store directory at a time, enforced by exclusive non-blocking `fcntl.flock` on `state/writer.lock`. Calling `append()`, `flush()`, `flush_async()`, or `close_all()` after `close()` raises `ValueError("writer is closed")`; concurrent `flush()`/`flush_async()` calls are serialized internally.
  - **Sealer**: one active `seal_pending()` / `rawseal seal` pass per `raw_dir` at a time, enforced by exclusive non-blocking `fcntl.flock` on `raw/.sealer.lock` (concurrent runs fail fast with `InstanceLocked`). Running `seal_pending()` alongside a live `RawWriter` is safe because the writer only appends to `.jsonl.part` files while the sealer only seals closed `.jsonl` hours.
  - **Closed hours are immutable**: once an hour file is closed (via hour rollover or `RawWriter.close_all()`) or sealed, `RawWriter` refuses to reopen or overwrite that `(stream, key, day, hour)` (`FileExistsError`). Call `close_all()` only at the end of a batch job or before advancing into a new UTC hour.
- **POSIX only**: Linux and macOS; `fcntl.flock`, `pread`, directory `fsync`, `O_NOFOLLOW`, and sticky-bit ownership semantics are not portable to Windows, where importing `rawseal` fails immediately (`ModuleNotFoundError: No module named 'fcntl'`).
- **UTC millisecond timestamps**: `t` is integer UTC milliseconds. Sub-millisecond ordering still relies on `seq`, which is strictly monotonic.
- **Durability and shutdown**: `append()` accepts an event into memory. A successful flush
  establishes the durable boundary. A write or sync failure makes that writer instance unusable.
  Close it and open a new writer to recover the on-disk state. `close()` and `close_all()` refuse
  new appends during their final flush. After a successful `close_all()`, later hour files can open.
- **Record size**: The default maximum JSONL record length is 16 MiB, excluding the newline.
  Configure it consistently for writers, readers, sealers, and manifest scans through
  `max_record_bytes` or the corresponding CLI flag.
- **Finalized days**: A final manifest requires an elapsed UTC day and a fully sealed inventory.
  It creates a durable fence against new hour files for that day. Use `manifest --provisional`
  to inspect a day that is still active. The provisional snapshot has its own filename and is
  outside the final chain. `manifest --strict` refuses incomplete data before publication.
  Manifests and sidecars are created exclusively. If a final manifest is missing its digest,
  rerun the build with the original settings to reverify the snapshot before restoring the digest.
- **Out of scope for 0.1.0**: off-host replication, SSH transfer gates, disk-pressure pruning, retention policies, and downstream rebuild/feature pipelines (see [ROADMAP.md](ROADMAP.md)).

## Troubleshooting

- **`InstanceLocked: another process holds .../writer.lock` or `.../.sealer.lock`**: another `RawWriter` or `seal_pending` process is running against the same store directory. Wait for it to exit or inspect the PID written inside the lock file. After an unclean kill (`SIGKILL`), the OS releases the `flock` automatically and the next `RawWriter` / `seal_pending` repairs any leftover `.part` or `.tmp` files.
- **`NotReady: N unsealed file(s) for YYYY-MM-DD`**: `build_manifest` requires every hour file of the day to be sealed. Wait for the UTC day to end and seal closed hours before building its final manifest.
- **`FileExistsError: manifest for YYYY-MM-DD already exists`**: manifests are write-once. Use `--dry-run` to inspect completeness without writing.
- **`FileExistsError: hour already closed or sealed`**: a writer attempted to append to a `(stream, key, day, hour)` that already has a closed `.jsonl` or sealed `.jsonl.zst` file (for example after `close_all()` within the same UTC hour). Advance to a new hour or write to a fresh store.
- **Hash mismatch in `rawseal verify`**: a sealed `.jsonl.zst` or `.seal.json` file was modified or corrupted after manifest creation, or a manifest in the chain was edited or truncated. Inspect the reported path and restore from backup.
- **Sealer reported `sealed content differs from closed file; both kept`**: a crash or external edit left mismatched `.jsonl` and `.jsonl.zst` files for the same hour. Both files are preserved untouched for manual inspection.

## Security notes

- Stream names, partition keys, UTC dates (`YYYY-MM-DD`), and `RawFileId` components are validated against strict allowlists before path construction, rejecting `/`, `\`, `.`, `..`, and impossible calendar dates.
- `verify_entries()` / `verify_files()` confine every manifest `path` and `seal_meta` entry inside the store root (or `--raw-dir`), rejecting absolute paths, `..` traversal, and symlinks pointing outside the store.
- The entire store tree must be trusted, including the raw and state roots, manifests, parents,
  and mounted paths. Keep archive roots under an administrator or archive account. Allow only
  trusted processes and accounts to change them.
- Sealed files and manifests are read-only for ordinary writes. For an ownership handoff, give
  the dedicated archive account control of the raw root and its parents so the writer cannot
  rename or replace stream directories. Give the writer only the directory access it needs.
  The sealer sets sticky permissions on stream, key, and day directories and checks the
  requested UID and GID. Verify permissions with the actual service accounts.
- `rawseal` makes no network connections. Note that The default decompressor allows large Zstandard frames, and high-level readers (`iter_events`, `TailReader`, `seal_file`, `build_manifest`, and CLI commands) do not expose a `max_window_size` parameter in 0.1.0 (tracked in [ROADMAP.md](ROADMAP.md)). Process untrusted `.jsonl.zst` archives only in an isolated, memory-limited environment (or pre-validate frames directly with `rawseal.zst.decompressor(max_window_size=...)`).
- See [SECURITY.md](SECURITY.md) for reporting vulnerabilities.

## Documentation

- [Architecture and durability invariants](docs/DESIGN.md)
- [Roadmap and good first issues](ROADMAP.md)
- [Contributing guidelines](CONTRIBUTING.md)
- [Security policy](SECURITY.md)

## AI use

AI coding agents helped write this software. People and other AI reviewers reviewed it. The software is provided under the MIT License without warranty.

## License

MIT — see [LICENSE](LICENSE).
