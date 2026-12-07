# rawseal Design

This document describes the architecture, durability invariants, and failure-recovery rules of `rawseal` 0.1.0.

## Goals

1. **Zero-daemon local durability**: write raw event feeds directly to the POSIX filesystem with no broker or database required.
2. **Exact deterministic replay**: merge any subset of streams and partition keys in exact global receive order across live (`.jsonl.part`), closed (`.jsonl`), and sealed (`.jsonl.zst`) files.
3. **Tamper-evident immutability**: seal closed hours once, verify compressed output by full decompression before deleting uncompressed originals, and chain daily manifests by SHA-256.
4. **Bounded memory**: stream both writing, sealing, verification, batch reading, and live tailing in fixed-size chunks, even when individual events exceed 1 MiB.

## Core invariants

### 1. Global monotonic sequence (`SeqAllocator`)

Every event receives a strictly increasing integer `seq`. To avoid an `fsync` on every event, `SeqAllocator` reserves numbers in blocks (default `100_000`) and atomically writes the exclusive upper bound to `state/seq_hwm` (`tmp` + `fsync` + `os.replace` + `fsync_dir`) **before** handing out any number in that block.

- Within a single writer process run, `seq` is contiguous (`k, k+1, k+2, ...`).
- After a clean restart or crash (`SIGKILL`), the writer resumes at `max(seq_hwm, recovered_max_seq + 1, flushed_seq + 1)`.
- Unused numbers from the previous process's block appear as a jump immediately before a restart marker event (for example `{"event": "writer_start"}`). Daily manifests classify those jumps as `restart_skips` rather than `missing_seq`.

### 2. Non-decreasing receive time (`t`)

`RawWriter.append()` maintains `t_floor = max(clock.now_ms(), t_floor)`. If the wall clock steps backwards (for example due to NTP adjustment), `t` stays pinned at `t_floor` rather than decreasing.

Because `t` never decreases along `seq`:
- Every event in UTC hour `H` has strictly smaller `seq` than every event in hour `H + 1`.
- Once the receive clock advances past hour `H`, no later event can ever belong to hour `H`, so `HH.jsonl.part` can be safely closed to read-only `HH.jsonl`.
- Readers only need to k-way merge files within one UTC hour at a time, then advance to the next hour.

### 3. Per-store locking, closed-hour immutability, and startup repair

`RawWriter` acquires an exclusive non-blocking `fcntl.flock` on `state/writer.lock` before inspecting or modifying any files (and releases the lock and any opened file descriptors if initialization fails). Once `close()` is called, the writer marks itself closed and rejects any subsequent `append()`, `flush()`, `flush_async()`, or `close_all()` with `ValueError`.

Closed and sealed hours are immutable: `_HourFile` / `_file_for_id()` refuse to open `HH.jsonl.part` if `HH.jsonl` or `HH.jsonl.zst` already exists for that `(stream, key, day, hour)`, and `close_hour_file()` uses `os.link` + `os.unlink` so it never overwrites an existing `HH.jsonl`. `RawWriter.append()` validates timestamps, payload JSON serialization, and target hour availability before advancing `SeqAllocator` or `t_floor`, so a rejected event never leaks a sequence number or poisons `t_floor`.

On startup, `recover_parts()` scans leftover `.jsonl.part` files:

1. Any trailing incomplete line (bytes after the final `\n`) is truncated and `fsync`'d using backward chunk scanning (handling lines of arbitrary length and skipping trailing blank lines).
2. High-water `max_seq` and `max_t` are recovered from repaired `.part` files and the most recent closed/sealed days.
3. Each `.part` file is resolved deterministically:
   - `deleted-empty`: empty after truncation -> unlinked.
   - `reopened`: belongs to the current (or future) hour and no closed/sealed file exists -> reopened in `_files` so it will still close automatically when the hour ends, even if no new events arrive for that stream.
   - `orphaned`: a closed or sealed file already exists for the same hour -> renamed to `.jsonl.part.orphan` for inspection.
   - `closed`: belongs to a past hour -> `chmod 0444`, linked to `.jsonl` without overwriting, `.part` unlinked, and parent directory `fsync`'d.

### 4. Durable flush horizon (`state/flushed.json`)

`flush()`, `flush_async()`, `close_all()`, and `close()` serialize buffer snapshot (`_take`) and disk writes (`_write_locked`) under a single `_flush_lock` (always acquired before the short buffer `_lock`), so concurrent flushes cannot reorder events, regress `flushed.json`, or race on hour rollover.

Buffered lines are written to open `.jsonl.part` descriptors with `os.write` and flushed to disk with `os.fsync`. Only after every file in the flush batch is durable (and past-hour files are moved to `.jsonl`) does the writer atomically update `state/flushed.json` (via a unique temp file + `fsync` + `os.replace` + `fsync_dir`), advancing `flushed_seq` strictly monotonically.

`TailReader.poll()` reads `flushed.json` **before** scanning directories. The marker includes committed byte positions for files in its UTC hour, so a live reader stops before uncommitted bytes. With older markers containing only sequence and time, the reader probes complete lines and keeps only positions and events through the recorded sequence. Each live file resumes from its last complete, durable line after a failed flush or writer restart.

Final manifest publication serializes the manifest chain and takes a lock for the UTC day being finalized. The writer takes that same daily lock when opening a new hour file, so publishing an earlier day can overlap writes to a later day.

### 5. Sealer state machine (`rawseal/sealer.py`)

`seal_pending()` acquires an exclusive non-blocking `fcntl.flock` on `raw/.sealer.lock` for the duration of the pass (raising `InstanceLocked` if another sealer process is already active on the same `raw_dir`). It is safe to run alongside a live `RawWriter` because the writer only appends to `.jsonl.part` while the sealer only processes closed `.jsonl` files.

For each closed `HH.jsonl` file:

1. Stream-compress into a unique per-process temporary file (`HH.jsonl.zst.<rand>.tmp`) while computing the uncompressed SHA-256, non-empty line count, first/last `seq` and `t`, and validating that every non-empty line parses as a valid UTF-8 JSON object with integer `seq` and `t`.
2. Reject files that do not end with `\n` or contain invalid JSON records (unlink the temp file and raise `SealError` before moving anything into place).
3. Decompress the temporary archive from start to finish and verify that the decompressed SHA-256 and byte count exactly match step 1.
4. Set `0444`, atomically replace `HH.jsonl.zst`, `fsync_dir`, and record the sealed file's `(dev, ino, size)`.
5. Atomically write `HH.seal.json` (`0444`, via a unique temp file).
6. Call `lock_files()`, which opens files and parent directories with `O_NOFOLLOW` (refusing symlinks) to apply `0444` and optional `Ownership` handoff with sticky bit (`01775`) on stream, key, and day directories.
7. Confirm `HH.jsonl.zst` still has the exact `(dev, ino, size)` from step 4 before unlinking `HH.jsonl` and calling `fsync_dir`.

If a crash occurs at any step, the next `seal_pending()` call repairs it:
- Leftover `.tmp` files (both legacy `*.tmp` and unique `*.<rand>.tmp`) are removed.
- If `.jsonl`, `.jsonl.zst`, and `.seal.json` all exist and match both content and compressed hashes, the redundant `.jsonl` is unlinked; if they differ, both are kept and an error is reported.
- If `.jsonl` and `.jsonl.zst` exist without `.seal.json`, the unverified `.jsonl.zst` is removed and sealing is redone from `.jsonl`.

### 6. Streaming readers (`rawseal/reader.py`)

- `iter_events()` groups readable files (`closed > sealed > part`) by UTC hour (using unbounded upper scans when `end_ms` is `None`, without clamping explicit timestamps to 2100) and performs an hourly `heapq.merge` keyed by `ev.seq`.
- `TailReader` discovers active hour files by scanning existing day directories under each `(stream, key)` (bounded by `cur_hour` and the flush horizon, never enumerating empty calendar dates since 1970). It maintains one `_TailFile` per active hour file and drops entries that vanish before first open so `cur_hour` always advances cleanly. For uncompressed files it uses `os.pread` with a tracked byte offset and checks whether `.part` still exists **before** reading so a concurrent rotation to `.jsonl` never misses final bytes. For sealed `.jsonl.zst` files it opens a `zstandard` `stream_reader` and reads incrementally up to `fill_bytes` per refill (or until at least one full line is decoded if a single line exceeds `fill_bytes`), avoiding whole-file decompression into RAM.

### 7. Hash-chained daily manifests (`rawseal/manifest.py`)

`build_manifest()` validates `day` strictly as a calendar `YYYY-MM-DD`, refuses to persist a manifest with a `streams` filter (`write=True` requires full-store scope; use `write=False` / `--dry-run` for filtered inspection), refuses to overwrite an existing day (`FileExistsError`), refuses to backfill an earlier UTC day after a later day's manifest already exists (`ValueError`), and refuses to run (`NotReady`) while any `.part`, `.jsonl`, or `.tmp` file exists for the target UTC day. It then:

1. Verifies every `.jsonl.zst` matches its `.seal.json` compressed digest and byte size.
2. Links `prev` to the latest earlier manifest's `day` and SHA-256 digest (and carries `prev_seq`/`prev_t` across consecutive calendar days).
3. Performs a single hourly merged streaming pass over all sealed files to verify:
   - every non-empty line parses as a valid JSON object with integer `seq` and `t`,
   - actual decompressed `lines`, `content_bytes`, `content_sha256`, `first_seq`, `last_seq`, `first_t`, and `last_t` match `.seal.json` (recording verified values in manifest entries and flagging mismatches as problems),
   - zero duplicate `seq`, zero out-of-order `seq`, zero unexpected `missing_seq` gaps (allowing gaps only at configured restart events),
   - zero backward `t` jumps and all timestamps inside the UTC day,
   - presence of any caller-configured `required_streams` in every active hour (an empty day with non-empty `required_streams` is marked `complete=False`; an empty day without `required_streams` produces a valid 0-file manifest),
   - per-stream volume metrics (`events_per_s_avg`, `peak_hour`, `p99`, `max`, compression ratio).
4. Atomically writes immutable `manifests/{DAY}.json` (`0444`) and `manifests/{DAY}.json.sha256` (`0444`) via unique temp files.

`verify_chain()` verifies every manifest's JSON structure, `.sha256` sidecar, and `prev` chain links. By default it also reports prefix truncation if the earliest manifest on disk has a non-null `prev` link (callers that intentionally prune old head manifests can pass `allow_truncated_head=True`). `verify_files()` and `verify_entries()` confine all entry paths inside the store root (or optional `raw_dir`), rejecting path traversal and external symlinks.

## Failure and publication boundaries

A write or sync failure poisons the writer instance. Close it before reopening and recovering
the durable on-disk state. The shutdown gate excludes racing appends from the final flush, and
retiring hours remain tracked until both data and directory transitions are durable.

Final manifest publication requires the UTC day to have ended. A final manifest serializes
publication against new hour files, rechecks inventory, and places a durable day fence before
creating the manifest and digest exclusively. If publication stops between those files, rebuilding
with the original settings revalidates the snapshot before creating the missing digest.
A provisional manifest has a separate filename and does not fence the day. Verification
reports checksum integrity and inventory completeness separately.

Archive readers, writers, sealers, and manifest scans use a configurable byte limit per JSON
record. Batch readers re-resolve an hour whose path disappears before the first record is
emitted. The archive roots and path components remain a trusted boundary.
