# rawseal Design

This document describes the architecture, durability invariants, and failure-recovery rules of `rawseal` 0.1.0. What is actually in each file — fields, types and hashes — is specified in [FORMAT.md](FORMAT.md); this page explains why.

## Goals

1. **Zero-daemon local durability**: write raw event feeds directly to the POSIX filesystem with no broker or database required.
2. **Exact deterministic replay**: merge any subset of streams and partition keys in exact global receive order across live (`.jsonl.part`), closed (`.jsonl`), and sealed (`.jsonl.zst`) files.
3. **Tamper evidence, with a digest kept outside the store**: seal closed hours once, verify compressed output by full decompression before deleting uncompressed originals, and chain daily manifests by SHA-256.
4. **Bounded memory**: stream both writing, sealing, verification, batch reading, and live tailing in fixed-size chunks, even when individual events exceed 1 MiB.

## Core invariants

### 1. Global monotonic sequence (`SeqAllocator`)

Every event receives a strictly increasing integer `seq`. To avoid an `fsync` on every event, `SeqAllocator` reserves numbers in blocks (default `100_000`) and atomically writes the exclusive upper bound to `state/seq_hwm` (`tmp` + `fsync` + `os.replace` + `fsync_dir`) **before** handing out any number in that block. The file holds only the upper bound as ASCII digits (an empty file means 0); `SeqAllocator` and `verify_state()` reject any other content as a damaged state file naming `seq_hwm`.

- Within a single writer process run, `seq` is contiguous (`k, k+1, k+2, ...`).
- After a clean restart or crash (`SIGKILL`), the writer resumes at `max(seq_hwm, recovered_max_seq + 1, flushed_seq + 1)`.
- Unused numbers from the previous process's block appear as a jump immediately before a restart marker event (for example `{"event": "writer_start"}`). Daily manifests classify those jumps as `restart_skips` rather than `missing_seq`.
- The event is not needed for that. With a usable `flushed.json`, a starting writer adds `[last confirmed or recovered seq + 1, next seq - 1]` to `raw/.restart_skips.json` before it can store an event, and manifests report a jump inside such a range as `restart_skips` too. The range ends below the new writer's first number and starts above everything a flush confirmed, so an event that is lost later is still `missing_seq`. When the state files were lost and a writer starts at a lower number again, it first cuts every recorded range at that number, because those numbers now stand for events.

### 2. Non-decreasing receive time (`t`)

`RawWriter.append()` maintains `t_floor = max(clock.now_ms(), t_floor)`. If the wall clock steps backwards (for example due to NTP adjustment), `t` stays pinned at `t_floor` rather than decreasing.

Because `t` never decreases along `seq`:
- Every event in UTC hour `H` has strictly smaller `seq` than every event in hour `H + 1`.
- Once the receive clock advances past hour `H`, no later event can ever belong to hour `H`, so `HH.jsonl.part` can be safely closed to read-only `HH.jsonl`.
- Readers only need to k-way merge files within one UTC hour at a time, then advance to the next hour.

### 3. Per-store locking, closed-hour immutability, and startup repair

`RawWriter` acquires exclusive non-blocking `fcntl.flock` locks on `raw/.writer.lock` and `state/writer.lock` before inspecting or modifying any files (and releases the lock and any opened file descriptors if initialization fails). Once `close()` is called, the writer marks itself closed and rejects any subsequent `append()`, `flush()`, `flush_async()`, or `close_all()` with `ValueError`.

Closed and sealed hours are immutable: `_HourFile` / `_file_for_id()` refuse to open `HH.jsonl.part` if `HH.jsonl` or `HH.jsonl.zst` already exists for that `(stream, key, day, hour)`, and `close_hour_file()` uses `os.link` + `os.unlink` so it never overwrites an existing `HH.jsonl`. `RawWriter.append()` validates timestamps, payload JSON serialization, and target hour availability before advancing `SeqAllocator` or `t_floor`, so a rejected event never leaks a sequence number or poisons `t_floor`. An explicit `t` more than `max_future_ms` (one hour by default) ahead of the clock is also rejected before anything changes: since `t` never decreases, one far-future timestamp would otherwise pin every later event to it.

After a write or sync failure the writer is unusable; `close()` still releases its handles and locks, and then raises `ValueError` because events buffered since the last good flush were not written. Leaving a `with RawWriter(...)` block on an exception does not replace that exception with this one.

Data and directory syncs go through `full_fsync()`, which uses `F_FULLFSYNC` where the platform has it (macOS, where plain `fsync` can leave data in the drive's cache) and falls back to `fsync`.

On startup, `recover_parts()` scans leftover `.jsonl.part` files:

1. Any trailing incomplete line (bytes after the final `\n`) is truncated and `fsync`'d using backward chunk scanning (handling lines of arbitrary length and skipping trailing blank lines). The file is opened with `O_NOFOLLOW`, made writable through that handle, and truncated with `ftruncate` on a second handle checked to be the same inode. Before a `.part` file is renamed, linked, or removed in step 3, its name is checked to still point at that inode.
   With a usable `flushed.json` and the default `unflushed="trim"`, whole trailing lines whose `seq` is above the marker's `seq` are then cut too (read backwards from the end, since lines in one hour file are in `seq` order). They reached the disk, but no flush confirmed them, and a crash in the middle of a flush can leave some of them without lines of other keys that came before them. With `unflushed="keep"` they stay, and `[marker seq + 1, recovered max seq]` is added to `raw/.crash_gaps.json` instead.
   Before that, the bytes past each file's confirmed size (`file_ends` in `flushed.json`) are parsed line by line, and the file is cut before the first line that cannot be read. File systems can leave zero-filled or stale blocks there after a power cut, and those may end in `\n`. A file of the marker's hour that `file_ends` does not list, or of a later hour, has a confirmed size of 0. For an earlier hour, or a marker without `file_ends`, the size is unknown and nothing is cut. An unreadable line that was confirmed, or may have been, raises `DamagedRecord` with the file and line number.
2. High-water `max_seq` and `max_t` are recovered from repaired `.part` files and the newest two days of closed/sealed files (see "Failure and publication boundaries" for what this means when the state directory is lost).
3. Each `.part` file is resolved deterministically:
   - `deleted-empty`: empty after truncation -> unlinked.
   - `reopened`: belongs to the current (or future) hour and no closed/sealed file exists -> reopened in `_files` so it will still close automatically when the hour ends, even if no new events arrive for that stream.
   - `orphaned`: a closed or sealed file with other content already exists for the same hour -> renamed to `.jsonl.part.orphan` for inspection.
   - `closed`: belongs to a past hour -> `chmod 0444`, linked to `.jsonl` without overwriting, `.part` unlinked, and parent directory `fsync`'d. After a crash between the link and the unlink, the leftover `.part` name is only unlinked. If a sealer has archived the `.jsonl` in the meantime, this happens once the bytes of the `.part` file and of the archive match `seal.json`.

### 4. Durable flush horizon (`state/flushed.json`)

`flush()`, `flush_async()`, `close_all()`, and `close()` serialize buffer snapshot (`_take`) and disk writes (`_write_locked`) under a single `_flush_lock` (always acquired before the short buffer `_lock`), so concurrent flushes cannot reorder events, regress `flushed.json`, or race on hour rollover.

Buffered lines are written to open `.jsonl.part` descriptors with `os.write` and flushed to disk with `os.fsync`. Only after every file in the flush batch is durable does the writer atomically update `state/flushed.json` (via a unique temp file + `fsync` + `os.replace` + `fsync_dir`), advancing `flushed_seq` strictly monotonically. Past-hour files are moved to `.jsonl` only after that, so a closed or sealed file never holds lines past the horizon; after a crash those lines can only be in open `.part` files, where startup repair (section 3) finds them.

If `flushed.json` exists but cannot be used (not JSON, not an object, or no integer `seq`), the writer recovers from the archive files as it would without a marker, logs a warning, and records the reason in `RawWriter.recovery.marker_error`.

`iter_events(..., state_dir=...)` and `rawseal cat` (which uses `<store>/state` unless `--include-unflushed` is given) read open `.jsonl.part` files only up to the marker's `seq`, so they leave out lines a running writer has written but not yet confirmed. Closed and sealed files are always read in full. `cat` warns and reads open files in full when there is no usable marker.

`TailReader.poll()` reads `flushed.json` **before** scanning directories. The marker includes committed byte positions for files in its UTC hour, so a live reader stops before uncommitted bytes. With older markers containing only sequence and time, the reader probes complete lines and keeps only positions and events through the recorded sequence. Each live file resumes from its last complete, durable line after a failed flush or writer restart.

Final manifest publication serializes the manifest chain and takes a lock for the UTC day being finalized. The writer takes that same daily lock when opening a new hour file, so publishing an earlier day can overlap writes to a later day.

### 5. Sealer state machine (`rawseal/sealer.py`)

`seal_pending()` acquires an exclusive non-blocking `fcntl.flock` on `raw/.sealer.lock` for the duration of the pass (raising `InstanceLocked` if another sealer process is already active on the same `raw_dir`). It is safe to run alongside a live `RawWriter` because the writer only appends to `.jsonl.part` while the sealer only processes closed `.jsonl` files. An hour with a sealed file, its `seal.json` and nothing else needs no work. A pass compares only the names of such hours, so an idle pass stays fast however long the history is.

For each closed `HH.jsonl` file:

1. Stream-compress into a unique per-process temporary file (`HH.jsonl.zst.<rand>.tmp`) while computing the uncompressed SHA-256, non-empty line count, first/last `seq` and `t`, and validating that every non-empty line parses as a valid UTF-8 JSON object with integer `seq` and `t`.
2. Reject files that do not end with `\n` or contain invalid JSON records (unlink the temp file and raise `SealError` before moving anything into place).
3. Decompress the temporary archive from start to finish and verify that the decompressed SHA-256 and byte count exactly match step 1.
4. Set `0444`, atomically replace `HH.jsonl.zst`, `fsync_dir`, and record the sealed file's `(dev, ino, size)`.
5. Atomically write `HH.seal.json` (`0444`, via a unique temp file).
6. Call `lock_files()`, which opens files and parent directories with `O_NOFOLLOW` (refusing symlinks) to apply `0444` and optional `Ownership` handoff with sticky bit (`01775`) on stream, key, and day directories.
7. Confirm `HH.jsonl.zst` still has the exact `(dev, ino, size)` from step 4 before unlinking `HH.jsonl` and calling `fsync_dir`.

Compression uses a window of at most 128 MiB (`window_log` 10 to 27), and every reader refuses a frame that needs a larger window. Archives sealed by older versions with a larger custom `window_log` need `zstd -d --long=N` or `rawseal.zst.decompressor(max_window_size=...)` to read.

If a crash occurs at any step, the next `seal_pending()` call repairs it:
- Leftover `.tmp` files (both legacy `*.tmp` and unique `*.<rand>.tmp`) are removed.
- If `.jsonl`, `.jsonl.zst`, and `.seal.json` all exist and match both content and compressed hashes, the redundant `.jsonl` is unlinked; if they differ, both are kept and an error is reported.
- If `.seal.json` cannot be parsed or lacks its sizes and hashes while `.jsonl` is still present, the sealed copy and `.seal.json` are removed and the hour is sealed again from `.jsonl`, reported once as a repair.
- If `.jsonl` and `.jsonl.zst` exist without `.seal.json`, the unverified `.jsonl.zst` is removed and sealing is redone from `.jsonl`.

### 6. Streaming readers (`rawseal/reader.py`)

- `iter_events()` groups readable files (`closed > sealed > part`) by UTC hour (using unbounded upper scans when `end_ms` is `None`, without clamping explicit timestamps to 2100) and performs an hourly `heapq.merge` keyed by `ev.seq`.
- `TailReader` discovers active hour files by scanning existing day directories under each `(stream, key)` (bounded by `cur_hour` and the flush horizon, never enumerating empty calendar dates since 1970). It maintains one `_TailFile` per active hour file and drops entries that vanish before first open so `cur_hour` always advances cleanly. For uncompressed files it uses `os.pread` with a tracked byte offset and checks whether `.part` still exists **before** reading so a concurrent rotation to `.jsonl` never misses final bytes. For sealed `.jsonl.zst` files it opens a `SealedReader` (below) and reads incrementally up to `fill_bytes` per refill (or until at least one full line is decoded if a single line exceeds `fill_bytes`), avoiding whole-file decompression into RAM.
- After a damaged record (`DamagedRecord`), a record over the size limit (`RecordTooLong`) or a damaged end (`DamagedFile`: no final newline, or a sealed file that is cut off), a `TailReader` goes no further: every later `poll()` raises the error again, in a closed file and in a sealed one alike, so no later record is ever left out without an error. The records before the damage are returned first, and the error comes with the next `poll()`: all records of earlier hours, and those of the same hour up to the last good one before the damage. Where in its hour an unreadable record belongs is not known, so the other files of that hour are not read past that point. A sealed file's zstd stream cannot be read again, so its decompressed lines wait in the reader (at most one chunk) until they decode, and an error at the end is remembered. A failed read (`OSError`) is not damage: it is raised once, and the next `poll()` opens the file again and goes on where it stopped. Records read in the same chunk as an overlong record, just before it, are not returned, in either kind of file.
- `stream_reader` of the `zstandard` package ends without an error in the middle of a cut-off file, which then looks like a shorter hour. Everything that reads a sealed file therefore goes through `SealedReader` in `rawseal/zst.py`: it follows the frames with `decompressobj()`, 256 bytes of input at a time so that a crafted file cannot fill the memory, and raises `DamagedFile` after the content before the cut.

### 7. Hash-chained daily manifests (`rawseal/manifest.py`)

`build_manifest()` validates `day` strictly as a calendar `YYYY-MM-DD`, refuses to persist a manifest with a `streams` filter (`write=True` requires full-store scope; use `write=False` / `--dry-run` for filtered inspection), refuses to overwrite an existing day (`FileExistsError`), refuses to backfill an earlier UTC day after a later day's manifest already exists (`ValueError`), and refuses to run (`NotReady`) while any `.part`, `.jsonl`, or `.tmp` file exists for the target UTC day. It then:

1. Verifies every `.jsonl.zst` matches its `.seal.json` compressed digest and byte size.
2. Links `prev` to the latest earlier manifest's `day` and SHA-256 digest, and continues the `seq` and `t` checks from that manifest's last values, even when days without data lie in between. If it has no last `seq` because its day was empty, the search goes back to the newest manifest that has one. A damaged manifest on the way ends the search and is listed as a problem: whether events are missing cannot be known, and a comparison with a still older day would call the damaged day's events missing. An earlier day after that manifest that has archive files but no manifest is listed as a problem, and a final manifest is refused while one exists, because a later manifest would leave it outside the chain for good.
3. Performs a single hourly merged streaming pass over all sealed files to verify:
   - every non-empty line parses as a valid JSON object with integer `seq` and `t`,
   - actual decompressed `lines`, `content_bytes`, `content_sha256`, `first_seq`, `last_seq`, `first_t`, and `last_t` match `.seal.json` (recording verified values in manifest entries and flagging mismatches as problems),
   - zero duplicate `seq`, zero out-of-order `seq`, zero unexpected `missing_seq` gaps (allowing gaps only at configured restart events and inside ranges recorded in `raw/.restart_skips.json`, reported as `restart_skips`, and inside ranges recorded in `raw/.crash_gaps.json`, reported as `crash_skips`),
   - recorder downtime: for each restart event, `downtime` records the time from the last event before it (on this day or in the previous manifest) to the restart itself, and `downtime_ms` adds them up. Downtime does not make a day incomplete, because nothing was lost from what was recorded, but it shows when nothing was being recorded,
   - zero backward `t` jumps and all timestamps inside the UTC day (a file with events outside it gets one problem line with their count and the first and last `seq`),
   - presence of any caller-configured `required_streams` in every active hour (an empty day with non-empty `required_streams` is marked `complete=False`; an empty day without `required_streams` produces a valid 0-file manifest),
   - per-stream volume metrics (`events_per_s_avg`, `peak_hour`, `p99`, `max`, compression ratio).
4. Atomically writes immutable `manifests/{DAY}.json` (`0444`) and `manifests/{DAY}.json.sha256` (`0444`) via unique temp files.

`verify_chain()` verifies every manifest's JSON structure, `.sha256` sidecar, and `prev` chain links. By default it also reports prefix truncation if the earliest manifest on disk has a non-null `prev` link (callers that intentionally prune old head manifests can pass `allow_truncated_head=True`). `verify_files()` and `verify_entries()` confine all entry paths inside the store root (or optional `raw_dir`), rejecting path traversal and external symlinks. File hashing in manifests, the sealer, the writer, and `verify_entries()` goes through `sha256_file()`, which opens without following a final symlink and requires a regular file, so a symlinked archive file or sidecar is refused.

### 8. Checks of foreign files (`rawseal/check.py`)

`check_files()` reads JSON Lines files of other recorders and never touches a store. It has its own line reader, because the archive readers expect rawseal's file names, envelope and final newline and stop at the first damaged line, while a check has to go on and count.

- The first bytes decide between plain, gzip and Zstandard. Zstandard frames are followed one by one with `decompressobj()`, because a `stream_reader` ends without an error in the middle of a cut-off frame. Input goes in 256 bytes at a time, which bounds the output of one step to about 8 MiB. The record limit applies to every line.
- JSON numbers are kept as text, so numbers of any size stay exact and a quoted number equals a plain one. Times become integer nanoseconds.
- A number is compared with the one in the line before. A time is compared with the latest one so far, so small steps back within `--max-back` cannot add up unseen. After a step back is reported, the check goes on from the new value.
- `low-volume` uses the median like `verify_volume()`. Files that were not read to their end are neither compared nor part of a baseline.

## Testing the write path with fault injection

`rawseal/testing.py` holds named injection points that the write path calls into at the
steps a crash could cut. Test code registers an action at a point with `inject(point, action)`
(`rawseal.testing`) for the duration of a `with` block; the production code calls
`fire(point, ...)` there, which is a no-op when nothing is registered, so no path changes
behaviour without an injected fault. Points today: `writer.before_fsync` (bytes written to an
hour file, sync not yet done — models a power cut that leaves unconfirmed lines past the flush
horizon), `seal.after_compress` (compressed temporary archive written — a truncating action
models an archive cut in the middle of sealing, which the sealer's own verification refuses),
`seal.before_rename` (verified archive not yet renamed over its final name) and
`atomic_write.before_replace` (synced temporary file not yet renamed or linked over its target —
covers manifest, digest and `seal.json` publication). The helper also ships `fail(message)` and
`truncate(...)` actions. Every point is pinned by a test in `tests/test_injection_points.py`
that injects the fault, runs `rawseal verify` and one follow-up write or seal, and asserts the
documented behaviour.

To add a point: call `fire("your.point", ...)` at the step in the production code, name the
point and the crash it models in the module docstring of `rawseal/testing.py`, and add a test
that injects a fault there and asserts clean recovery or a named problem. Points are internal
test surface: the CLI never registers a hook, and faults are never a runtime feature.

## Failure and publication boundaries

A write or sync failure poisons the writer instance. If the allocator returns a different sequence
number from the one encoded in an event, `append()` raises `RuntimeError` before buffering it and
also marks the writer as failed. Close the writer before reopening and recovering
the durable on-disk state. The shutdown gate excludes racing appends from the final flush, and
retiring hours remain tracked until both data and directory transitions are durable.

Final manifest publication requires the UTC day to have ended. A final manifest serializes
publication against new hour files, rechecks inventory, and places a durable day fence before
creating the manifest and digest exclusively. If publication stops between those files, rebuilding
with the original settings revalidates the snapshot before creating the missing digest.
A provisional manifest has a separate filename and does not fence the day. Each provisional
build replaces the earlier snapshot and its digest, so it can be rebuilt as the day grows.
Verification reports checksum integrity and inventory completeness separately.

The chain has no key and no fixed point outside the store. It shows that a manifest was changed or
removed while the later ones stayed. It cannot show that the newest manifest was removed, or that
somebody changed a sealed file and built every manifest from that day on again: the result is a valid
chain. The fixed point is a digest (`manifests/{DAY}.json.sha256`) that is kept somewhere the recording
account cannot write, for example in a commit on another host, a log or a timestamping service.
`verify_anchors()` and `rawseal verify --anchors FILE` compare the manifests with such copies. Because each
manifest holds the digest of the one before it, one matching digest fixes its day and all earlier manifests.
On those days a file that no manifest lists could be served in place of a sealed one, so `verify --anchors`
reports it as an error, and so it does a day with files between two manifests that has none itself.
`anchored_through` in the JSON result names the last covered day, and only when nothing of this fails.
`days_not_anchored` lists the days with a manifest or files that are not covered: the later ones, and those
from before the first manifest. They are not an error, since the newest day is often not saved
yet. Every manifest is read once for the chain and the saved digests; when it is opened again for its file
list, it must still have the same digest. A saved digest without its manifest is an error, so a removed day is found as well. Every saved line is
compared, not only the newest: a job that kept just one digest and replaced it each day would save the
digest of a rebuilt chain as the new fixed point. rawseal writes no copy itself: a place
that the recording account can write to would give false confidence.

The writer's sequence floor comes from `state/seq_hwm`, `state/flushed.json` and the archive files.
Of the archive files, only leftover `.part` files and the newest two days of closed and sealed
files are read. If the state directory is lost and the newest archive data is older than that, the
floor can be lower than numbers already used; keep the state directory with the archive, or start
a fresh store.

`verify_state()` compares `flushed.json` and `seq_hwm` with the archive. It reads the marker first,
then the archive, and then both files again: what was confirmed before must be on disk, and the
state files only move forward, so a running writer never looks wrong. Records and damaged bytes
past the marker are not reported, because the next writer repairs them.

Archive readers, writers, sealers, and manifest scans use a configurable byte limit per JSON
record. Batch readers re-resolve an hour whose path disappears before the first record is
emitted. The archive roots and path components remain a trusted boundary.
