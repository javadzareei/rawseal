# Store format

Everything a program needs to read and check a rawseal store, without reading rawseal's
code. The [design notes](DESIGN.md) explain why the format looks this way; this page only
says what is in each file. The folder tree and the life of an hour file are in the
[README](https://github.com/javadzareei/rawseal#storage-layout-and-lifecycle).

All timestamps are integer UTC milliseconds since the Unix epoch (`t`, `first_t`, `last_t`,
`sealed_at`, `created_at`, and the `from_t`/`to_t` of a downtime entry). All hashes are
hexadecimal SHA-256 digests. Archive files (`.jsonl`, `.jsonl.zst`, `.seal.json`,
manifests, `.finalized`) are read-only (mode 0444). Writable are the open hour file
(`{HH}.jsonl.part`), the state files the writer updates (`state/seq_hwm`,
`state/flushed.json`) and the lock files, which only carry an `flock`:
`state/writer.lock`, `raw/.writer.lock`, `raw/.sealer.lock` and
`raw/.YYYY-MM-DD.publication.lock`.

## Folders and names

```text
<store>/
  state/
    writer.lock       flock held by the writer of this state directory
    seq_hwm           durable upper bound of the reserved sequence-number block
    flushed.json      durable flush horizon: {"seq": ..., "t": ..., "file_ends": {...}}
  raw/
    .writer.lock      flock allowing one RawWriter per raw directory
    .sealer.lock      flock held by the single active seal_pending() pass
    .YYYY-MM-DD.publication.lock  serializes final publication with hour-file creation
    .YYYY-MM-DD.finalized   durable fence against creating new files for that day
    .crash_gaps.json  seq ranges kept past a crashed flush (only in unflushed="keep" mode)
    .restart_skips.json  seq ranges earlier writers reserved and never confirmed
    {stream}/{key}/{YYYY-MM-DD}/
      {HH}.jsonl.part     open UTC hour, uncompressed JSON Lines, append-only
      {HH}.jsonl          closed UTC hour, uncompressed, read-only, ready to seal
      {HH}.jsonl.zst      sealed UTC hour, one zstd frame with checksum, read-only
      {HH}.seal.json      per-hour metadata and digests, read-only
      {HH}.jsonl.part.orphan    a .part file the next writer found older than the
                          flush marker; renamed aside, kept for inspection
      {HH}.seal.json.lost       set aside when the sealed file itself is gone
  manifests/
    {YYYY-MM-DD}.json         immutable daily manifest, chained to the previous day
    {YYYY-MM-DD}.json.sha256  digest of the manifest file
    {YYYY-MM-DD}.provisional.json  optional snapshot of a day that has not ended
```

- `HH` is the two-digit UTC hour, `00` to `23`.
- A stream name matches `[a-z0-9_-]{1,64}`.
- A key matches `[A-Za-z0-9._:@+-]{1,128}` and is never `.` or `..`.
- `YYYY-MM-DD` is the UTC day. A record belongs to the day and hour of its `t`.
- Endings: `.jsonl.part` = still open; `.jsonl` = closed, not yet compressed;
  `.jsonl.zst` + `.seal.json` = sealed; `.tmp` is a temporary file of a publishing step.
  A day with only `.jsonl.zst` and `.seal.json` files needs no more work.

## One record

Each `.jsonl` or decompressed `.jsonl.zst` file holds compact UTF-8 JSON objects, one per
line, each terminated by `\n`:

```json
{"seq":1,"t":1768435200000,"stream":"telemetry","key":"sensor-a","payload":{"temp_c":21.4},"meta":{"source":"demo"}}
```

| Field | Type | Missing | Meaning |
|---|---|---|---|
| `seq` | integer | no | Global sequence number, strictly increasing in receive order. The numbers are global, not per stream: a stream's own `seq` values jump whenever another stream writes in between — that is not a gap. |
| `t` | integer | no | UTC receive time in milliseconds. Non-decreasing within a file. |
| `stream` | string | no | Stream name, `[a-z0-9_-]{1,64}`. |
| `key` | string | no | Partition key, `[A-Za-z0-9._:@+-]{1,128}`, not `.` or `..`. |
| `payload` | any JSON value | no | The recorded data: object, string, array, number, bool or null. |
| `meta` | object | yes | Optional transport or encoding metadata, for example `{"encoding": "base64"}` for a string-encoded binary payload. |

## `HH.seal.json`

Written when an hour is sealed; it describes the `.jsonl.zst` next to it.

| Field | Type | Meaning |
|---|---|---|
| `file` | string | Name of the sealed file, `{HH}.jsonl.zst`. |
| `stream` | string | Stream of the hour. |
| `key` | string | Key of the hour. |
| `day` | string | UTC day, `YYYY-MM-DD`. |
| `hour` | string | UTC hour, `HH`. |
| `lines` | integer | Number of records in the hour. |
| `content_bytes` | integer | Size of the uncompressed JSON Lines bytes. |
| `content_sha256` | string | SHA-256 over exactly those uncompressed bytes. |
| `zst_bytes` | integer | Size of the compressed file. |
| `zst_sha256` | string | SHA-256 over the compressed file's bytes. |
| `first_seq` | integer | `seq` of the first record. |
| `last_seq` | integer | `seq` of the last record. |
| `first_t` | integer | `t` of the first record. |
| `last_t` | integer | `t` of the last record. |
| `level` | integer | zstd level used. |
| `window_log` | integer | zstd window log used. |
| `cpu_s` | number | Sealer CPU seconds used. |
| `wall_s` | number | Sealer wall-clock seconds. |
| `sealed_at` | integer | UTC milliseconds when the seal finished. |
| `sealer` | string | rawseal version that sealed the hour. |

`content_sha256` is over the uncompressed bytes, `zst_sha256` over the compressed bytes.
Both are checked again when the daily manifest is built.

After `rawseal seal --adopt-orphans` has rebuilt a `seal.json` whose original was lost,
that file additionally carries `"adopted": true`, and its `level` and `window_log` are
`null` — the compression parameters cannot be read back from the compressed file alone.
Its content hash, line count and `seq`/`t` bounds describe what is on disk now and were
never compared with the original data.

## The daily manifest

`manifests/{YYYY-MM-DD}.json` is written once the UTC day has ended, every closed hour of
that day is sealed, and every earlier day with archive files has its own manifest. It never
changes afterwards. The `.sha256` file next to it holds `<digest>  <name>\n` — the SHA-256
of the manifest file's exact bytes.

| Field | Type | Meaning |
|---|---|---|
| `version` | integer | Manifest format version, `1` today. See "What may change". |
| `day` | string | UTC day the manifest covers, `YYYY-MM-DD`. |
| `created_at` | integer | UTC milliseconds when the manifest was built. |
| `provisional` | bool | `true` only for a snapshot of a day that has not ended. |
| `files` | array | One entry per sealed hour file; see below. |
| `totals` | object | Day totals; see below. |
| `completeness` | object | What the scan found; see below. |
| `stats` | object | Per-stream statistics; see below. |
| `prev` | object or null | Chain link to the previous manifest; see below. |

`prev.sha256` covers the exact bytes of the previous day's manifest file, byte for byte.
The `.sha256` sidecar file contains the same digest for the newest manifest; keep a copy of
it somewhere outside the store if you need to detect a removed newest manifest.

### `files[]` entry

| Field | Type | Meaning |
|---|---|---|
| `path` | string | Sealed file, relative to the store root (`raw/{stream}/{key}/{day}/{HH}.jsonl.zst`). |
| `stream` | string | Stream of the hour. |
| `key` | string | Key of the hour. |
| `hour` | string | UTC hour, `HH`. |
| `lines` | integer | Records actually counted in the file (not copied from `seal.json`). |
| `first_seq` | integer | `seq` of the first record. |
| `last_seq` | integer | `seq` of the last record. |
| `first_t` | integer | `t` of the first record. |
| `last_t` | integer | `t` of the last record. |
| `bytes` | integer | Size of the `.jsonl.zst` file. |
| `sha256` | string | SHA-256 over the `.jsonl.zst` file's bytes. |
| `content_bytes` | integer | Uncompressed size. |
| `content_sha256` | string | SHA-256 over the uncompressed bytes. |
| `level` | integer | zstd level used. |
| `window_log` | integer | zstd window log used. |
| `seal_meta` | string | Path of the `.seal.json`, relative to the store root. |
| `seal_meta_sha256` | string | SHA-256 over the `.seal.json` file's bytes. |

### `totals`

| Field | Type | Meaning |
|---|---|---|
| `files` | integer | Number of entries in `files`. |
| `lines` | integer | Sum of `lines`. |
| `bytes` | integer | Sum of compressed sizes. |
| `content_bytes` | integer | Sum of uncompressed sizes. |
| `first_seq` | integer or null | First `seq` of the day; null for a day without events. |
| `last_seq` | integer or null | Last `seq` of the day; null for a day without events. |
| `first_t` | integer or null | First `t` of the day. |
| `last_t` | integer or null | Last `t` of the day. |

### `completeness`

| Field | Type | Meaning |
|---|---|---|
| `complete` | bool | False if any of `duplicates`, `out_of_order`, `missing_seq`, `t_backwards`, `missing_required_hours` or `problems` is non-empty/non-zero. `restarts`, `restart_skips`, `crash_skips` and `downtime` do not make a day incomplete — they are explained history. |
| `duplicates` | integer | Events seen more than once across the day's files. |
| `out_of_order` | integer | Events whose `seq` is below the running maximum. |
| `missing_seq` | array | `[first, last]` pairs of sequence ranges never written and never explained. |
| `restart_skips` | array | `[first, last]` pairs of sequence ranges skipped by a writer restart (a new writer always reserves a fresh block of sequence numbers). |
| `crash_skips` | array | `[first, last]` pairs of sequence ranges a crashed writer left on disk past its last confirmed flush (kept only in `unflushed="keep"` mode; in `"trim"` mode those lines are cut instead). |
| `restarts` | array | `seq` values at which a writer restart was detected. |
| `downtime` | array | Objects `{"from_t": ..., "to_t": ..., "ms": ...}`: time spans with no recorder running, detected from the event before a restart to the restart itself. |
| `downtime_ms` | integer | Sum of the `ms` above. |
| `t_backwards` | integer | Events whose `t` is below the running maximum. |
| `missing_required_hours` | object | Streams with hours that have no sealed file, when required streams were configured. |
| `problems` | array | Human-readable problems found while scanning, one string each. |

A restart explains the sequence gap it causes: the skipped range sits immediately **before**
a `restarts` entry (the fresh writer block starts at that entry's `seq`) and is listed in
`restart_skips`, not a loss. A gap with no restart behind it is a real hole and lands
in `missing_seq`, unless the crashed writer had left those lines unconfirmed and the store
runs in `keep` mode, which puts them in `crash_skips`.

#### `raw/.restart_skips.json`

Written by `RawWriter` at startup, before it can store an event. A writer that stopped
before it confirmed an event leaves sequence numbers that the flush marker no longer
matches; the next writer records the reserved-but-unconfirmed range there, as
`{"ranges": [[first, last], ...]}` with sorted `[first, last]` integer pairs. Ranges the
new writer itself covers are dropped, so the file never explains numbers that stand for
real events. Daily manifests copy the surviving ranges into the manifest's
`completeness.restart_skips` (also when no restart event such as `writer_start` follows —
only that event gives a manifest the time of the restart). A range in
`.restart_skips.json` that sits inside a day's covered span therefore explains a
`missing_seq` hole as skipped history, exactly like a `restarts` entry does.

### `stats` (per stream)

The object maps each stream name to:

| Field | Type | Meaning |
|---|---|---|
| `lines` | integer | Records of the stream on that day. |
| `content_bytes` | integer | Uncompressed bytes of the stream. |
| `zst_bytes` | integer | Compressed bytes of the stream. |
| `ratio` | number or null | `content_bytes / zst_bytes`, rounded; null with no bytes. |
| `events_per_s_avg` | number | Lines divided by 86400. |
| `events_per_s_peak_hour` | number | Busiest hour's lines divided by 3600. |
| `events_per_s_p99` | number | 99th percentile of per-second counts. |
| `events_per_s_max` | integer | Busiest per-second count. |
| `lines_by_key` | object | Lines per key of the stream. |
| `seal_cpu_s` | number | Sealer CPU seconds spent on the stream's hours. |

### `prev`

| Field | Type | Meaning |
|---|---|---|
| `day` | string | UTC day of the previous manifest. |
| `sha256` | string | SHA-256 over the exact bytes of that manifest file. |

## How to check a day, step by step

With standard tools only (`sha256sum`, `zstd`, `jq`), for one day `DAY` in a store at
`STORE`. Every step proves one thing and says what it does not. A step that fails ends with an
exit status other than 0. In a bash script, put `set -eo pipefail` in front to stop at the first one.

```sh
STORE=/path/to/store
DAY=2026-01-15
cd "$STORE/manifests"

# 1. The manifest file matches its published digest.
#    Proves: these manifest bytes are the ones published for the day.
#    Does not prove: that this is the newest manifest.
sha256sum -c "$DAY.json.sha256"

# 2. The chain link points at the real previous manifest.
#    Proves: the previous day's manifest bytes are unchanged since this manifest was built.
#    Does not prove: that the previous manifest was not replaced together with this one
#    (a whole chain rewritten in order stays self-consistent; step 1 per day from an
#    outside copy of the digests closes that).
#    The first manifest of a store has "prev": null; skip the comparison for it.
if [ "$(jq -r '.prev // "null"' "$DAY.json")" != "null" ]; then
  PREV=$(jq -r '.prev.day' "$DAY.json")
  GOT=$(sha256sum "$PREV.json" | cut -d' ' -f1)
  if [ "$GOT" = "$(jq -r '.prev.sha256' "$DAY.json")" ]; then echo "prev $PREV: OK"
  else echo "prev $PREV: DIFFERENT"; false; fi
else
  echo "first day: no previous manifest"
fi

# 3. Every sealed file matches the hash in the manifest. Compares, does not print.
#    Proves: the compressed archive bytes are the ones the manifest describes.
cd "$STORE"
jq -r '.files[] | "\(.sha256)  \(.path)"' "manifests/$DAY.json" | sha256sum -c

# 4. Every hour decompresses cleanly and its uncompressed bytes match the content hash.
#    Proves: the records can be read back and were not changed after sealing.
jq -r '.files[] | "\(.content_sha256) \(.path)"' "manifests/$DAY.json" | while read -r want f; do
  got=$(zstd -dc "$f" | sha256sum | cut -d' ' -f1)
  if [ "$got" = "$want" ]; then echo "$f: OK"; else echo "$f: DIFFERENT"; exit 1; fi
done

# 5. Record counts and sequence bounds agree with the manifest.
#    Proves: no line was added to or removed from a manifest-listed hour after the
#    manifest was built.
#    Does not prove: that every hour file on disk is in the manifest — an hour file the
#    manifest does not know about is not walked here. Compare the files below `raw/` with
#    `.files[].path` (or use `rawseal verify`) to close that.
jq -r '.files[] | "\(.lines) \(.first_seq) \(.last_seq) \(.path)"' "manifests/$DAY.json" |
while read -r want_lines want_first want_last f; do
  out=$(zstd -dc "$f" | jq -r -s '"\(length) \(.[0].seq) \(.[-1].seq)"')
  if [ "$out" = "$want_lines $want_first $want_last" ]; then echo "$f: OK"
  else echo "$f: DIFFERENT ($out, expected $want_lines $want_first $want_last)"; exit 1; fi
done

# 6. The day as a whole has no unexplained holes.
#    Proves: the scanner that built the manifest found no duplicate, reordered or missing
#    sequence numbers, and no unexplained problem.
jq -e '.completeness.complete and
       (.completeness.duplicates == 0) and (.completeness.out_of_order == 0) and
       (.completeness.missing_seq == []) and (.completeness.t_backwards == 0) and
       (.completeness.problems == [])' "manifests/$DAY.json"
```

What checking cannot see from the store alone: a removed newest manifest (step 2 links
backwards, so nothing points forward at the newest one) — keep each day's `.sha256` file
outside the store to cover that; and events the recorder never received (the store proves
what arrived, not what the world produced).

## What may change

`version` is `1` today. Manifests are immutable, so a file written by an older version
keeps that version for ever; a new rawseal may write a higher version for new days.

- A reader must ignore fields it does not know, in the manifest and in `seal.json`.
  New fields are added without bumping `version` when they only describe more of the
  same data; `version` is bumped when a field changes meaning or a rule changes.
- A record's envelope is fixed: `seq` and `t` first, `payload` and `meta` as above.
  Anything inside `payload` is the sender's business.
- Files are never rewritten in place: an hour moves `.part` → `.jsonl` → `.jsonl.zst`
  with its `.seal.json`, and manifests are published once. A file you have hashed stays
  byte-identical unless something is wrong.
