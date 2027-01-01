# Changelog

## Unreleased

- `rawseal check --volume-by FIELD` counts the lines per value of a field and compares each value with its own median in the files before it, so that one silent instrument in a file of many is found ([#117](https://github.com/javadzareei/rawseal/issues/117)). Without the new option the output of `check` is the same.

## 0.7.1 (2026-12-30)

Three checks are stricter, and a new page describes the store format. The archive format is the same as in 0.7.0. Nothing has to be changed if nobody put links into the store or edited its files by hand. Otherwise three commands can end differently after the upgrade:

- **`rawseal verify` can end with exit code 1 on a store that passed before**: when a sealed file or its `seal.json` is a symlink to another file in the store. Before, the link was followed. A symlink that leads out of the store was already refused.
- **`rawseal manifest` can stop on a store where it worked before**: when a sealed file or its `seal.json` is a symlink to another file in `raw/`, or when the newest earlier manifest is a symlink, wherever it leads. For the earlier manifest, `--dry-run` and `--provisional` still follow the link, so only the final build shows this.
- **`rawseal verify --anchors FILE` ends with exit code 2 when `FILE` is a hard link to a file in the store's manifest directory**, because whoever can change the store can change that link too. Save a separate copy.

The error names the file. Put a copy in the place of a symlink; the README shows how, under [Troubleshooting](https://github.com/javadzareei/rawseal/blob/main/README.md#troubleshooting). Hard links to sealed files, linked folders inside the store and a store that is reached through a link work as before.

What is new:

- `rawseal verify` refuses a sealed file or a `seal.json` that was replaced with a symlink, also when the content is the same.
- The sealer, the writer and `rawseal manifest` no longer follow a symlink when they hash a sealed file or its `seal.json`, and a named pipe in the place of a sealed file is reported instead of keeping `rawseal verify` waiting without end. A writer that has to compare such a file after a crash stops with an error that names it ([#112](https://github.com/javadzareei/rawseal/issues/112), by [@AndresBarriosProgramacion26](https://github.com/AndresBarriosProgramacion26)).
- `state/seq_hwm` may hold only the digits 0 to 9. Forms that rawseal never writes, such as `1_000` or `+5`, were accepted before. Now the writer does not start and `rawseal verify --strict` reports the file, both with its path; in Python the error is `DamagedFile`, which is a `ValueError` ([#112](https://github.com/javadzareei/rawseal/issues/112), also by [@AndresBarriosProgramacion26](https://github.com/AndresBarriosProgramacion26)).
- [docs/FORMAT.md](https://github.com/javadzareei/rawseal/blob/main/docs/FORMAT.md) describes every file, field and hash of a store, and how to check a day with `sha256sum`, `zstd` and `jq`. A test compares the page with real files.

## 0.7.0 (2026-12-28)

`rawseal verify` can compare a store with digests that you saved outside it, and a plain restart no longer makes a day incomplete. The archive format is the same as in 0.6.0. One thing to know: the store has a new file, `raw/.restart_skips.json`; keep it when you copy a store.

- Security: `rawseal verify --anchors FILE` compares the manifests with digests that you saved outside the store, and finds a store that was changed and then rebuilt as a whole. On the days that a saved digest covers, files that no manifest lists are errors too, with or without `--strict`. Without it, `verify --strict` passes such a store. README, SECURITY.md and the design notes said more about the manifest chain than it can show; they now say what it covers and how to save the digests. In Python: `parse_anchors()` and `verify_anchors()`. The archive format and the result of `verify` without the option are the same.
- Security: taking an instance lock no longer follows a symlink at the lock path. The lock is refused and the link's target stays as it is; before, the target was emptied and overwritten with the process ID. The process ID in a lock file is also synced to disk ([#50](https://github.com/javadzareei/rawseal/issues/50) and [#15](https://github.com/javadzareei/rawseal/issues/15), by [@BlackYuriJDU](https://github.com/BlackYuriJDU)).
- A writer that starts again without a restart event no longer makes the day incomplete: the numbers that the previous writer reserved and never confirmed are listed as `restart_skips` instead of `missing_seq`. Still append the restart event, because only it tells a manifest when the writer started again.
- A stored record that is longer than `max_record_bytes` no longer stops `RawWriter` from starting. A longer record past the last confirmed flush is cut like a damaged one, with every line after it.
- `rawseal manifest` reports events outside the UTC day in one problem line per file, with their count and the first and last `seq`, instead of one line per event ([#14](https://github.com/javadzareei/rawseal/issues/14), by [@mdabydeen](https://github.com/mdabydeen)).

## 0.6.0 (2026-12-24)

Damage that earlier versions passed over in silence is now reported, and starting a writer on a long history is fast. The archive format and the keys of `verify --json` are the same as in 0.5.0. Four things can behave differently after the upgrade:

- **`rawseal verify --strict` can end with exit code 1 on a store that passed before**, because it now also compares the files in `state/` with the archive. `verify --json` lists what it finds there in `coverage_problems` and sets `complete` to false. If you verify a copy with `--raw-dir`, name the state directory that belongs to it with `--state-dir`.
- `rawseal cat`, `rawseal tail` and `iter_events` stop with an error at a sealed file that is cut off, and `rawseal seal --adopt-orphans` refuses it. Before, its last records were missing without a word.
- A `TailReader` that has met a damaged record in a sealed file raises that error again on every later `poll()`. Before, it went on after the damage and left out good records around it. To read past the damage, repair or move the file and create a new reader.
- A new day is now also reported as incomplete when the damaged manifest is older than the previous one, or is still valid JSON. A line names the damaged day.

What is new:

- A sealed file that is cut off, for example by a copy that broke off, is reported as damaged by every command and reader that opens it. `rawseal seal` does not open files that are already sealed, so run `rawseal verify` after you copy a store.
- `TailReader` and `rawseal tail` return every good record before a damaged one, then raise the error, in closed and in sealed files alike. A failed read of the disk is raised once, and the next `poll()` goes on where it stopped.
- `rawseal verify` reports damaged state files, confirmed records that are missing from the archive, and state files that are older than the archive, for example after a restored backup. A `flushed.json` from earlier in the hour that is still open cannot be told from a crash and is not reported: after restoring `state/` alone, move `flushed.json` away before you start a writer.
- Starting a writer, a sealing pass with nothing to do and the sealer's status no longer take longer with every day of history: 0.1 seconds instead of 6 to 8 on a store with 172,800 files.
- Very long lines are read faster: a line of 16 MiB takes about a tenth of the time.
- A manifest of a day without events no longer hides events that were lost at the start of the next day. Before, such a day was certified as complete ([#82](https://github.com/javadzareei/rawseal/issues/82), by [@feige7007](https://github.com/feige7007)).
- The README shows a recording of the quick start.

## 0.5.0 (2026-12-23)

The new command `rawseal check` finds missing data in recordings that any program wrote, without a rawseal store. The archive format is the same as in 0.4.0. Nothing has to be changed when you upgrade, unless your Python code catches `json.JSONDecodeError` from `TailReader`: catch `DamagedRecord` or `ValueError` instead.

- New command `rawseal check` finds gaps, damage and thin files in JSON Lines files of any recorder (plain, gzip or Zstandard), without a rawseal store.
- `rawseal tail` now reports a damaged record as one `error:` line with the file and the line number, as `rawseal cat` already did. Both also report a missing final newline that way, and exit 1 without a traceback. In Python, `TailReader` raises `DamagedRecord` for a damaged record instead of `json.JSONDecodeError`, and the new `DamagedFile` stands for a file that ends without a newline or disagrees with its `seal.json`. Both are `ValueError`s. Thanks to @mdabydeen.
- After a crash while an hour was being closed, the leftover name of an hour that was sealed in the meantime is removed instead of being renamed to `.orphan`.
- Temp files left by a crashed manifest write are removed at the next publish. Thanks to @mdabydeen.
- A manifest reports a record over the size limit as such, not as a decompression error. Thanks to @LetMeSleep8h.

## 0.4.0 (2026-12-22)

Restarts after a crash or a power cut are safer, and daily manifests show gaps they used to hide. After a crash in the middle of a flush, lines that no flush confirmed are now cut by default; pass `unflushed="keep"` to keep them.

- Added `RawWriter(unflushed="trim" | "keep")`. After a crash in the middle of a flush, lines past `state/flushed.json` are cut by default, so the day stays complete. With `"keep"` they stay and daily manifests report the holes as `crash_skips`.
- After a power cut, `RawWriter` cuts unreadable bytes past the last confirmed flush instead of refusing to start, and reports them in `recovery.files[].damaged_bytes`. Damage to a confirmed line raises `DamagedRecord` with the file and line.
- The sealer now hashes the compressed file through the same handle that wrote and verified it, and checks that the renamed file is still that file before it writes `seal.json` and before it removes the closed copy, instead of reading the path again after the rename.
- `rawseal seal --adopt-orphans` (`seal_pending(adopt_orphans=True)`) deals with leftovers that were reported on every pass: a sealed file whose `seal.json` is gone gets a new `seal.json` computed from the sealed file (marked `"adopted": true`, because no closed copy is left to compare it with), and a `seal.json` whose sealed file and closed copy are both gone is renamed to `HH.seal.json.lost` so the day can be published. Without the flag, the errors now say what happened and what to do.
- A provisional manifest can be built again on a live day. Each build replaces the earlier snapshot and its digest. Before, a second build failed once any new event had arrived.
- Sequence and time continuity are checked against the newest earlier manifest, not only one for exactly the day before. A day with no data in between no longer hides a sequence gap.
- Manifests report recorder downtime: `completeness.downtime` lists, for each writer start, the time from the last event before it to the start itself, and `completeness.downtime_ms` adds them up. A restart still counts as complete, but the hours with nothing recorded are now visible.
- A manifest lists an earlier day that has archive files but no manifest as a problem, and a final manifest is refused while such a day lies between it and the previous manifest, because that day could never join the chain afterwards.
- The docs now say that the manifest chain needs an outside record of its newest digest to detect a deleted latest day, and that the writer's sequence floor reads only the newest two days of archive files when the state directory is lost.
- `rawseal seal`, `seal_compressor()` and `seal_pending()` reject a compression level that zstd would silently clamp, instead of recording a setting that was not used.
- `count_lines_bytes()` counts complete blank lines in open part files. It still ignores an unfinished last line, and event readers still skip blank lines.
- CI pins every GitHub Action to a commit, checks out without saved credentials, lints the workflows with zizmor and reports test coverage.

## 0.3.1 (2026-12-20)

- The CLI prints a one-line error for filesystem failures instead of a traceback. `tail --poll-interval` now requires a finite, positive value.

## 0.3.0 (2026-12-18)

This release also contains the changes listed for 0.2.1, which was prepared but never published to PyPI. Read the notes on zstd windows and future timestamps before upgrading.

- `RawWriter.append()` now detects a sequence allocation mismatch even under `python -O`. It raises `RuntimeError` and stops the writer before buffering a mismatched record.
- `rawseal cat` no longer prints a traceback when an archive file contains a damaged line. It prints the good lines before it, then one error line on stderr naming the file and line number (for example `error: store/raw/telemetry/sensor-01/2026-01-15/01.jsonl line 84: not valid JSON`) and exits non-zero. Readers raise the new `DamagedRecord` error, which carries the source path and line number.
- A `seal.json` that cannot be read while the closed `.jsonl` is still present is now repaired once by sealing the hour again from the closed file. Before, every seal pass reported "sealed content differs from closed file".
- Startup recovery opens leftover `.part` files without following symlinks, truncates them through checked file handles instead of by path, and checks that each name still points at the same file before renaming or removing it.
- `RawWriter.append(..., t=...)` refuses a `t` more than one hour ahead of the clock (`max_future_ms=`, `None` turns the check off). Receive time never goes back, so one far-future timestamp used to pin every later event to it.
- `RawWriter.close()` after a failed write now releases its locks and raises `ValueError`, because events buffered since the last good flush were not written. Leaving a `with` block on another exception does not hide that exception.
- An unreadable `state/flushed.json` is reported (`RawWriter.recovery.marker_error` and a log warning) instead of being treated as absent without a word. `check_marker()` reports what is wrong with a marker file.
- `iter_events(..., state_dir=...)` reads open `.jsonl.part` files only up to the flush marker. `rawseal cat` does this by default with `<store>/state` (`--state-dir`); `--include-unflushed` reads every complete line, as before.
- Zstandard windows are limited to 128 MiB on both sides: `seal --window-log` takes 10 to 27, and readers refuse frames that need a larger window. Files sealed by earlier versions with a custom `window_log` above 27 need `zstd -d --long=N` or `rawseal.zst.decompressor(max_window_size=...)`.
- On macOS, syncs use `F_FULLFSYNC`, falling back to `fsync` where the file system refuses it.
- `TailReader` is documented as one instance per thread.
- The hour part file `HH.jsonl.part` is opened with `O_NOFOLLOW`, so the writer no longer follows a symlink planted at its path.
- `parse_time_ms` accepts only ASCII digits for millisecond timestamps, so `"1_000"`, `"+5"` and other Unicode digits are refused. ISO times and day and hour names are computed with integer arithmetic, so far-future values keep millisecond precision.
- The sealer takes the raw byte count from the open file it compresses instead of from the path.
- `oldest_pending_age_ms` picks the oldest pending hour by UTC day and hour.
- The package ships a `py.typed` marker, so type checkers use rawseal's inline annotations.
- Removed the unused private `_first_last` sealer helper.
- Docs and tests: the README shows the per-day publication lock file name, SECURITY.md names the supported series and links private reporting, the macOS CI job runs on an Intel runner, and new tests cover record boundaries across chunked reads, tail polling, seal lock contention and invalid `cat` arguments.
- Project files: issue forms, a pull request template, a governance document, a current status section in the roadmap, a pinned PyPI publish action, a weekly Dependabot check for GitHub Actions and a CONTRIBUTORS.md file.
- `verify --expect-low-volume YYYY-MM-DD` (repeatable, used with `--min-volume-ratio`) marks a day known to be quiet, such as a holiday or a short trading session. That day is not compared, and it is left out of other days' baselines, which reach further back for ordinary days. `verify_volume()` takes the same list as `expected_low_days`. Suggested by a reader of the launch article.
- A second `RawWriter` on the same raw directory is now refused even when it uses a different state directory. Before, only the state directory was locked, so two writers could share one raw directory and the second could cut the first writer's open part files and reuse its sequence numbers. The raw directory now has its own lock file, `.writer.lock`.
- `seal_pending` now redoes a sealed hour whose `.jsonl.zst` is damaged when the closed `.jsonl` copy is still there and matches the content hash in `seal.json`. Before, it reported the two files as different and kept both, so the hour never got a good sealed copy.
- `verify --min-volume-ratio`: baseline days on which a stream had 0 lines are left out of its median, so a run of empty days no longer turns the check off for that stream. A baseline manifest that cannot be read is now reported instead of being skipped quietly. A stream with no earlier lines is not compared, as before, and this is now documented.
- `verify --min-volume-ratio` reads each baseline manifest once per run instead of once per checked day; checking 1,000 days drops from seconds to well under a second. `verify_volume()` takes optional `days` and `cache` arguments for the same speed-up.

## 0.2.0 (2026-12-16)

- `rawseal verify --min-volume-ratio R [--baseline-days N]` reports a day as incomplete when a stream has fewer than `R` times its median line count over the previous `N` manifest days (default 7). This catches a day with no sequence gaps that is still much thinner than usual. Off by default; also available as `verify_volume()`. Suggested by a reader of the launch article.

## 0.1.1 (2026-12-15)

Documentation release. Apart from one help text, the code is unchanged from 0.1.0.

- The README opens with what `rawseal` is for and what `rawseal verify` prints when a sealed file was changed.
- `tail --limit` is documented as reading from the start of the store, in the README and in `rawseal tail --help` (thanks to @dhruvmankame).
- README links are absolute, so they work on PyPI, and the package metadata now lists the repository, issues and changelog.
- The README has new Related tools and Contributing sections.

## 0.1.0 (2026-12-07)

- Added a single-host JSON Lines writer with durable sequence allocation, flush tracking, and restart recovery.
- Added verified Zstandard sealing and hash-chained daily manifests with coverage checks.
- Added ordered replay and live tailing, a command-line interface, and an offline synthetic demo.
