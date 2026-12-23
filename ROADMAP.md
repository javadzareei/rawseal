# rawseal roadmap

The 0.x releases (current: `0.5.0`) focus on the single-host append-only raw event store, crash-safe writer, verify-by-decompression zstd sealer, bounded-memory readers, hash-chained daily manifests, and CLI.

<!-- status:start -->
## Current status

Last reviewed: 2026-12-23. This section lists the open issues and pull requests on that date, so you can see what is known, what is being worked on and where help is welcome. The issue tracker is always more current: [open issues](https://github.com/javadzareei/rawseal/issues), [good first issues](https://github.com/javadzareei/rawseal/issues?q=is%3Aopen+is%3Aissue+label%3A%22good+first+issue%22), [help wanted](https://github.com/javadzareei/rawseal/issues?q=is%3Aopen+is%3Aissue+label%3A%22help+wanted%22).

### In progress

Pull requests under review or being revised:

- [#83](https://github.com/javadzareei/rawseal/pull/83) fix: skip empty-day manifests in continuity checks
- [#91](https://github.com/javadzareei/rawseal/pull/91) Bump the github-actions group with 2 updates

### Known problems

Confirmed bugs. A fix is welcome for any of them; comment on the issue first so two people do not do the same work.

- [#15](https://github.com/javadzareei/rawseal/issues/15) Instance lock pid is written in place without fsync (good first issue)
- [#82](https://github.com/javadzareei/rawseal/issues/82) A manifest for an empty day hides missing events at the start of the next day (help wanted, good first issue) - pull request #83 open

### Security hardening

Non-sensitive hardening. To report a vulnerability, use private reporting as described in SECURITY.md, never a public issue.

- [#50](https://github.com/javadzareei/rawseal/issues/50) Instance lock files follow symlinks and are truncated

### Good first issues

Small, self-contained tasks with acceptance criteria, suitable for a first contribution.

- [#2](https://github.com/javadzareei/rawseal/issues/2) Run the offline demo against an installed wheel
- [#3](https://github.com/javadzareei/rawseal/issues/3) Expose configurable Zstandard frame-window limits
- [#4](https://github.com/javadzareei/rawseal/issues/4) Test archive handoff as an unprivileged user (help wanted)
- [#14](https://github.com/javadzareei/rawseal/issues/14) One manifest problem line per out-of-day event
- [#22](https://github.com/javadzareei/rawseal/issues/22) rawseal status command

### Help wanted

Larger tasks where outside help is especially welcome.

- [#21](https://github.com/javadzareei/rawseal/issues/21) Use compression.zstd from the standard library on Python 3.14+
- [#23](https://github.com/javadzareei/rawseal/issues/23) Check state files in rawseal verify
- [#24](https://github.com/javadzareei/rawseal/issues/24) Fault-injection test harness
- [#25](https://github.com/javadzareei/rawseal/issues/25) Configurable auto-flush policy
- [#51](https://github.com/javadzareei/rawseal/issues/51) Store scans parse every file name, so large stores make start-up and seal passes slow (performance)

### Other planned improvements

Accepted ideas and maintenance work that is not scheduled yet.

- [#13](https://github.com/javadzareei/rawseal/issues/13) split_record_chunk copies a long pending line on every chunk

<!-- status:end -->

## Possible future extensions (out of scope for 0.1.0)

1. **Off-host dual-archive replication and verification**
   - Incremental push of sealed hours and daily manifests to remote object storage or a secondary host using immutable transfers and content-download verification before recording a day as durably backed up.
2. **Restricted SSH forced-command gate and pull/restore client**
   - Parameterized server-side forced-command handler allowing read-only fetch of sealed files/manifests and verified restore uploads, paired with a standard-library SSH client.
3. **Declarative disk-pressure cleanup ladder and proof-of-archive retention**
   - Configurable disk-usage thresholds with hysteresis and pluggable cleanup stages that refuse to prune local sealed data unless independent backup verification has succeeded.
4. **Generic replay-diff and rebuild verification helpers**
   - Storage-agnostic helpers for comparing live-processed outputs against deterministic replays built from verified manifests, plus lineage tracking.
5. **Sub-millisecond timestamp precision**
   - Optional nanosecond receive timestamps (`t_ns`) for high-rate telemetry or financial feeds where hundreds of events share the same millisecond.
6. **Optional binary / columnar framing**
   - Pluggable framing (such as length-prefixed binary or Arrow IPC / Parquet) for high-throughput binary feeds where base64-in-JSON overhead is undesirable.
7. **Calendar-aware daily manifest volume statistics**
   - Allow manifests to compute rate metrics over active session windows rather than a fixed 86,400-second day for feeds with scheduled off-hours or weekends.

## Good first issues

### Test archive handoff as an unprivileged user

Set up separate writer and archive accounts in a POSIX integration test.
Verify the resulting owner, group, and access to sealed files and their parent directories.

### Expose configurable Zstandard frame-window limits

Pass a caller-selected frame-window limit through the public reading and verification interfaces.
Test a permitted frame and an oversized frame with a clear refusal message.

### Run the offline demo against an installed wheel

Install the built wheel in a clean environment and run the synthetic recording and replay examples from outside the source tree.
Check that the installed CLI can seal the recorded events and verify the resulting manifest.
