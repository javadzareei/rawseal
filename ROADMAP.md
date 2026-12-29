# rawseal roadmap

The 0.x releases (current: `0.7.1`) focus on the single-host append-only raw event store, crash-safe writer, verify-by-decompression zstd sealer, bounded-memory readers, hash-chained daily manifests, and CLI.

<!-- status:start -->
## Current status

Last reviewed: 2026-12-29. This section lists the open issues and pull requests on that date, so you can see what is known, what is being worked on and where help is welcome. The issue tracker is always more current: [open issues](https://github.com/javadzareei/rawseal/issues), [good first issues](https://github.com/javadzareei/rawseal/issues?q=is%3Aopen+is%3Aissue+label%3A%22good+first+issue%22), [help wanted](https://github.com/javadzareei/rawseal/issues?q=is%3Aopen+is%3Aissue+label%3A%22help+wanted%22).

### Good first issues

Small, self-contained tasks with acceptance criteria, suitable for a first contribution.

- [#2](https://github.com/javadzareei/rawseal/issues/2) Run the offline demo against an installed wheel
- [#3](https://github.com/javadzareei/rawseal/issues/3) Expose configurable Zstandard frame-window limits
- [#4](https://github.com/javadzareei/rawseal/issues/4) Test archive handoff as an unprivileged user (help wanted)
- [#22](https://github.com/javadzareei/rawseal/issues/22) rawseal status command

### Help wanted

Larger tasks where outside help is especially welcome.

- [#21](https://github.com/javadzareei/rawseal/issues/21) Use compression.zstd from the standard library on Python 3.14+
- [#25](https://github.com/javadzareei/rawseal/issues/25) Configurable auto-flush policy
- [#106](https://github.com/javadzareei/rawseal/issues/106) A small second checker, written only from the format description

### Other planned improvements

Accepted ideas and maintenance work that is not scheduled yet.

- [#24](https://github.com/javadzareei/rawseal/issues/24) Fault-injection test harness
- [#105](https://github.com/javadzareei/rawseal/issues/105) Describe the store format, so that other programs can read and check it (documentation)
- [#117](https://github.com/javadzareei/rawseal/issues/117) Volume check per instrument: one silent contract in a full file goes unnoticed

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
