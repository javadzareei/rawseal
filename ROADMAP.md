# rawseal roadmap

Version `0.1.0` focuses on the single-host append-only raw event store, crash-safe writer, verify-by-decompression zstd sealer, bounded-memory readers, hash-chained daily manifests, and CLI.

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
