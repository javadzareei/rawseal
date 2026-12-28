# Security Policy

## Supported versions

Security fixes are provided for the latest `0.6.x` release. Older releases do not get fixes; upgrade with
`pip install -U rawseal`.

## Reporting a vulnerability

If you discover a security vulnerability in `rawseal`, please report it privately through the repository's
[private vulnerability reporting form](https://github.com/javadzareei/rawseal/security/advisories/new) rather than
opening a public issue.

Please include:
- A clear description of the issue and affected component.
- Steps to reproduce or a minimal proof of concept.
- Any suggested fix or mitigation.

## Security model and boundaries

The whole local store tree is trusted. Use administrator- or archive-controlled roots and trusted
writers, sealers, and readers. File digests depend on a trusted manifest or externally pinned digest.

- **Single-host local archive**: `rawseal` does not open network sockets or make outbound network requests.
- **Path validation and confinement**: `validate_stream()` (`[a-z0-9_-]{1,64}`), `validate_key()` (`[A-Za-z0-9._:@+-]{1,128}`, rejecting `.` and `..`), strict calendar `YYYY-MM-DD` validation, `RawFileId.__post_init__()`, and path confinement in `verify_entries()` / `verify_files()` prevent directory traversal and external symlink escapes.
- **Immutability and ownership handoff**: sealed `.jsonl.zst`, `.seal.json`, and manifest files are written with mode `0444`. `lock_files()` opens files and parent directories with `O_NOFOLLOW` and rejects symlinks; when configured with `Ownership` (`--owner-user` / `--owner-group`), it transfers ownership to a dedicated archive user and sets the sticky bit (`01775`) on stream, key, and day directories. Preventing rename or removal also requires protecting
the raw root and its parents from the writer.
- **Instance locks**: `single_instance()` opens lock files (`raw/.sealer.lock`, `raw/.writer.lock`, `raw/.<day>.publication.lock`, `state/writer.lock`, `manifests/.manifest.lock`) with `O_NOFOLLOW` and requires a regular file, so a symlinked lock path is refused instead of having its target truncated.
- **Decompression memory limits**: Releases up to `0.2.0` use a default decompressor that allows large frames. Since `0.3.0` (see [CHANGELOG.md](CHANGELOG.md)), readers refuse frames that need more than a 128 MiB window (`rawseal.zst.MAX_WINDOW_SIZE`), but the high-level reader, sealer, manifest, and CLI interfaces do not let callers choose a different limit (see [ROADMAP.md](ROADMAP.md)). Do not decompress untrusted `.jsonl.zst` files from unknown sources without running inside an isolated, memory-limited environment (or pre-validating frames directly with `rawseal.zst.decompressor(max_window_size=...)`).
- **Tamper detection**: daily manifests store SHA-256 digests of every sealed file and sidecar, cross-check `seal.json` against decompressed content, and chain each day to the previous manifest's SHA-256 (detecting edits and prefix truncation). Run `rawseal verify` to detect post-seal corruption or chain edits.
