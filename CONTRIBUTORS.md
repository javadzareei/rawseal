# Contributors

Thank you to everyone who has helped build rawseal.

This list comes from the repository's public history and is refreshed before each release.
Code is only one way to contribute: bug reports, reviews, tests, documentation and helpful
discussion all count. [GOVERNANCE.md](GOVERNANCE.md#recognition) explains how contributions are
recognized. People appear in the order of their first contribution. If you would like to be left out
or listed differently, open an issue or say so in a pull request.

Maintainer: [@javadzareei](https://github.com/javadzareei)

## Pull requests

- [@dhruvmankame](https://github.com/dhruvmankame)
  - [#6](https://github.com/javadzareei/rawseal/pull/6) docs: clarify that tail --limit reads from the start
- [@AndresBarriosProgramacion26](https://github.com/AndresBarriosProgramacion26)
  - [#32](https://github.com/javadzareei/rawseal/pull/32) build: ship the PEP 561 typing marker
  - [#122](https://github.com/javadzareei/rawseal/pull/122) fix: refuse symlinks when hashing and validate seq\_hwm digits
- [@LetMeSleep8h](https://github.com/LetMeSleep8h)
  - [#33](https://github.com/javadzareei/rawseal/pull/33) Take the raw byte count from the open file when sealing
  - [#34](https://github.com/javadzareei/rawseal/pull/34) Report the record limit separately from decompression errors
- [@Kadafimuamar](https://github.com/Kadafimuamar)
  - [#35](https://github.com/javadzareei/rawseal/pull/35) Reject non-ASCII-digit timestamps and parse times with integer arithmetic
- [@bytevion-com](https://github.com/bytevion-com)
  - [#36](https://github.com/javadzareei/rawseal/pull/36) Test record boundaries and size limits across chunked reads
- [@atharvahowale](https://github.com/atharvahowale)
  - [#41](https://github.com/javadzareei/rawseal/pull/41) Correct daily publication lock filename in README
- [@kevinandreasaputra](https://github.com/kevinandreasaputra)
  - [#42](https://github.com/javadzareei/rawseal/pull/42) fix: open hour part files with O\_NOFOLLOW
- [@mahdi-taghi](https://github.com/mahdi-taghi)
  - [#61](https://github.com/javadzareei/rawseal/pull/61) Select the oldest pending hour by day and hour
  - [#64](https://github.com/javadzareei/rawseal/pull/64) Remove the unused sealer line scanner
  - [#65](https://github.com/javadzareei/rawseal/pull/65) Reject mismatched sequence allocations with optimizations enabled
  - [#66](https://github.com/javadzareei/rawseal/pull/66) Cover tail polling, seal lock contention and invalid cat arguments
- [@gardemia-desing](https://github.com/gardemia-desing)
  - [#59](https://github.com/javadzareei/rawseal/pull/59) Report damaged archive lines without a traceback in cat
- [@limeefun](https://github.com/limeefun)
  - [#70](https://github.com/javadzareei/rawseal/pull/70) Report CLI filesystem errors and reject zero poll intervals
- [@RamiNoodle733](https://github.com/RamiNoodle733)
  - [#71](https://github.com/javadzareei/rawseal/pull/71) Reject compression levels that zstd would silently clamp
- [@M4aXim](https://github.com/M4aXim)
  - [#30](https://github.com/javadzareei/rawseal/pull/30) Count blank lines in open part files
- [@mdabydeen](https://github.com/mdabydeen)
  - [#86](https://github.com/javadzareei/rawseal/pull/86) Report damaged hour files and records without tracebacks
  - [#73](https://github.com/javadzareei/rawseal/pull/73) Remove stale manifest temp files before publishing
  - [#114](https://github.com/javadzareei/rawseal/pull/114) Report events outside the day in one manifest problem line per file
- [@kukirin-ui](https://github.com/kukirin-ui)
  - [#78](https://github.com/javadzareei/rawseal/pull/78) ci: move GitHub Actions off deprecated Node.js 20
- [@feige7007](https://github.com/feige7007)
  - [#83](https://github.com/javadzareei/rawseal/pull/83) fix: skip empty-day manifests in continuity checks
- [@KaranDev316](https://github.com/KaranDev316)
  - [#113](https://github.com/javadzareei/rawseal/pull/113) Test the limits and defaults of the volume and file checks
- [@BlackYuriJDU](https://github.com/BlackYuriJDU)
  - [#118](https://github.com/javadzareei/rawseal/pull/118) Open instance lock files without following symlinks, and sync the pid
