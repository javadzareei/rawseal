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
- [@LetMeSleep8h](https://github.com/LetMeSleep8h)
  - [#33](https://github.com/javadzareei/rawseal/pull/33) Take the raw byte count from the open file when sealing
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
