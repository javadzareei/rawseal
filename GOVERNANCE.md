# Governance

`rawseal` is a personal open-source project. It is not run by a company,
foundation or other organization. This document says who decides what, and
how changes and releases happen.

## Roles

**Maintainer.** The project has one maintainer,
[@javadzareei](https://github.com/javadzareei), who owns the repository.

**Contributors.** Anyone who reports an issue, comments on one, reviews a pull
request or sends one is a contributor. No permission is needed to take part.

## Maintainer responsibilities

The maintainer:

- reviews pull requests and decides whether to merge them;
- triages issues, and labels work that is open to contributors with
  `good first issue` or `help wanted`;
- keeps CI on `main` passing;
- handles vulnerability reports privately, as described in
  [SECURITY.md](SECURITY.md);
- enforces the [Code of Conduct](CODE_OF_CONDUCT.md);
- publishes releases.

## How decisions are made

The maintainer makes the final decision on every change. Discussion happens in
public, in issues and pull request reviews, except for vulnerability reports,
which stay private until a fix is released.

Small fixes, tests and documentation changes can go straight to a pull
request. Please open an issue first, and wait for the maintainer's view,
before you work on a change that:

- adds a runtime dependency;
- changes public behaviour: an API, a command-line flag or exit code, or a file
  or record format;
- changes the security model described in [SECURITY.md](SECURITY.md).

## How a pull request is accepted

A pull request from a contributor is merged when:

- CI passes: lint, tests and the commit-hygiene check;
- it follows [CONTRIBUTING.md](CONTRIBUTING.md), including tests for new
  behaviour and bug fixes;
- the maintainer has reviewed and approved it.

You may mention AI help in plain words in the pull request description. The
commit-hygiene check rejects AI co-author trailers, AI session or task links
and "Generated with" footers in commit messages and pull request descriptions,
so leave those out.

## Releases

Only the maintainer publishes releases. A release goes like this:

1. The maintainer adds the "Changelog line" of every pull request merged
   since the last tag (listed by `git log --merges --first-parent <last tag>..HEAD`)
   under `Unreleased` in [CHANGELOG.md](CHANGELOG.md).
2. A pull request sets the new version and moves the `Unreleased` entries
   under that version, and refreshes [CONTRIBUTORS.md](CONTRIBUTORS.md).
3. It is merged once CI passes. Before the tag is created, all of this holds:
   - the release commit is on `main` and every CI job on it is green;
   - no open bug that loses data or gives wrong results is new since the last
     release, and the ones that remain are named in the release notes;
   - no dependency has a known vulnerability (Dependabot alerts, `pip-audit`);
   - the version number is the same everywhere it is written, and the
     changelog says what a user has to change when upgrading;
   - the built wheel installs in a clean environment and over the previous
     release, and the README quickstart works with it.
4. The maintainer pushes a `vX.Y.Z` tag. The `Release` workflow
   (`.github/workflows/release.yml`) stops unless the tagged commit is on
   `main`, lints, tests and builds the package, and stops if the tag does not
   match the version. The upload to PyPI then waits until the maintainer
   approves it in the `pypi` environment. It uses Trusted Publishing, so no
   PyPI token is stored in this repository. Starting the workflow by hand on
   `main` rehearses all of this without uploading anything.
5. The maintainer publishes a GitHub release for the tag with GitHub's
   generated release notes, which name the author of every pull request merged
   since the last release and list first-time contributors.

## Recognition

Every contribution counts, not only code: bug reports, reviews, tests,
documentation and helpful discussion.

- [CONTRIBUTORS.md](CONTRIBUTORS.md) lists everyone whose pull request has been
  merged, and everyone who has reported an issue or reviewed a pull request,
  with links to their work. It is generated from the repository's public
  history and refreshed before each release.
- Release notes name the author of every pull request in that release.
- Contributors who come back regularly may be invited to review related pull
  requests or to give early feedback on proposals. Repository permissions
  (such as triage or write access) are granted only by the maintainer, case by
  case, and are never automatic.
- Recognition uses only public GitHub usernames and links. To be left out of
  CONTRIBUTORS.md, or listed differently, open an issue or say so in a pull
  request.

## Security

Report vulnerabilities privately through the repository's **Security** tab
("Report a vulnerability"), not in a public issue. [SECURITY.md](SECURITY.md)
describes the security model and the reporting process.

## Changes to this document

This document changes through pull requests that the maintainer approves.
