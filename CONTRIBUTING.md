# Contributing to rawseal

Thank you for your interest in contributing to `rawseal`.

## Development setup

`rawseal` targets Python 3.11+ on POSIX systems (Linux and macOS).

```bash
python -m pip install -e ".[dev]"
```

Run linting and the full test suite before opening a pull request:

```bash
ruff check .
python -m pytest -q
```

## Coding standards

- **English only**: all code, docstrings, comments, tests, documentation, and commit messages must be in English.
- **Minimal dependencies**: `zstandard` is the only runtime dependency; keep everything else in the Python standard library.
- **Type hints and docstrings**: every public function, method, and class should carry Python 3.11+ type annotations and a concise docstring.
- **Durability first**: filesystem mutations that affect archive invariants must preserve crash safety (`fsync`, atomic `os.replace`, and directory `fsync`).
- **Offline tests**: tests must not depend on network access or external services. Use `FakeClock` and `tmp_path` for deterministic, fast tests.
- **No private or provider-specific material**: keep all examples and fixtures completely synthetic.

## Pull requests

1. Keep changes focused and well-scoped.
2. Add unit and regression tests for every bug fix or new feature.
3. Update `README.md` or `docs/DESIGN.md` when behavior, CLI flags, or file formats change.
4. Ensure `ruff check .`, `python -m pytest -q`, and the README quickstart all pass cleanly.
