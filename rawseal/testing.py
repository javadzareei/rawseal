"""Named fault-injection points for tests of the write path.

Test code registers an action at a named point with :func:`inject`; the production
code calls :func:`fire` when it reaches that point. With no hooks registered,
``fire`` returns immediately and no code path changes behaviour — the calls are
one dict lookup. Faults are for tests only: nothing here is a supported runtime
feature, and the public CLI never registers a hook.

Injection points (add new ones only with a test that pins them, see
``tests/test_injection_points.py`` and the "Fault injection" section of
``docs/DESIGN.md``):

``writer.before_fsync``
    In ``writer._write_locked`` after the bytes of a flush are written to an hour
    file but before ``full_fsync``. A raising action models a power cut between
    the write and the sync: the lines are on disk, but the flush never confirmed
    them, so recovery must treat them as past the flush horizon.

``seal.after_compress``
    In ``sealer.seal_file`` after the compressed temporary archive is written and
    synced but before it is verified. A truncating action models an archive cut
    short in the middle of sealing; the sealer's own verification must refuse it.

``seal.before_rename``
    In ``sealer.seal_file`` immediately before the verified archive is renamed
    over its final name. A raising action models a crash before publication; the
    closed hour file must stay untouched and a following seal pass must succeed.

``atomic_write.before_replace``
    In ``fsutil.atomic_write_bytes`` after the temporary file is synced but
    before it is renamed (or hard-linked) over the target. A raising action
    models a crash before a manifest, digest or seal.json is published; the
    previous state must stay intact and a following run must start clean.
"""

from __future__ import annotations

import contextlib
import os
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

_HOOKS: dict[str, list[Callable[..., None]]] = {}


def fire(point: str, **context: Any) -> None:
    """Run every action registered at ``point``. A no-op when none are."""
    for hook in _HOOKS.get(point, ()):
        hook(**context)


@contextlib.contextmanager
def inject(point: str, action: Callable[..., None]) -> Iterator[None]:
    """Register ``action`` at ``point`` for the duration of the ``with`` block."""
    _HOOKS.setdefault(point, []).append(action)
    try:
        yield
    finally:
        hooks = _HOOKS[point]
        hooks.remove(action)
        if not hooks:
            del _HOOKS[point]


def fail(message: str) -> Callable[..., None]:
    """Return an action that raises ``OSError`` with ``message`` (a simulated crash)."""

    def action(**_context: Any) -> None:
        raise OSError(message)

    return action


def truncate(relative: int | None = None, fraction: float = 0.5) -> Callable[..., None]:
    """Return an action that cuts the touched file short.

    With ``relative`` the file is truncated to ``relative`` bytes before its end
    (``0`` empties it); otherwise it keeps ``fraction`` of its current size. The
    ``path`` of the injection point's context names the file to cut.
    """

    def action(**context: Any) -> None:
        path = context.get("path") or context.get("tmp") or context.get("sealed")
        if path is None:
            raise KeyError("no file named in the injection context: expected path, tmp or sealed")
        target = Path(path)
        size = target.stat().st_size
        keep = size - relative if relative is not None else int(size * fraction)
        os.truncate(target, max(keep, 0))

    return action
