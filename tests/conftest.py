"""Shared pytest fixtures for rawseal tests."""

from __future__ import annotations

import pytest

from rawseal.timeutil import FakeClock, day_start_ms

T0 = day_start_ms("2026-01-15")


@pytest.fixture
def clock() -> FakeClock:
    """Return a deterministic clock starting at 2026-01-15T00:00:00Z."""
    return FakeClock(T0)
