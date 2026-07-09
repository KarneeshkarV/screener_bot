from __future__ import annotations

import pytest


@pytest.fixture(autouse=True)
def _no_turso_env(monkeypatch) -> None:
    """Keep tests offline: never let ambient Turso credentials reach a store."""
    monkeypatch.delenv("TURSO_DATABASE_URL", raising=False)
    monkeypatch.delenv("TURSO_AUTH_TOKEN", raising=False)
