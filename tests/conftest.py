from __future__ import annotations

import pytest

import screener_bot.turso as turso


@pytest.fixture(autouse=True)
def _no_turso_env(monkeypatch) -> None:
    """Keep tests offline: never let ambient Turso credentials reach a store."""
    monkeypatch.delenv("TURSO_DATABASE_URL", raising=False)
    monkeypatch.delenv("TURSO_AUTH_TOKEN", raising=False)
    # turso._env_value falls back to reading ./.env — block that too.
    monkeypatch.setattr(turso, "_load_env_file", lambda *a, **k: {})
