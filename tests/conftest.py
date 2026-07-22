from __future__ import annotations

import pytest

import screener_bot.portfolio_store as portfolio_store


@pytest.fixture(autouse=True)
def _no_turso_env(monkeypatch) -> None:
    """Keep tests offline: never let ambient Turso credentials reach a store."""
    monkeypatch.delenv("TURSO_DATABASE_URL", raising=False)
    monkeypatch.delenv("TURSO_AUTH_TOKEN", raising=False)
    # portfolio_store._env_value falls back to reading ./.env — block that too.
    monkeypatch.setattr(portfolio_store, "_load_env_file", lambda *a, **k: {})
