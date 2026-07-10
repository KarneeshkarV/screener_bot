from __future__ import annotations

import logging

from screener_bot import state_store


class _FakeRows:
    def __init__(self, rows):
        self.rows = rows


class _FakeClient:
    """In-memory stand-in for the libSQL client used by state_store."""

    def __init__(self) -> None:
        self.data: dict[str, str] = {}
        self.statements: list[str] = []
        self.closed = False

    def execute(self, stmt: str, args=None):
        self.statements.append(stmt)
        if "CREATE TABLE" in stmt:
            return _FakeRows([])
        if stmt.strip().startswith("SELECT value"):
            key = args[0]
            if key in self.data:
                return _FakeRows([(self.data[key],)])
            return _FakeRows([])
        if stmt.strip().startswith("INSERT"):
            key, value, _updated_at = args
            self.data[key] = value
            return _FakeRows([])
        raise AssertionError(f"unexpected statement: {stmt}")

    def close(self) -> None:
        self.closed = True


class _BrokenClient:
    def __init__(self) -> None:
        self.closed = False

    def execute(self, stmt: str, args=None):
        raise RuntimeError("turso down")

    def close(self) -> None:
        self.closed = True


def test_load_returns_none_when_turso_unconfigured(monkeypatch) -> None:
    monkeypatch.setattr(state_store, "connect", lambda: None)
    assert state_store.load("alert_state") is None


def test_save_is_noop_when_turso_unconfigured(monkeypatch) -> None:
    monkeypatch.setattr(state_store, "connect", lambda: None)
    state_store.save("alert_state", "{}")  # must not raise


def test_save_then_load_roundtrip(monkeypatch) -> None:
    fake = _FakeClient()
    monkeypatch.setattr(state_store, "connect", lambda: fake)
    state_store.save("alert_state", '{"AAPL": {}}')
    assert state_store.load("alert_state") == '{"AAPL": {}}'
    assert fake.closed is True


def test_save_overwrites_existing_key(monkeypatch) -> None:
    fake = _FakeClient()
    monkeypatch.setattr(state_store, "connect", lambda: fake)
    state_store.save("k", "one")
    state_store.save("k", "two")
    assert state_store.load("k") == "two"


def test_load_returns_none_for_missing_key(monkeypatch) -> None:
    fake = _FakeClient()
    monkeypatch.setattr(state_store, "connect", lambda: fake)
    assert state_store.load("missing") is None


def test_table_created_before_use(monkeypatch) -> None:
    fake = _FakeClient()
    monkeypatch.setattr(state_store, "connect", lambda: fake)
    state_store.load("k")
    assert any("CREATE TABLE IF NOT EXISTS bot_state" in s for s in fake.statements)


def test_load_error_returns_none_and_logs(monkeypatch, caplog) -> None:
    broken = _BrokenClient()
    monkeypatch.setattr(state_store, "connect", lambda: broken)
    with caplog.at_level(logging.WARNING):
        assert state_store.load("alert_state") is None
    assert broken.closed is True
    assert any("could not load state" in r.getMessage() for r in caplog.records)


def test_save_error_is_swallowed_and_logs(monkeypatch, caplog) -> None:
    broken = _BrokenClient()
    monkeypatch.setattr(state_store, "connect", lambda: broken)
    with caplog.at_level(logging.WARNING):
        state_store.save("alert_state", "{}")  # must not raise
    assert broken.closed is True
    assert any("could not save state" in r.getMessage() for r in caplog.records)


def test_close_failure_is_swallowed(monkeypatch) -> None:
    class _BadClose(_FakeClient):
        def close(self) -> None:
            raise RuntimeError("close failed")

    fake = _BadClose()
    monkeypatch.setattr(state_store, "connect", lambda: fake)
    state_store.save("k", "v")
    assert state_store.load("k") == "v"


def test_connect_delegates_to_portfolio_store(monkeypatch) -> None:
    sentinel = object()
    monkeypatch.setattr(state_store.portfolio_store, "connect", lambda: sentinel)
    assert state_store.connect() is sentinel
