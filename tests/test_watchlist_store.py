from __future__ import annotations

import json
import logging

from screener_bot import watchlist_store
from screener_bot.watchlist_store import WatchlistStore


class _FakeRows:
    def __init__(self, rows):
        self.rows = rows


class _FakeClient:
    """In-memory stand-in for the libSQL client used by watchlist_store."""

    def __init__(self) -> None:
        # ordered list of (symbol, market)
        self.data: list[tuple[str, str]] = []
        self.statements: list[str] = []
        self.closed = False

    def execute(self, stmt: str, args=None):
        self.statements.append(stmt)
        squished = " ".join(stmt.split())
        if squished.startswith("CREATE TABLE"):
            return _FakeRows([])
        if squished.startswith("SELECT symbol, market"):
            return _FakeRows(list(self.data))
        if squished.startswith("DELETE FROM"):
            self.data.clear()
            return _FakeRows([])
        if squished.startswith("INSERT INTO"):
            symbol, market, _created = args
            self.data.append((symbol, market))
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


# --- JSON fallback (Turso unconfigured) -------------------------------------


def test_add_and_list_via_json_fallback(tmp_path) -> None:
    store = WatchlistStore(state_path=tmp_path / "wl.json")
    assert store.list_entries() == []
    assert store.add("AAPL", "us") is True
    assert store.add("NSE:TCS", "india") is True
    assert store.list_entries() == [
        {"symbol": "AAPL", "market": "us"},
        {"symbol": "NSE:TCS", "market": "india"},
    ]


def test_add_dedupes(tmp_path) -> None:
    store = WatchlistStore(state_path=tmp_path / "wl.json")
    assert store.add("AAPL", "us") is True
    assert store.add("AAPL", "us") is False
    assert store.list_entries() == [{"symbol": "AAPL", "market": "us"}]


def test_remove_reports_presence(tmp_path) -> None:
    store = WatchlistStore(state_path=tmp_path / "wl.json")
    store.add("AAPL", "us")
    assert store.remove("AAPL") is True
    assert store.remove("AAPL") is False
    assert store.list_entries() == []


def test_json_survives_new_instance(tmp_path) -> None:
    path = tmp_path / "wl.json"
    WatchlistStore(state_path=path).add("AAPL", "us")
    assert WatchlistStore(state_path=path).list_entries() == [
        {"symbol": "AAPL", "market": "us"}
    ]


def test_coerce_ignores_malformed_json(tmp_path) -> None:
    path = tmp_path / "wl.json"
    path.write_text(
        json.dumps(
            [
                {"symbol": "AAPL", "market": "us"},
                {"symbol": "", "market": "us"},  # empty symbol dropped
                {"market": "us"},  # missing symbol dropped
                "not a dict",  # dropped
            ]
        )
    )
    assert WatchlistStore(state_path=path).list_entries() == [
        {"symbol": "AAPL", "market": "us"}
    ]


def test_non_list_json_is_treated_as_empty(tmp_path) -> None:
    path = tmp_path / "wl.json"
    path.write_text(json.dumps({"AAPL": "us"}))
    assert WatchlistStore(state_path=path).list_entries() == []


def test_save_oserror_is_swallowed(tmp_path) -> None:
    blocker = tmp_path / "blocker"
    blocker.write_text("not a directory")
    path = blocker / "wl.json"  # parent is a file -> mkdir/open raise OSError
    store = WatchlistStore(state_path=path)
    assert store.add("AAPL", "us") is True  # persistence failure must not raise


# --- Turso preferred, with mirror to both -----------------------------------


def test_load_prefers_turso(tmp_path, monkeypatch) -> None:
    path = tmp_path / "wl.json"
    path.write_text(json.dumps([{"symbol": "LOCAL", "market": "us"}]))
    fake = _FakeClient()
    fake.data.append(("TURSO", "india"))
    monkeypatch.setattr(watchlist_store, "connect", lambda: fake)
    store = WatchlistStore(state_path=path)
    assert store.list_entries() == [{"symbol": "TURSO", "market": "india"}]


def test_save_mirrors_to_turso_and_file(tmp_path, monkeypatch) -> None:
    fake = _FakeClient()
    monkeypatch.setattr(watchlist_store, "connect", lambda: fake)
    path = tmp_path / "wl.json"
    store = WatchlistStore(state_path=path)
    store.add("AAPL", "us")
    # Mirrored to Turso...
    assert fake.data == [("AAPL", "us")]
    assert fake.closed is True
    # ...and to the local file.
    assert json.loads(path.read_text()) == [{"symbol": "AAPL", "market": "us"}]


def test_save_replaces_turso_contents(tmp_path, monkeypatch) -> None:
    fake = _FakeClient()
    monkeypatch.setattr(watchlist_store, "connect", lambda: fake)
    store = WatchlistStore(state_path=tmp_path / "wl.json")
    store.add("AAPL", "us")
    store.add("TSLA", "us")
    store.remove("AAPL")
    assert fake.data == [("TSLA", "us")]


def test_turso_load_error_falls_back_to_file(tmp_path, monkeypatch, caplog) -> None:
    path = tmp_path / "wl.json"
    path.write_text(json.dumps([{"symbol": "LOCAL", "market": "us"}]))
    broken = _BrokenClient()
    monkeypatch.setattr(watchlist_store, "connect", lambda: broken)
    with caplog.at_level(logging.WARNING):
        entries = WatchlistStore(state_path=path).list_entries()
    assert entries == [{"symbol": "LOCAL", "market": "us"}]
    assert broken.closed is True
    assert any("could not load watchlist" in r.getMessage() for r in caplog.records)


def test_turso_save_error_is_swallowed(tmp_path, monkeypatch, caplog) -> None:
    broken = _BrokenClient()
    monkeypatch.setattr(watchlist_store, "connect", lambda: broken)
    path = tmp_path / "wl.json"
    store = WatchlistStore(state_path=path)
    with caplog.at_level(logging.WARNING):
        assert store.add("AAPL", "us") is True  # must not raise
    assert broken.closed is True
    # Local file mirror still written despite the Turso failure.
    assert json.loads(path.read_text()) == [{"symbol": "AAPL", "market": "us"}]
    assert any("could not save watchlist" in r.getMessage() for r in caplog.records)


def test_connect_delegates_to_portfolio_store(monkeypatch) -> None:
    sentinel = object()
    monkeypatch.setattr(watchlist_store.portfolio_store, "connect", lambda: sentinel)
    assert watchlist_store.connect() is sentinel
