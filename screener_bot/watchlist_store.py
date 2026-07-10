"""Watchlist storage backed by Turso/libSQL with a local JSON fallback.

Persists a small set of watched symbols (each with a ``us``/``india`` market)
in the Turso table ``bot_watchlist``. Mirrors the :mod:`state_store` pattern:
loads prefer Turso and fall back to the local JSON file
(``~/.screener_bot/watchlist.json``) when Turso is unconfigured or erroring;
saves write the local file and best-effort mirror to Turso, where any error is
logged and swallowed so a watchlist mutation never crashes a run.
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

from . import portfolio_store

logger = logging.getLogger(__name__)

TABLE_NAME = "bot_watchlist"


def connect() -> portfolio_store._Client | None:
    return portfolio_store.connect()


def _ensure_table(client: portfolio_store._Client) -> None:
    client.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            symbol TEXT NOT NULL UNIQUE,
            market TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
        """
    )


class WatchlistStore:
    """CRUD facade over the watchlist with a transparent local JSON fallback.

    All methods are synchronous and open a fresh Turso client per call; handlers
    run them via ``asyncio.to_thread`` to keep blocking I/O off the event loop.
    """

    def __init__(self, state_path: Path | str | None = None) -> None:
        self.state_path = (
            Path(state_path)
            if state_path is not None
            else Path.home() / ".screener_bot" / "watchlist.json"
        )

    def list_entries(self) -> list[dict[str, str]]:
        """Return the current watchlist, preferring Turso over the local file."""
        entries = self._load_turso()
        if entries is not None:
            return entries
        return self._read_file()

    def add(self, symbol: str, market: str) -> bool:
        """Add ``symbol``; returns True when newly added, False if already present."""
        entries = self.list_entries()
        if any(entry["symbol"] == symbol for entry in entries):
            return False
        entries.append({"symbol": symbol, "market": market})
        self._save(entries)
        return True

    def remove(self, symbol: str) -> bool:
        """Remove ``symbol``; returns True when it was present, False otherwise."""
        entries = self.list_entries()
        kept = [entry for entry in entries if entry["symbol"] != symbol]
        if len(kept) == len(entries):
            return False
        self._save(kept)
        return True

    # -- persistence ---------------------------------------------------------

    def _save(self, entries: list[dict[str, str]]) -> None:
        self._write_file(entries)
        # Best-effort mirror to Turso so redeploys keep the watchlist; failures
        # are swallowed so a mutation never crashes.
        self._save_turso(entries)

    def _load_turso(self) -> list[dict[str, str]] | None:
        client = connect()
        if client is None:
            return None
        try:
            _ensure_table(client)
            rows = client.execute(
                f"SELECT symbol, market FROM {TABLE_NAME} ORDER BY id"
            ).rows
            return [{"symbol": str(row[0]), "market": str(row[1])} for row in rows]
        except Exception:
            logger.warning("could not load watchlist from Turso", exc_info=True)
            return None
        finally:
            with contextlib.suppress(Exception):
                client.close()

    def _save_turso(self, entries: list[dict[str, str]]) -> None:
        client = connect()
        if client is None:
            return
        try:
            _ensure_table(client)
            # Replace the whole table so it mirrors the saved list exactly.
            client.execute(f"DELETE FROM {TABLE_NAME}")
            now = datetime.now(timezone.utc).isoformat()
            for entry in entries:
                client.execute(
                    f"INSERT INTO {TABLE_NAME} (symbol, market, created_at) "
                    "VALUES (?, ?, ?)",
                    [entry["symbol"], entry["market"], now],
                )
        except Exception:
            logger.warning("could not save watchlist to Turso", exc_info=True)
        finally:
            with contextlib.suppress(Exception):
                client.close()

    def _read_file(self) -> list[dict[str, str]]:
        try:
            with self.state_path.open("r", encoding="utf-8") as fh:
                raw = json.load(fh)
        except (FileNotFoundError, json.JSONDecodeError, OSError):
            return []
        return self._coerce(raw)

    @staticmethod
    def _coerce(raw: object) -> list[dict[str, str]]:
        if not isinstance(raw, list):
            return []
        entries: list[dict[str, str]] = []
        for item in raw:
            if not isinstance(item, dict):
                continue
            symbol = item.get("symbol")
            market = item.get("market")
            if isinstance(symbol, str) and isinstance(market, str) and symbol:
                entries.append({"symbol": symbol, "market": market})
        return entries

    def _write_file(self, entries: list[dict[str, str]]) -> None:
        # Write to a temp file and atomically replace so a crash mid-write can
        # never leave a truncated/corrupt watchlist file behind.
        tmp_path = self.state_path.with_name(self.state_path.name + ".tmp")
        try:
            self.state_path.parent.mkdir(parents=True, exist_ok=True)
            with tmp_path.open("w", encoding="utf-8") as fh:
                json.dump(entries, fh, indent=2)
            os.replace(tmp_path, self.state_path)
        except OSError as exc:
            logger.warning(
                "could not persist watchlist to %s: %s", self.state_path, exc
            )
