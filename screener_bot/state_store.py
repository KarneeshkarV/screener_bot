"""Key-value blob state store backed by Turso/libSQL.

Persists small diff-state blobs (alert baselines, screener snapshots) that
would otherwise die with the ephemeral local disk on every redeploy. When
Turso is not configured or a query fails, ``load`` returns ``None`` and
``save`` is a no-op so callers can transparently fall back to local files.
"""

from __future__ import annotations

import contextlib
import logging
from datetime import datetime, timezone

from . import portfolio_store

logger = logging.getLogger(__name__)

TABLE_NAME = "bot_state"


def connect() -> portfolio_store._Client | None:
    return portfolio_store.connect()


def _ensure_table(client: portfolio_store._Client) -> None:
    client.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )


def load(key: str) -> str | None:
    """Return the stored blob for ``key``, or ``None`` if unavailable.

    Returns ``None`` when Turso is unconfigured, the key is missing, or any
    error occurs — callers treat that as "fall back to the local file".
    """
    client = connect()
    if client is None:
        return None
    try:
        _ensure_table(client)
        rows = client.execute(
            f"SELECT value FROM {TABLE_NAME} WHERE key = ?", [key]
        ).rows
        if not rows:
            return None
        return str(rows[0][0])
    except Exception:
        logger.warning("could not load state '%s' from Turso", key, exc_info=True)
        return None
    finally:
        with contextlib.suppress(Exception):
            client.close()


def save(key: str, value: str) -> None:
    """Persist ``value`` under ``key``; best-effort, never raises."""
    client = connect()
    if client is None:
        return
    try:
        _ensure_table(client)
        now = datetime.now(timezone.utc).isoformat()
        client.execute(
            f"""
            INSERT INTO {TABLE_NAME} (key, value, updated_at)
            VALUES (?, ?, ?)
            ON CONFLICT(key) DO UPDATE SET
                value = excluded.value,
                updated_at = excluded.updated_at
            """,
            [key, value, now],
        )
    except Exception:
        logger.warning("could not save state '%s' to Turso", key, exc_info=True)
    finally:
        with contextlib.suppress(Exception):
            client.close()
