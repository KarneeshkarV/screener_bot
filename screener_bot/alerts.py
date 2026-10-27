from __future__ import annotations

import json
import logging
import os
from datetime import datetime
from html import escape
from pathlib import Path
from zoneinfo import ZoneInfo

from . import state_store
from .config import BotConfig, WatchItem
from .technical import TechnicalService, TechnicalStatus

logger = logging.getLogger(__name__)

WATCHLIST_STATE_KEY = "watchlist_alert_state"

# Event order in a line and symbol order in the report: the most actionable
# events come first.
_EVENT_ORDER = ("entry", "at_high", "at_low", "vol_spike")


class AlertService:
    """Detect notable watchlist changes and report only what changed.

    Each run computes a small set of boolean conditions per symbol and diffs
    them against the previous run persisted on disk. A symbol seen for the
    first time is recorded as a silent baseline so the first run never spams.
    """

    def __init__(
        self,
        config: BotConfig,
        technical_service: TechnicalService | None = None,
        watchlist_state_path: Path | str | None = None,
    ) -> None:
        self.config = config
        self.technical_service = technical_service or TechnicalService(config)
        self.watchlist_state_path = (
            Path(watchlist_state_path)
            if watchlist_state_path is not None
            else Path.home() / ".screener_bot" / "watchlist_alert_state.json"
        )
        # (symbol, market) pairs that produced a line on the most recent
        # evaluate_watchlist call, used to build inline action buttons.
        self.last_changed: list[tuple[str, str]] = []

    def chat_ids(self) -> list[int]:
        return self.config.alerts.chat_ids or self.config.telegram.allowed_chat_ids

    def evaluate_watchlist(
        self, items: list[WatchItem], open_markets: set[str] | None = None
    ) -> str | None:
        """Return a report of new entry, 52-week and volume events, or None.

        With ``open_markets`` only items in those markets are checked; the
        others keep their baseline until their market opens.
        """
        live = [i for i in items if open_markets is None or i.market in open_markets]
        if not live:
            self.last_changed = []
            return None
        held = {i.symbol for i in items if i not in live}
        statuses = self.technical_service.check_items(live)
        return self._evaluate(statuses, held)

    def _evaluate(self, statuses: list[TechnicalStatus], held: set[str]) -> str | None:
        state_key = WATCHLIST_STATE_KEY
        state_path = self.watchlist_state_path
        prev = self._load_state(state_key, state_path)
        new_state: dict[str, dict] = {
            symbol: prev[symbol] for symbol in held if symbol in prev
        }
        rows: list[tuple[int, TechnicalStatus, list[str]]] = []

        for status in statuses:
            symbol = status.item.symbol
            if status.error or status.close is None:
                # Preserve the last known baseline; never alert on a data gap.
                if symbol in prev:
                    new_state[symbol] = prev[symbol]
                continue

            cur = self._compute_flags(status)
            new_state[symbol] = cur
            old = prev.get(symbol)
            if old is None:
                continue  # silent baseline for a newly seen symbol

            fired = self._fired(cur, old)
            if fired:
                rank = _EVENT_ORDER.index(fired[0])
                rows.append((rank, status, [self._describe(status, e) for e in fired]))

        self._save_state(new_state, state_key, state_path)
        rows.sort(key=lambda row: row[0])
        self.last_changed = [(s.item.symbol, s.item.market) for _, s, _ in rows]

        if not rows:
            return None
        timestamp = datetime.now(ZoneInfo(self.config.timezone)).strftime("%d %b %H:%M")
        return "\n".join(
            [
                f"<b>Watchlist - {escape(timestamp)}</b>",
                "<pre>" + _format_rows([(s, e) for _, s, e in rows]) + "</pre>",
            ]
        )

    def _compute_flags(self, status: TechnicalStatus) -> dict:
        alerts = self.config.alerts
        close = status.close
        high = status.high_52w
        low = status.low_52w
        at_high = bool(high is not None and close is not None and close >= high * 0.999)
        at_low = bool(low is not None and close is not None and close <= low * 1.001)
        # Volume spike comes from the unusual-volume detector's statistics
        # (90-day z-score and 20-day RVOL over prior-bar averages) rather than
        # a naive `volume > multiple * average` read on the spike day itself.
        # It fires when either the z-score or the RVOL crosses its threshold;
        # missing metrics (short/stale history) simply mean no spike.
        vol_spike = bool(
            (
                status.volume_z is not None
                and status.volume_z >= alerts.volume_z_threshold
            )
            or (
                status.volume_rvol is not None
                and status.volume_rvol >= alerts.volume_spike_multiple
            )
        )
        return {
            "entry": status.entry.matched,
            "at_high": at_high,
            "at_low": at_low,
            "vol_spike": vol_spike,
        }

    @staticmethod
    def _fired(cur: dict, old: dict) -> list[str]:
        """Events that turned on since the last run, most actionable first.

        Only a False -> True move fires; a cleared condition is not news.
        An unknown entry state (None) on either side never fires.
        """
        fired: list[str] = []
        if cur["entry"] is True and old.get("entry") is False:
            fired.append("entry")
        for key in ("at_high", "at_low", "vol_spike"):
            if cur[key] and not old.get(key):
                fired.append(key)
        return fired

    @staticmethod
    def _describe(status: TechnicalStatus, event: str) -> str:
        if event == "entry":
            return "entry signal"
        if event == "at_high":
            return "new 52w high"
        if event == "at_low":
            return "new 52w low"
        if status.volume_rvol is not None:
            return f"volume {status.volume_rvol:.1f}x avg"
        if status.avg_volume_20 and status.last_volume is not None:
            return f"volume {status.last_volume / status.avg_volume_20:.1f}x avg"
        return "volume spike"

    def _load_state(self, state_key: str, state_path: Path) -> dict[str, dict]:
        # Prefer Turso; fall back to the local file when it is unconfigured,
        # empty, or unreadable. The first run after deploying with Turso reads
        # the pre-existing local baseline and migrates it on the next save.
        raw = state_store.load(state_key)
        if raw is not None:
            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                data = None
            if data is not None:
                return self._coerce_state(data)
        return self._read_state_file(state_path)

    def _read_state_file(self, state_path: Path) -> dict[str, dict]:
        try:
            with state_path.open("r", encoding="utf-8") as fh:
                raw = json.load(fh)
        except (FileNotFoundError, json.JSONDecodeError, OSError):
            return {}
        return self._coerce_state(raw)

    @staticmethod
    def _coerce_state(raw: object) -> dict[str, dict]:
        if not isinstance(raw, dict):
            return {}
        return {
            symbol: flags
            for symbol, flags in raw.items()
            if isinstance(symbol, str) and isinstance(flags, dict)
        }

    def _save_state(
        self, state: dict[str, dict], state_key: str, state_path: Path
    ) -> None:
        self._write_state_file(state, state_path)
        # Best-effort mirror to Turso so redeploys keep the baseline; failures
        # are swallowed inside state_store and never crash an alert run.
        state_store.save(state_key, json.dumps(state, sort_keys=True))

    def _write_state_file(self, state: dict[str, dict], state_path: Path) -> None:
        # Write to a temp file and atomically replace so a crash mid-write can
        # never leave a truncated/corrupt state file behind.
        tmp_path = state_path.with_name(state_path.name + ".tmp")
        try:
            state_path.parent.mkdir(parents=True, exist_ok=True)
            with tmp_path.open("w", encoding="utf-8") as fh:
                json.dump(state, fh, indent=2, sort_keys=True)
            os.replace(tmp_path, state_path)
        except OSError as exc:
            logger.warning("could not persist alert state to %s: %s", state_path, exc)


def _price(status: TechnicalStatus) -> str:
    cur = "Rs " if status.item.market == "india" else "$"
    daily = ""
    if status.daily_change_pct is not None:
        # Adding 0.0 turns a rounded "-0.0" into "+0.0".
        daily = f" ({round(status.daily_change_pct, 1) + 0.0:+.1f}%)"
    return f"{cur}{status.close:,.2f}{daily}"


def _format_rows(rows: list[tuple[TechnicalStatus, list[str]]]) -> str:
    """One aligned line per symbol: name, price and change, then events."""
    names = [status.item.symbol.split(":")[-1] for status, _ in rows]
    prices = [_price(status) for status, _ in rows]
    name_width = max(len(name) for name in names)
    price_width = max(len(price) for price in prices)
    return "\n".join(
        f"{escape(name.ljust(name_width))}  {escape(price.ljust(price_width))}  "
        f"{escape(', '.join(events))}"
        for name, price, (_, events) in zip(names, prices, rows, strict=True)
    )
