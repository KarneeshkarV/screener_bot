from __future__ import annotations

import json
import logging
import os
from datetime import datetime
from html import escape
from pathlib import Path
from zoneinfo import ZoneInfo

from . import state_store
from .config import BotConfig, PortfolioItem
from .technical import TechnicalService, TechnicalStatus

logger = logging.getLogger(__name__)

STATE_KEY = "alert_state"
WATCHLIST_STATE_KEY = "watchlist_alert_state"

# Attention banners prepended to the report when a stop-loss event fires, so a
# breach is impossible to miss while scrolling. Hit (breached) outranks near.
_BANNER_WIDTH = 12
_STOP_HIT_BANNER = "🚨" * _BANNER_WIDTH
_STOP_NEAR_BANNER = "⚠️" * _BANNER_WIDTH


class AlertService:
    """Detect notable per-holding changes and report only what changed.

    Each run computes a small set of boolean conditions per holding and diffs
    them against the previous run persisted on disk. A holding seen for the
    first time is recorded as a silent baseline so the first run never spams.
    """

    def __init__(
        self,
        config: BotConfig,
        technical_service: TechnicalService | None = None,
        state_path: Path | str | None = None,
        watchlist_state_path: Path | str | None = None,
    ) -> None:
        self.config = config
        self.technical_service = technical_service or TechnicalService(config)
        self.state_path = (
            Path(state_path)
            if state_path is not None
            else Path.home() / ".screener_bot" / "alert_state.json"
        )
        self.watchlist_state_path = (
            Path(watchlist_state_path)
            if watchlist_state_path is not None
            else Path.home() / ".screener_bot" / "watchlist_alert_state.json"
        )
        # (symbol, market) pairs that produced a section on the most recent
        # evaluate/evaluate_watchlist call, used to build inline action buttons.
        self.last_changed: list[tuple[str, str]] = []

    def chat_ids(self) -> list[int]:
        return self.config.alerts.chat_ids or self.config.telegram.allowed_chat_ids

    def evaluate(self) -> str | None:
        """Run a check and return a report of changes, or None if nothing changed."""
        statuses = self.technical_service.check_portfolio()
        return self._evaluate(
            statuses, STATE_KEY, self.state_path, "🔔 Alerts", watchlist=False
        )

    def evaluate_watchlist(self, items: list[PortfolioItem]) -> str | None:
        """Diff a lightweight alert subset for watchlist symbols.

        Uses its own baseline (a separate state key/file) so it never pollutes
        the portfolio alert state, and only reports entry signals, 52-week
        high/low moves and volume spikes (no exit/stop alerts).
        """
        if not items:
            self.last_changed = []
            return None
        statuses = self.technical_service.check_items(items)
        return self._evaluate(
            statuses,
            WATCHLIST_STATE_KEY,
            self.watchlist_state_path,
            "🔔 Watchlist",
            watchlist=True,
        )

    def _evaluate(
        self,
        statuses: list[TechnicalStatus],
        state_key: str,
        state_path: Path,
        title: str,
        *,
        watchlist: bool,
    ) -> str | None:
        prev = self._load_state(state_key, state_path)
        new_state: dict[str, dict] = {}
        sections: list[str] = []
        changed: list[tuple[str, str]] = []
        stop_hit = False
        stop_near = False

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
                continue  # silent baseline for a newly seen holding

            lines = self._diff(status, old, cur, watchlist=watchlist)
            if lines:
                sections.append(self._format_holding(status, lines))
                changed.append((status.item.symbol, status.item.market))
            if not watchlist:
                if cur["at_stop"] and not old.get("at_stop"):
                    stop_hit = True
                elif cur["near_stop"] and not old.get("near_stop"):
                    stop_near = True

        self._save_state(new_state, state_key, state_path)
        self.last_changed = changed

        if not sections:
            return None
        timestamp = datetime.now(ZoneInfo(self.config.timezone)).strftime(
            "%Y-%m-%d %H:%M"
        )
        header: list[str] = []
        if stop_hit:
            header += [_STOP_HIT_BANNER, ""]
        elif stop_near:
            header += [_STOP_NEAR_BANNER, ""]
        header.append(f"<b>{title}</b> <i>{escape(timestamp)}</i>")
        return "\n".join([*header, "", *sections])

    def _compute_flags(self, status: TechnicalStatus) -> dict:
        alerts = self.config.alerts
        close = status.close
        high = status.high_52w
        low = status.low_52w
        near_threshold = (
            high * (1 - alerts.near_high_pct / 100) if high is not None else None
        )
        at_high = bool(high is not None and close is not None and close >= high * 0.999)
        at_low = bool(low is not None and close is not None and close <= low * 1.001)
        near_high = bool(
            near_threshold is not None and close is not None and close >= near_threshold
        )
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
        stop = status.item.stop_loss
        at_stop = bool(stop is not None and close is not None and close <= stop)
        near_stop = bool(
            stop is not None
            and close is not None
            and not at_stop
            and close <= stop * (1 + alerts.near_stop_pct / 100)
        )
        return {
            "entry": status.entry.matched,
            "exit": status.exit.matched,
            "at_high": at_high,
            "at_low": at_low,
            "near_high": near_high,
            "vol_spike": vol_spike,
            "near_stop": near_stop,
            "at_stop": at_stop,
        }

    def _diff(
        self,
        status: TechnicalStatus,
        old: dict,
        cur: dict,
        *,
        watchlist: bool = False,
    ) -> list[str]:
        lines: list[str] = []

        # Watchlist symbols get a lightweight subset (entry signal + 52-week
        # high/low + volume spike); exit signals and stop-loss alerts are
        # portfolio-only.
        if not watchlist and (
            cur["exit"] is not None
            and old.get("exit") is not None
            and cur["exit"] != old.get("exit")
        ):
            lines.append(
                "⚠️ Exit signal triggered" if cur["exit"] else "Exit signal cleared"
            )
        if (
            cur["entry"] is not None
            and old.get("entry") is not None
            and cur["entry"] != old.get("entry")
        ):
            lines.append(
                "🟢 Entry signal triggered" if cur["entry"] else "Entry signal cleared"
            )

        cur_symbol = self._currency(status)
        stop = status.item.stop_loss
        if not watchlist and cur["at_stop"] and not old.get("at_stop"):
            lines.append(f"🛑 Stop-loss hit ({cur_symbol}{stop:.2f})")
        elif not watchlist and cur["near_stop"] and not old.get("near_stop"):
            gap = (status.close - stop) / stop * 100 if stop else 0.0
            lines.append(
                f"⚠️ Approaching stop-loss {cur_symbol}{stop:.2f} (+{gap:.1f}% above)"
            )

        if cur["at_high"] and not old.get("at_high"):
            high = status.high_52w or 0.0
            lines.append(f"🚀 New 52-week high ({cur_symbol}{high:.2f})")
        elif cur["near_high"] and not old.get("near_high"):
            pct = self.config.alerts.near_high_pct
            extra = ""
            if status.high_52w and status.close is not None:
                gap = (status.high_52w - status.close) / status.high_52w * 100
                extra = f" (−{gap:.1f}% away)"
            lines.append(f"📈 Within {pct:g}% of 52-week high{extra}")

        if cur["at_low"] and not old.get("at_low"):
            low = status.low_52w or 0.0
            lines.append(f"🔻 New 52-week low ({cur_symbol}{low:.2f})")

        if cur["vol_spike"] and not old.get("vol_spike"):
            z = status.volume_z
            if status.volume_rvol is not None:
                detail = f"{status.volume_rvol:.1f}× 20d avg"
            elif status.avg_volume_20 and status.last_volume is not None:
                detail = f"{status.last_volume / status.avg_volume_20:.1f}× 20d avg"
            else:
                detail = "elevated"
            z_note = f" (z {z:.1f})" if z is not None else ""
            lines.append(f"🔊 Volume spike: {detail}{z_note}")

        return lines

    def _format_holding(self, status: TechnicalStatus, lines: list[str]) -> str:
        item = status.item
        flag = "🇮🇳" if item.market == "india" else "🇺🇸"
        symbol = item.symbol.split(":")[-1]
        cur = self._currency(status)
        daily = (
            f" ({status.daily_change_pct:+.2f}%)"
            if status.daily_change_pct is not None
            else ""
        )
        head = f"{flag} <b>{escape(symbol)}</b> {cur}{status.close:.2f}{daily}"
        return "\n".join([head, *(f"  {line}" for line in lines)])

    @staticmethod
    def _currency(status: TechnicalStatus) -> str:
        return "₹" if status.item.market == "india" else "$"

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
