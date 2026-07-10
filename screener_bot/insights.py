"""On-demand single-ticker analysis wrappers over the ``screener`` package.

Bundles the compute + Telegram-HTML rendering for the ``/conviction``,
``/seasonality``, ``/uvol`` and ``/size`` commands so ``bot.py`` handlers stay
thin. Every screener-library entry point is called through here and left to
the caller to wrap in a friendly error reply — nothing in this module talks to
Telegram.
"""

from __future__ import annotations

import calendar
import math
from datetime import date, timedelta
from html import escape

import pandas as pd

from screener.backtester.data import tv_to_yf
from screener.conviction import ConvictionCard, PILLAR_WEIGHTS, build_conviction_card
from screener.seasonality import SeasonalityReport, compute_seasonality
from screener.unusual_volume.detector import Event, detect_ticker

# Calendar days of history fetched for the seasonality report (~10 years, plus
# slack for weekends/holidays at the window edge).
_SEASONALITY_DAYS = 10 * 365 + 30
# A trailing year of daily bars is plenty for a single-ticker volume read.
_UVOL_DAYS = 370


def _flag(market: str) -> str:
    return "🇮🇳" if market == "india" else "🇺🇸"


def _currency(market: str) -> str:
    return "₹" if market == "india" else "$"


class InsightsService:
    """Runs the screener analysis modules against the shared price cache.

    Constructed with the bot's :class:`~screener_bot.technical.TechnicalService`
    so on-demand lookups reuse the same ``CachedPriceFetcher`` as the portfolio
    check and ``/stock``. The price fetcher is resolved lazily so a stub
    technical service (as used in tests) need not expose one until a method
    actually fetches.
    """

    def __init__(self, technical_service, price_fetcher=None) -> None:
        self.technical_service = technical_service
        self._price_fetcher = price_fetcher

    @property
    def price_fetcher(self):
        if self._price_fetcher is None:
            self._price_fetcher = self.technical_service.price_fetcher
        return self._price_fetcher

    def _fetch_bars(
        self, symbol: str, market: str, days: int
    ) -> tuple[str, pd.DataFrame | None]:
        yf_symbol = tv_to_yf(symbol, market)
        end = date.today() + timedelta(days=1)
        start = end - timedelta(days=days)
        frames = self.price_fetcher.fetch([yf_symbol], start, end)
        bars = frames.get(yf_symbol)
        if bars is None or bars.empty:
            return yf_symbol, None
        return yf_symbol, bars.sort_index()

    def conviction(self, symbol: str, market: str) -> ConvictionCard:
        return build_conviction_card(
            symbol, market, date.today(), self.price_fetcher, refresh=False
        )

    def seasonality(self, symbol: str, market: str) -> tuple[str, SeasonalityReport | None]:
        yf_symbol, bars = self._fetch_bars(symbol, market, _SEASONALITY_DAYS)
        if bars is None:
            return yf_symbol, None
        try:
            return yf_symbol, compute_seasonality(bars, ticker=symbol)
        except ValueError:  # not enough history to compute daily returns
            return yf_symbol, None

    def unusual_volume(self, symbol: str, market: str) -> tuple[str, Event | None]:
        yf_symbol, bars = self._fetch_bars(symbol, market, _UVOL_DAYS)
        if bars is None:
            return yf_symbol, None
        # Thresholds bypassed so a reading is always returned for display.
        event = detect_ticker(
            yf_symbol, bars, date.today(), min_rvol=0.0, min_z=-1e9
        )
        return yf_symbol, event


# --- rendering --------------------------------------------------------------


def format_conviction_card(card: ConvictionCard) -> str:
    lines = [
        f"<b>🎯 {escape(card.symbol)} conviction</b> {_flag(card.market)} "
        f"<i>as of {card.as_of.isoformat()}</i>"
    ]
    available = sum(1 for p in card.pillars if p.status == "ok")
    if card.composite is None:
        lines.append("<b>Composite: n/a</b> <i>(all pillars skipped)</i>")
    else:
        lines.append(
            f"<b>Composite: {card.composite:.1f}/100</b> "
            f"<i>({available}/{len(card.pillars)} pillars)</i>"
        )
    lines.append("")
    for pillar in card.pillars:
        weight = PILLAR_WEIGHTS.get(pillar.name, 0.0)
        name = f"<b>{escape(pillar.name)}</b> <i>w{weight:.2f}</i>"
        if pillar.status == "ok" and pillar.score is not None:
            evidence = escape(pillar.evidence) if pillar.evidence else "—"
            lines.append(f"{name}  <b>{pillar.score:.0f}</b>  {evidence}")
        else:
            lines.append(f"{name}  <i>skipped: {escape(pillar.reason or '')}</i>")
    return "\n".join(lines)


def _pct(value: float) -> str:
    return f"{value * 100:+.2f}%"


def format_seasonality(
    ticker: str, market: str, report: SeasonalityReport
) -> str:
    lines = [
        f"<b>📅 Seasonality — {escape(ticker)}</b> {_flag(market)}",
        f"<i>{report.start} → {report.end}</i>",
    ]
    header = f"{'Mon':<4}{'N':>4}{'Win%':>8}{'Avg':>9}"
    rows = [header]
    for stats in report.monthly:
        rows.append(
            f"{escape(stats.label):<4}{stats.count:>4}"
            f"{stats.win_rate * 100:>7.0f}%{_pct(stats.mean):>9}"
        )
    lines.append("<pre>" + "\n".join(rows) + "</pre>")

    current = calendar.month_abbr[date.today().month]
    match = next((s for s in report.monthly if s.label == current), None)
    if match is not None:
        lines.append(
            f"<b>This month ({escape(current)}):</b> "
            f"{match.win_rate * 100:.0f}% win rate, {_pct(match.mean)} avg "
            f"<i>(n={match.count})</i>"
        )
    return "\n".join(lines)


def format_unusual_volume(ticker: str, market: str, event: Event | None) -> str:
    head = f"<b>🔊 {escape(ticker)} unusual volume</b> {_flag(market)}"
    if event is None:
        return head + "\n<i>No volume reading available (insufficient history).</i>"

    def _num(value: float) -> str:
        return f"{value:.1f}×" if math.isfinite(value) else "n/a"

    cur = _currency(market)
    lines = [f"{head} <i>{event.date.isoformat()}</i>"]
    lines.append(
        f"<b>RVOL 20d:</b> {_num(event.rvol)}  ·  "
        f"5d {_num(event.rvol_5d)}  ·  90d {_num(event.rvol_90d)}"
    )
    z_note = f"{event.z_score:.1f}" if math.isfinite(event.z_score) else "n/a"
    lines.append(f"<b>Z-score 90d:</b> {z_note}")
    lines.append(
        f"<b>Direction:</b> {escape(event.direction)} "
        f"<i>({escape(event.strength)})</i>"
    )
    lines.append(
        f"<b>Volume:</b> {event.volume:,.0f}  "
        f"<i>(avg20 {event.avg_volume_20d:,.0f})</i>"
    )
    lines.append(f"<b>Close:</b> {cur}{event.close:,.2f}  ({event.pct_change:+.2f}%)")
    if event.delivery_pct is not None:
        lines.append(f"<b>Delivery:</b> {event.delivery_pct:.1f}%")
    return "\n".join(lines)


def format_position_size(
    symbol: str,
    market: str,
    price: float,
    stop: float,
    risk_pct: float,
    capital: float,
    atr14: float | None,
) -> str:
    """Render a position-sizing card. Assumes ``stop < price`` (caller checks)."""
    cur = _currency(market)
    risk_per_share = price - stop
    budget = capital * risk_pct / 100.0
    shares = int(budget // risk_per_share)
    position_value = shares * price
    pct_of_capital = position_value / capital * 100.0 if capital else 0.0

    lines = [
        f"<b>📐 Position size — {escape(symbol)}</b> {_flag(market)}",
        f"<b>Price:</b> {cur}{price:,.2f}  ·  <b>Stop:</b> {cur}{stop:,.2f}",
        f"<b>Risk/share:</b> {cur}{risk_per_share:,.2f}  "
        f"<i>(risk {risk_pct:g}% = {cur}{budget:,.2f})</i>",
        f"<b>Shares:</b> {shares:,}",
        f"<b>Position value:</b> {cur}{position_value:,.2f} "
        f"<i>({pct_of_capital:.1f}% of capital)</i>",
    ]
    if atr14 is not None and price:
        atr_pct = atr14 / price * 100.0
        lines.append(f"<b>ATR 14:</b> {cur}{atr14:,.2f}  <i>({atr_pct:.2f}% of price)</i>")
    return "\n".join(lines)
