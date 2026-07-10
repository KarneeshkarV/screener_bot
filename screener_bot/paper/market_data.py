"""Cached benchmark data for paper regime gates and comparisons."""

from __future__ import annotations

import logging
from datetime import date, timedelta

import pandas as pd
from screener.regime import classify_regimes, vol_regime

from ..pricecache import PriceFetcher

logger = logging.getLogger(__name__)

BENCHMARKS = {"india": "^NSEI", "us": "^GSPC"}


class PaperMarketData:
    """Read benchmark bars through the bot's shared cached price fetcher."""

    def __init__(self, price_fetcher: PriceFetcher) -> None:
        self._price_fetcher = price_fetcher

    def _benchmark_closes(self, market: str) -> pd.Series | None:
        """Trailing benchmark closes for ``market``; None on any data gap."""
        ticker = BENCHMARKS.get(market)
        if ticker is None:
            return None
        end = date.today() + timedelta(days=1)
        start = end - timedelta(days=370)
        bars = self._price_fetcher.fetch([ticker], start, end).get(ticker)
        if bars is None or bars.empty or "close" not in bars:
            return None
        return bars["close"].dropna().sort_index()

    def regime(self, market: str) -> str | None:
        try:
            closes = self._benchmark_closes(market)
            if closes is None:
                return None
            labels = classify_regimes(closes)
            if labels.empty or labels.iloc[-1] == "unknown":
                return None
            return str(labels.iloc[-1])
        except Exception:
            logger.warning(
                "paper regime data unavailable for %s", market, exc_info=True
            )
            return None

    def regime_summary(self, market: str) -> str | None:
        """Human-readable trend regime with a volatility qualifier.

        E.g. ``"Bull"`` or ``"Pullback (high vol)"``; None when benchmark data
        is unavailable so callers can omit the banner gracefully.
        """
        try:
            closes = self._benchmark_closes(market)
            if closes is None:
                return None
            trend_labels = classify_regimes(closes)
            if trend_labels.empty or trend_labels.iloc[-1] == "unknown":
                return None
            summary = str(trend_labels.iloc[-1]).capitalize()
            vol_labels = vol_regime(closes)
            if not vol_labels.empty and vol_labels.iloc[-1] == "high_vol":
                summary += " (high vol)"
            return summary
        except Exception:
            logger.warning("regime summary unavailable for %s", market, exc_info=True)
            return None

    def benchmark_return(self, market: str, start: date) -> float | None:
        """Benchmark percentage return from ``start`` through the latest bar."""
        ticker = BENCHMARKS.get(market)
        if ticker is None:
            return None
        end = date.today() + timedelta(days=1)
        try:
            bars = self._price_fetcher.fetch([ticker], start, end).get(ticker)
            if bars is None or bars.empty or "close" not in bars:
                return None
            closes = bars["close"].dropna().sort_index()
            if len(closes) < 2 or float(closes.iloc[0]) == 0:
                return None
            return (float(closes.iloc[-1]) / float(closes.iloc[0]) - 1) * 100
        except Exception:
            logger.warning(
                "paper benchmark data unavailable for %s", market, exc_info=True
            )
            return None
