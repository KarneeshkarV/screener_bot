"""Cached benchmark data for paper regime gates and comparisons."""

from __future__ import annotations

import logging
from datetime import date, timedelta

from screener.regime import classify_regimes

from ..pricecache import PriceFetcher

logger = logging.getLogger(__name__)

BENCHMARKS = {"india": "^NSEI", "us": "^GSPC"}


class PaperMarketData:
    """Read benchmark bars through the bot's shared cached price fetcher."""

    def __init__(self, price_fetcher: PriceFetcher) -> None:
        self._price_fetcher = price_fetcher

    def regime(self, market: str) -> str | None:
        ticker = BENCHMARKS.get(market)
        if ticker is None:
            return None
        end = date.today() + timedelta(days=1)
        start = end - timedelta(days=370)
        try:
            bars = self._price_fetcher.fetch([ticker], start, end).get(ticker)
            if bars is None or bars.empty or "close" not in bars:
                return None
            labels = classify_regimes(bars["close"].dropna())
            if labels.empty or labels.iloc[-1] == "unknown":
                return None
            return str(labels.iloc[-1])
        except Exception:
            logger.warning(
                "paper regime data unavailable for %s", market, exc_info=True
            )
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
