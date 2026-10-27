from __future__ import annotations

import time as _time
from dataclasses import dataclass
from datetime import date
from typing import Protocol

import pandas as pd
from screener.resilience import (
    CircuitBreakerConfig,
    RetryConfig,
    call_with_resilience,
    get_breaker,
)


class PriceFetcher(Protocol):
    def fetch(
        self, tickers: list[str], start: date, end: date
    ) -> dict[str, pd.DataFrame]: ...


# Distinct from the ``screener`` library's own per-download "yfinance" breaker so
# the two resilience layers keep independent failure counters.
DEFAULT_FETCH_PROVIDER = "yfinance-bot"


class ResilientPriceFetcher:
    """Wrap a price fetcher with retry + circuit-breaker resilience.

    Transient upstream errors are retried with exponential backoff; once the
    provider's circuit trips, further calls fail fast and return an empty
    result until the cooldown elapses. An empty result is a *data gap* — no
    frames — never a signal, so the "data gaps never produce spurious alerts"
    invariant is preserved. On success the wrapped fetcher's result is returned
    unchanged.
    """

    def __init__(
        self,
        fetcher: PriceFetcher,
        *,
        provider: str = DEFAULT_FETCH_PROVIDER,
        retry: RetryConfig | None = None,
        breaker: CircuitBreakerConfig | None = None,
    ) -> None:
        self._fetcher = fetcher
        self._provider = provider
        self._retry = retry
        if breaker is not None:
            get_breaker(provider).config = breaker

    def fetch(
        self, tickers: list[str], start: date, end: date
    ) -> dict[str, pd.DataFrame]:
        fallback: dict[str, pd.DataFrame] = {}
        return call_with_resilience(
            self._provider,
            f"fetch {len(tickers)} ticker(s)",
            lambda: self._fetcher.fetch(tickers, start, end),
            fallback=fallback,
            retry=self._retry,
        )


@dataclass
class _Entry:
    expires_at: float
    start: date
    end: date
    frame: pd.DataFrame | None


class CachedPriceFetcher:
    """Wrap a price fetcher with a per-ticker TTL cache.

    The watchlist report, on-demand ``/stock`` lookups, and the hourly alert
    engine all request the same tickers over the same trailing date range
    within a short window. Caching avoids hammering the upstream data source
    (and the event loop) with redundant fetches.
    """

    def __init__(self, fetcher: PriceFetcher, ttl_seconds: int = 1800) -> None:
        self._fetcher = fetcher
        self._ttl = ttl_seconds
        self._cache: dict[str, _Entry] = {}

    def fetch(
        self, tickers: list[str], start: date, end: date
    ) -> dict[str, pd.DataFrame]:
        now = _time.monotonic()
        result: dict[str, pd.DataFrame] = {}
        missing: list[str] = []
        for ticker in tickers:
            entry = self._cache.get(ticker)
            if (
                entry is not None
                and entry.expires_at > now
                and entry.start == start
                and entry.end == end
                and entry.frame is not None
            ):
                result[ticker] = entry.frame
            else:
                missing.append(ticker)

        if missing:
            fetched = self._fetcher.fetch(missing, start, end)
            for ticker in missing:
                frame = fetched.get(ticker)
                if frame is not None:
                    result[ticker] = frame
                # Only cache successful, non-empty fetches so transient
                # failures are retried on the next request.
                if frame is not None and not frame.empty:
                    self._cache[ticker] = _Entry(now + self._ttl, start, end, frame)
        return result
