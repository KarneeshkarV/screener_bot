from __future__ import annotations

from datetime import date

import pandas as pd
from screener.resilience import _BREAKERS, CircuitBreakerConfig, RetryConfig

from screener_bot.pricecache import CachedPriceFetcher, ResilientPriceFetcher


class _CountingFetcher:
    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    def fetch(self, tickers, start, end):
        self.calls.append(list(tickers))
        return {t: pd.DataFrame({"close": [1.0]}) for t in tickers}


def test_caches_within_ttl_and_fetches_only_missing() -> None:
    start, end = date(2025, 1, 1), date(2025, 1, 2)
    inner = _CountingFetcher()
    cache = CachedPriceFetcher(inner, ttl_seconds=300)

    first = cache.fetch(["AAPL", "MSFT"], start, end)
    assert set(first) == {"AAPL", "MSFT"}
    assert inner.calls == [["AAPL", "MSFT"]]

    # AAPL is cached; only NVDA should hit the underlying fetcher.
    cache.fetch(["AAPL", "NVDA"], start, end)
    assert inner.calls[-1] == ["NVDA"]


def test_empty_frames_are_not_cached() -> None:
    start, end = date(2025, 1, 1), date(2025, 1, 2)

    class _EmptyFetcher:
        def __init__(self) -> None:
            self.calls = 0

        def fetch(self, tickers, start, end):
            self.calls += 1
            return {t: pd.DataFrame() for t in tickers}

    inner = _EmptyFetcher()
    cache = CachedPriceFetcher(inner, ttl_seconds=300)
    cache.fetch(["AAPL"], start, end)
    cache.fetch(["AAPL"], start, end)
    assert inner.calls == 2  # transient empties are retried, not cached


# --- ResilientPriceFetcher ---------------------------------------------------

_FAST_RETRY = RetryConfig(attempts=3, base_delay=0.0, max_delay=0.0, jitter=0.0)


class _FlakyFetcher:
    """Fails ``failures`` times, then succeeds."""

    def __init__(self, failures: int) -> None:
        self.failures = failures
        self.calls = 0

    def fetch(self, tickers, start, end):
        self.calls += 1
        if self.calls <= self.failures:
            raise RuntimeError("temporary outage")
        return {t: pd.DataFrame({"close": [1.0]}) for t in tickers}


def _cleanup(provider: str) -> None:
    _BREAKERS.pop(provider, None)


def test_resilient_fetcher_retries_transient_failures() -> None:
    provider = "test-bot-retry"
    start, end = date(2025, 1, 1), date(2025, 1, 2)
    inner = _FlakyFetcher(failures=2)
    fetcher = ResilientPriceFetcher(inner, provider=provider, retry=_FAST_RETRY)
    try:
        result = fetcher.fetch(["AAPL"], start, end)
        assert inner.calls == 3
        assert set(result) == {"AAPL"}  # success result passes through unchanged
    finally:
        _cleanup(provider)


def test_resilient_fetcher_returns_data_gap_after_exhausted_retries() -> None:
    provider = "test-bot-exhausted"
    start, end = date(2025, 1, 1), date(2025, 1, 2)
    inner = _FlakyFetcher(failures=10)
    fetcher = ResilientPriceFetcher(inner, provider=provider, retry=_FAST_RETRY)
    try:
        result = fetcher.fetch(["AAPL"], start, end)
        assert result == {}  # a data gap, never a partial/spurious frame
        assert inner.calls == 3
    finally:
        _cleanup(provider)


def test_resilient_fetcher_breaker_open_fails_fast() -> None:
    provider = "test-bot-breaker"
    start, end = date(2025, 1, 1), date(2025, 1, 2)
    inner = _FlakyFetcher(failures=10)
    fetcher = ResilientPriceFetcher(
        inner,
        provider=provider,
        retry=RetryConfig(attempts=1, base_delay=0.0, jitter=0.0),
        breaker=CircuitBreakerConfig(failure_threshold=1, cooldown_seconds=600.0),
    )
    try:
        assert fetcher.fetch(["AAPL"], start, end) == {}  # trips the breaker
        calls_after_trip = inner.calls
        # Breaker open: the wrapped fetcher is not called at all.
        assert fetcher.fetch(["AAPL"], start, end) == {}
        assert inner.calls == calls_after_trip
    finally:
        _cleanup(provider)


def test_breaker_open_result_is_not_cached() -> None:
    provider = "test-bot-breaker-cache"
    start, end = date(2025, 1, 1), date(2025, 1, 2)
    inner = _FlakyFetcher(failures=1)
    cache = CachedPriceFetcher(
        ResilientPriceFetcher(
            inner,
            provider=provider,
            retry=RetryConfig(attempts=1, base_delay=0.0, jitter=0.0),
            breaker=CircuitBreakerConfig(failure_threshold=1, cooldown_seconds=0.0),
        ),
        ttl_seconds=300,
    )
    try:
        assert cache.fetch(["AAPL"], start, end) == {}  # failure -> data gap
        # Cooldown of 0 lets the next call through; the gap was not cached and
        # the recovered frame is served.
        result = cache.fetch(["AAPL"], start, end)
        assert set(result) == {"AAPL"}
        assert inner.calls == 2
    finally:
        _cleanup(provider)
