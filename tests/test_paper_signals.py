"""Tests for paper.signals price fetching — uses a fake fetcher, no network."""

from __future__ import annotations

from datetime import date, timedelta

import pandas as pd

from screener_bot.paper.signals import SignalService


class FakeFetcher:
    """Returns pre-canned frames keyed by yfinance symbol."""

    def __init__(self, frames: dict[str, pd.DataFrame]) -> None:
        self._frames = frames

    def fetch(self, symbols, start, end):  # noqa: ANN001, ANN201
        return {s: self._frames.get(s) for s in symbols}


def _bars(rows: dict[str, dict[str, float]]) -> pd.DataFrame:
    """Build an OHLC frame from {iso_date: {open, close}} rows."""
    index = pd.DatetimeIndex([pd.Timestamp(d) for d in rows])
    return pd.DataFrame(list(rows.values()), index=index)


def _service(frames: dict[str, pd.DataFrame]) -> SignalService:
    fetcher = FakeFetcher(frames)
    return SignalService(price_fetcher=fetcher, fresh_price_fetcher=fetcher)


def test_fetch_session_bar_returns_dated_ohlc() -> None:
    target = date.today()
    svc = _service(
        {
            "AAPL": _bars(
                {
                    target.isoformat(): {
                        "open": 100.0,
                        "high": 108.0,
                        "low": 98.0,
                        "close": 106.0,
                    }
                }
            )
        }
    )

    bar = svc.fetch_session_bar("AAPL", "us")

    assert bar is not None
    assert (bar.at, bar.open, bar.high, bar.low, bar.close) == (
        target,
        100.0,
        108.0,
        98.0,
        106.0,
    )


class TestFetchOpenPrices:
    def test_returns_open_for_target_date(self) -> None:
        today = date.today()
        svc = _service(
            {
                "AAPL": _bars(
                    {
                        (today - timedelta(days=1)).isoformat(): {
                            "open": 100.0,
                            "close": 101.0,
                        },
                        today.isoformat(): {"open": 105.0, "close": 106.0},
                    }
                )
            }
        )
        prices = svc.fetch_open_prices(["AAPL"], "us")
        assert prices == {"AAPL": 105.0}

    def test_skips_ticker_when_target_bar_missing(self) -> None:
        """Regression: must not fill at the previous session's open when
        today's daily bar has not been published yet."""
        today = date.today()
        svc = _service(
            {
                "AAPL": _bars(
                    {
                        (today - timedelta(days=2)).isoformat(): {
                            "open": 98.0,
                            "close": 99.0,
                        },
                        (today - timedelta(days=1)).isoformat(): {
                            "open": 100.0,
                            "close": 101.0,
                        },
                    }
                )
            }
        )
        prices = svc.fetch_open_prices(["AAPL"], "us")
        assert prices == {}

    def test_explicit_target_date_selects_that_bar(self) -> None:
        target = date(2026, 7, 1)
        svc = _service(
            {
                "AAPL": _bars(
                    {
                        "2026-07-01": {"open": 33.07, "close": 39.16},
                        "2026-07-02": {"open": 38.91, "close": 37.95},
                    }
                )
            }
        )
        prices = svc.fetch_open_prices(["AAPL"], "us", target_date=target)
        assert prices == {"AAPL": 33.07}

    def test_falls_back_to_close_when_open_is_nan(self) -> None:
        today = date.today()
        svc = _service(
            {"AAPL": _bars({today.isoformat(): {"open": float("nan"), "close": 106.0}})}
        )
        prices = svc.fetch_open_prices(["AAPL"], "us")
        assert prices == {"AAPL": 106.0}

    def test_skips_ticker_with_no_data(self) -> None:
        today = date.today()
        svc = _service(
            {
                "AAPL": pd.DataFrame(),
                "MSFT": _bars({today.isoformat(): {"open": 300.0, "close": 301.0}}),
            }
        )
        prices = svc.fetch_open_prices(["AAPL", "MSFT"], "us")
        assert prices == {"MSFT": 300.0}


class TestFetchClosePrices:
    def test_returns_latest_close(self) -> None:
        today = date.today()
        svc = _service(
            {
                "AAPL": _bars(
                    {
                        (today - timedelta(days=1)).isoformat(): {
                            "open": 100.0,
                            "close": 101.0,
                        },
                        today.isoformat(): {"open": 105.0, "close": 106.0},
                    }
                )
            }
        )
        prices = svc.fetch_close_prices(["AAPL"], "us")
        assert prices == {"AAPL": 106.0}

    def test_exclude_today_returns_prior_session_close(self) -> None:
        today = date.today()
        svc = _service(
            {
                "AAPL": _bars(
                    {
                        (today - timedelta(days=1)).isoformat(): {
                            "open": 100.0,
                            "close": 101.0,
                        },
                        today.isoformat(): {"open": 105.0, "close": 106.0},
                    }
                )
            }
        )
        prices = svc.fetch_close_prices(["AAPL"], "us", exclude_today=True)
        assert prices == {"AAPL": 101.0}
