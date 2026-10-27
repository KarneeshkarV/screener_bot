from __future__ import annotations

import calendar
from datetime import date

import pandas as pd

from screener.conviction import ConvictionCard, PillarResult
from screener_bot import insights as insights_module
from screener_bot.insights import (
    InsightsService,
    format_conviction_card,
    format_position_size,
    format_seasonality,
    format_unusual_volume,
)


class StubFetcher:
    def __init__(self, frames):
        self.frames = frames
        self.requested: list[list[str]] = []

    def fetch(self, tickers, start: date, end: date):
        self.requested.append(list(tickers))
        return {t: self.frames.get(t, pd.DataFrame()) for t in tickers}


def _service(frames=None) -> InsightsService:
    fetcher = StubFetcher(frames or {})
    technical = type("T", (), {"price_fetcher": fetcher})()
    return InsightsService(technical)


def _frame(periods: int, *, spike_last_volume: bool = False) -> pd.DataFrame:
    """Synthetic OHLCV ending today so the detector's staleness check passes."""
    idx = pd.date_range(end=pd.Timestamp.today().normalize(), periods=periods)
    close = pd.Series(
        [100.0 + (i % 7) + i * 0.05 for i in range(periods)], index=idx, dtype=float
    )
    volume = pd.Series(
        [900.0 if i % 2 else 1100.0 for i in range(periods)], index=idx, dtype=float
    )
    if spike_last_volume:
        volume.iloc[-1] = 8000.0
    return pd.DataFrame(
        {
            "open": close - 1,
            "high": close + 2,
            "low": close - 2,
            "close": close,
            "volume": volume,
        },
        index=idx,
    )


def _card(*, composite=72.5) -> ConvictionCard:
    return ConvictionCard(
        symbol="AAPL",
        market="us",
        as_of=date(2026, 7, 9),
        composite=composite,
        pillars=[
            PillarResult(
                name="trend",
                score=80.0,
                evidence="EMA stack 4/4, RSI14 62, RS63 +4.2pp vs benchmark",
                status="ok",
            ),
            PillarResult(
                name="smart_money",
                status="skipped",
                reason="FMP_API_KEY not configured",
            ),
        ],
    )


# --- service ----------------------------------------------------------------


def test_conviction_delegates_to_card_builder(monkeypatch) -> None:
    captured: dict = {}

    def fake_build(symbol, market, as_of, fetcher, *, refresh):
        captured.update(
            symbol=symbol, market=market, as_of=as_of, fetcher=fetcher, refresh=refresh
        )
        return _card()

    monkeypatch.setattr(insights_module, "build_conviction_card", fake_build)
    service = _service()
    card = service.conviction("AAPL", "us")
    assert card.composite == 72.5
    assert captured["symbol"] == "AAPL"
    assert captured["market"] == "us"
    assert captured["as_of"] == date.today()
    assert captured["fetcher"] is service.price_fetcher
    assert captured["refresh"] is False


def test_seasonality_computes_report_from_bars() -> None:
    service = _service({"AAPL": _frame(3 * 365)})
    ticker, report = service.seasonality("AAPL", "us")
    assert ticker == "AAPL"
    assert report is not None
    assert report.monthly  # per-month stats present
    assert {s.label for s in report.monthly} <= set(calendar.month_abbr)


def test_seasonality_maps_symbol_and_handles_no_data() -> None:
    service = _service({})
    ticker, report = service.seasonality("NSE:TCS", "india")
    assert ticker == "TCS.NS"
    assert report is None


def test_seasonality_short_history_returns_none() -> None:
    service = _service({"AAPL": _frame(1)})
    _, report = service.seasonality("AAPL", "us")
    assert report is None


def test_unusual_volume_returns_event_for_spike() -> None:
    service = _service({"AAPL": _frame(120, spike_last_volume=True)})
    ticker, event = service.unusual_volume("AAPL", "us")
    assert ticker == "AAPL"
    assert event is not None
    assert event.rvol > 2.0
    assert event.z_score > 2.0
    assert event.direction in {
        "BUYING",
        "SELLING",
        "CHURN",
        "REVERSAL",
        "QUIET_ACCUMULATION",
        "BUILDUP",
    }


def test_unusual_volume_no_data_returns_none() -> None:
    service = _service({})
    ticker, event = service.unusual_volume("AAPL", "us")
    assert ticker == "AAPL"
    assert event is None


# --- rendering ----------------------------------------------------------------


def test_format_conviction_card_lists_pillars_and_composite() -> None:
    text = format_conviction_card(_card())
    assert "AAPL conviction" in text
    assert "Composite: 72.5/100" in text
    assert "(1/2 pillars)" in text
    assert "trend" in text and "80" in text
    assert "EMA stack 4/4" in text
    assert "skipped: FMP_API_KEY not configured" in text


def test_format_conviction_card_all_skipped() -> None:
    card = ConvictionCard(
        symbol="X",
        market="india",
        as_of=date(2026, 7, 9),
        composite=None,
        pillars=[PillarResult(name="trend", status="skipped", reason="no price data")],
    )
    text = format_conviction_card(card)
    assert "Composite: n/a" in text


def test_format_seasonality_table_and_current_month() -> None:
    service = _service({"AAPL": _frame(3 * 365)})
    _, report = service.seasonality("AAPL", "us")
    assert report is not None
    text = format_seasonality("AAPL", "us", report)
    assert text.startswith("<b>Seasonality - AAPL</b> US")
    assert "<pre>" in text and "</pre>" in text
    assert "Win%" in text
    current = calendar.month_abbr[date.today().month]
    assert f"This month ({current}):" in text


def test_format_unusual_volume_with_event_and_delivery() -> None:
    service = _service({"TCS.NS": _frame(120, spike_last_volume=True)})
    _, event = service.unusual_volume("NSE:TCS", "india")
    assert event is not None
    event = event.model_copy(update={"delivery_pct": 61.2})
    text = format_unusual_volume("NSE:TCS", "india", event)
    assert "NSE:TCS unusual volume" in text
    assert "RVOL 20d:" in text
    assert "Z-score 90d:" in text
    assert "Direction:" in text
    assert "Delivery:</b> 61.2%" in text
    assert "₹" in text


def test_format_unusual_volume_without_event() -> None:
    text = format_unusual_volume("AAPL", "us", None)
    assert "No volume reading available" in text


def test_format_position_size_math() -> None:
    text = format_position_size("AAPL", "us", 100.0, 90.0, 1.0, 1_000_000.0, 2.5)
    assert "Position size - AAPL" in text
    assert "Risk/share:</b> $10.00" in text
    assert "$10,000.00" in text  # risk budget
    assert "Shares:</b> 1,000" in text
    assert "$100,000.00" in text  # position value
    assert "(10.0% of capital)" in text
    assert "ATR 14:</b> $2.50" in text
    assert "(2.50% of price)" in text


def test_format_position_size_without_atr() -> None:
    text = format_position_size("TCS", "india", 3500.0, 3300.0, 0.5, 2_000_000.0, None)
    assert "ATR" not in text
    assert "₹" in text
    # budget 10,000 / risk 200 -> 50 shares
    assert "Shares:</b> 50" in text
