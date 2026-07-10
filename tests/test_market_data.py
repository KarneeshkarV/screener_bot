from __future__ import annotations

import pandas as pd
import pytest

from screener_bot.paper import market_data as market_data_module
from screener_bot.paper.market_data import PaperMarketData


class _StubFetcher:
    def __init__(self, frames=None, raises=False):
        self.frames = frames or {}
        self.raises = raises

    def fetch(self, tickers, start, end):
        if self.raises:
            raise RuntimeError("boom")
        return dict(self.frames)


def _bull_frame(rows: int = 400) -> pd.DataFrame:
    index = pd.date_range("2025-01-01", periods=rows, freq="D")
    closes = [100.0 + i * 0.25 for i in range(rows)]
    return pd.DataFrame({"close": closes}, index=index)


def test_regime_summary_bull_normal_vol() -> None:
    data = PaperMarketData(_StubFetcher({"^NSEI": _bull_frame()}))
    assert data.regime_summary("india") == "Bull"


def test_regime_summary_appends_high_vol(monkeypatch: pytest.MonkeyPatch) -> None:
    data = PaperMarketData(_StubFetcher({"^GSPC": _bull_frame()}))
    monkeypatch.setattr(
        market_data_module,
        "classify_regimes",
        lambda closes: pd.Series(["pullback"]),
    )
    monkeypatch.setattr(
        market_data_module,
        "vol_regime",
        lambda closes: pd.Series(["high_vol"]),
    )
    assert data.regime_summary("us") == "Pullback (high vol)"


def test_regime_summary_none_without_data() -> None:
    assert PaperMarketData(_StubFetcher()).regime_summary("india") is None
    assert PaperMarketData(_StubFetcher(raises=True)).regime_summary("us") is None
    assert PaperMarketData(_StubFetcher()).regime_summary("mars") is None


def test_regime_summary_none_when_trend_unknown() -> None:
    # Too little history for SMA200 -> trend "unknown" -> no summary.
    data = PaperMarketData(_StubFetcher({"^NSEI": _bull_frame(rows=50)}))
    assert data.regime_summary("india") is None


def test_regime_unchanged_by_refactor() -> None:
    data = PaperMarketData(_StubFetcher({"^NSEI": _bull_frame()}))
    assert data.regime("india") == "bull"
    assert PaperMarketData(_StubFetcher()).regime("india") is None
