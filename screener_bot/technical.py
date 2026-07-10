from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Any

import pandas as pd

from screener.backtester.data import build_price_fetcher, tv_to_yf
from screener.backtester.pine import evaluate, parse
from screener.resilience import CircuitBreakerConfig, RetryConfig
from screener.unusual_volume.detector import detect_ticker

from .config import BotConfig, PortfolioItem, RuleGroup
from .pricecache import CachedPriceFetcher, ResilientPriceFetcher


@dataclass
class ExpressionResult:
    label: str
    value: Any
    error: str | None = None


@dataclass
class RuleStatus:
    matched: bool | None
    results: list[ExpressionResult] = field(default_factory=list)
    error: str | None = None


@dataclass
class DetailStatus:
    symbol: str
    market: str | None = None
    ticker: str | None = None
    close: float | None = None
    daily_change_pct: float | None = None
    rsi14: float | None = None
    ema20: float | None = None
    ema50: float | None = None
    ema200: float | None = None
    sma50: float | None = None
    sma200: float | None = None
    atr14: float | None = None
    high_52w: float | None = None
    low_52w: float | None = None
    avg_volume_20: float | None = None
    last_volume: float | None = None
    error: str | None = None


@dataclass
class TechnicalStatus:
    item: PortfolioItem
    ticker: str
    close: float | None = None
    daily_change_pct: float | None = None
    snapshot: list[ExpressionResult] = field(default_factory=list)
    entry: RuleStatus = field(default_factory=lambda: RuleStatus(None))
    exit: RuleStatus = field(default_factory=lambda: RuleStatus(None))
    high_52w: float | None = None
    low_52w: float | None = None
    last_volume: float | None = None
    avg_volume_20: float | None = None
    volume_z: float | None = None
    volume_rvol: float | None = None
    error: str | None = None


def _volume_metrics(
    ticker: str, bars: pd.DataFrame
) -> tuple[float | None, float | None]:
    """Latest 90-day volume z-score and 20-day RVOL for ``bars``.

    Reuses the unusual-volume detector (thresholds bypassed) so the signal
    math matches ``/uvol`` and the conviction card. Returns ``(None, None)``
    on insufficient/stale history — never raises — so a data gap simply
    leaves the alert baseline untouched.
    """
    try:
        event = detect_ticker(ticker, bars, date.today(), min_rvol=0.0, min_z=-1e9)
    except Exception:  # detector failure must never sink a portfolio check
        return None, None
    if event is None:
        return None, None
    z = event.z_score if math.isfinite(event.z_score) else None
    rvol = event.rvol if math.isfinite(event.rvol) else None
    return z, rvol


def _last_value(series: pd.Series) -> Any:
    cleaned = series.dropna()
    if cleaned.empty:
        return None
    value = cleaned.iloc[-1]
    if hasattr(value, "item"):
        return value.item()
    return value


def _eval_expression(expression: str, bars: pd.DataFrame) -> Any:
    return _last_value(evaluate(parse(expression), bars))


def _safe_eval(expression: str, bars: pd.DataFrame) -> float | None:
    try:
        value = _eval_expression(expression, bars)
    except Exception:  # individual indicator failure is non-fatal
        return None
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _eval_group(group: RuleGroup, bars: pd.DataFrame) -> RuleStatus:
    expressions = group.all if group.all is not None else group.any
    mode = "all" if group.all is not None else "any"
    if not expressions:
        return RuleStatus(None)

    results: list[ExpressionResult] = []
    bools: list[bool] = []
    for expr in expressions:
        try:
            value = _eval_expression(expr.expression, bars)
            bool_value = bool(value) if value is not None else False
            bools.append(bool_value)
            results.append(ExpressionResult(expr.expression, bool_value))
        except Exception as exc:  # expression errors should not abort the report
            results.append(ExpressionResult(expr.expression, None, str(exc)))
    if not bools:
        return RuleStatus(None, results, "no expressions evaluated")
    return RuleStatus(all(bools) if mode == "all" else any(bools), results)


def _default_price_fetcher(config: BotConfig) -> CachedPriceFetcher:
    """Cache on top of retry + circuit-breaker on top of the yfinance fetcher.

    The resilience layer sits *under* the cache so cache hits never touch the
    breaker and a breaker-open fetch (an empty result — a data gap, never a
    signal) is not cached and gets retried on the next request.
    """
    resilience = config.resilience
    return CachedPriceFetcher(
        ResilientPriceFetcher(
            build_price_fetcher(),
            retry=RetryConfig(
                attempts=resilience.retry_attempts,
                base_delay=resilience.retry_base_delay,
                max_delay=resilience.retry_max_delay,
            ),
            breaker=CircuitBreakerConfig(
                failure_threshold=resilience.failure_threshold,
                cooldown_seconds=resilience.cooldown_seconds,
            ),
        )
    )


class TechnicalService:
    def __init__(self, config: BotConfig, price_fetcher=None) -> None:
        self.config = config
        self.price_fetcher = price_fetcher or _default_price_fetcher(config)

    def check_portfolio(self) -> list[TechnicalStatus]:
        return self.check_items(self.config.portfolio)

    def check_items(self, items: list[PortfolioItem]) -> list[TechnicalStatus]:
        """Evaluate technicals and rulesets for an arbitrary list of holdings.

        Shares the price cache with the portfolio check so watchlist symbols do
        not double-fetch when they overlap the hourly alert run.
        """
        end = date.today() + timedelta(days=1)
        start = end - timedelta(days=370)
        tickers = [tv_to_yf(item.symbol, item.market) for item in items]
        frames = self.price_fetcher.fetch(tickers, start, end)

        statuses: list[TechnicalStatus] = []
        for item, ticker in zip(items, tickers, strict=True):
            bars = frames.get(ticker)
            status = TechnicalStatus(item=item, ticker=ticker)
            if bars is None or bars.empty:
                status.error = "No price data available"
                statuses.append(status)
                continue

            bars = bars.sort_index()
            status.close = float(bars["close"].dropna().iloc[-1])
            if len(bars["close"].dropna()) >= 2:
                prev = float(bars["close"].dropna().iloc[-2])
                if prev:
                    status.daily_change_pct = ((status.close - prev) / prev) * 100

            for expr in self.config.technical_snapshot.expressions:
                try:
                    status.snapshot.append(
                        ExpressionResult(
                            expr.label, _eval_expression(expr.expression, bars)
                        )
                    )
                except Exception as exc:
                    status.snapshot.append(ExpressionResult(expr.label, None, str(exc)))

            status.high_52w = _safe_eval("highest(high, 252)", bars)
            status.low_52w = _safe_eval("lowest(low, 252)", bars)
            status.avg_volume_20 = _safe_eval("sma(volume, 20)", bars)
            if "volume" in bars:
                volume = bars["volume"].dropna()
                if not volume.empty:
                    status.last_volume = float(volume.iloc[-1])
                    status.volume_z, status.volume_rvol = _volume_metrics(ticker, bars)

            ruleset = self.config.rulesets.get(item.ruleset)
            if ruleset is None:
                status.entry = RuleStatus(
                    None, error=f"Unknown ruleset {item.ruleset!r}"
                )
                status.exit = RuleStatus(
                    None, error=f"Unknown ruleset {item.ruleset!r}"
                )
            else:
                status.entry = _eval_group(ruleset.entry, bars)
                status.exit = _eval_group(ruleset.exit, bars)

            statuses.append(status)
        return statuses

    def _candidate_markets(self, symbol: str, market: str | None) -> list[str]:
        sym = symbol.strip().upper()
        if ":" in sym:
            exch = sym.split(":", 1)[0]
            return ["india"] if exch in {"NSE", "BSE"} else ["us"]
        if sym.endswith((".NS", ".BO")):
            return ["india"]
        if market in {"us", "india"}:
            return [market]
        return ["us", "india"]

    def detail(self, symbol: str, market: str | None = None) -> DetailStatus:
        status = DetailStatus(symbol=symbol)
        end = date.today() + timedelta(days=1)
        start = end - timedelta(days=370)

        bars = None
        for candidate in self._candidate_markets(symbol, market):
            ticker = tv_to_yf(symbol, candidate)
            try:
                frames = self.price_fetcher.fetch([ticker], start, end)
            except Exception as exc:  # network/data failures shouldn't crash the bot
                status.error = f"Price fetch failed: {exc}"
                continue
            candidate_bars = frames.get(ticker)
            if candidate_bars is not None and not candidate_bars.empty:
                status.market = candidate
                status.ticker = ticker
                bars = candidate_bars.sort_index()
                status.error = None
                break

        if bars is None:
            if status.error is None:
                status.error = "No price data available"
            return status

        closes = bars["close"].dropna()
        status.close = float(closes.iloc[-1])
        if len(closes) >= 2:
            prev = float(closes.iloc[-2])
            if prev:
                status.daily_change_pct = ((status.close - prev) / prev) * 100

        if "volume" in bars:
            volume = bars["volume"].dropna()
            if not volume.empty:
                status.last_volume = float(volume.iloc[-1])

        exprs = {
            "rsi14": "rsi(close, 14)",
            "ema20": "ema(close, 20)",
            "ema50": "ema(close, 50)",
            "ema200": "ema(close, 200)",
            "sma50": "sma(close, 50)",
            "sma200": "sma(close, 200)",
            "atr14": "atr(14)",
            "high_52w": "highest(high, 252)",
            "low_52w": "lowest(low, 252)",
            "avg_volume_20": "sma(volume, 20)",
        }
        for attr, expr in exprs.items():
            try:
                value = _eval_expression(expr, bars)
                if value is not None:
                    setattr(status, attr, float(value))
            except Exception:  # individual indicator failure is non-fatal
                continue
        return status

    def bars(
        self, symbol: str, market: str | None = None
    ) -> tuple[str | None, str | None, pd.DataFrame | None]:
        """Best-effort fetch of sorted OHLCV bars for charting.

        Returns ``(market, ticker, bars)`` or ``(None, None, None)`` when no
        data is available. Shares the price cache with ``detail``.
        """
        end = date.today() + timedelta(days=1)
        start = end - timedelta(days=370)
        for candidate in self._candidate_markets(symbol, market):
            ticker = tv_to_yf(symbol, candidate)
            try:
                frames = self.price_fetcher.fetch([ticker], start, end)
            except Exception:  # network/data failures shouldn't crash the bot
                continue
            candidate_bars = frames.get(ticker)
            if candidate_bars is not None and not candidate_bars.empty:
                return candidate, ticker, candidate_bars.sort_index()
        return None, None, None
