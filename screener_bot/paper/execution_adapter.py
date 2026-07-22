"""Compatibility adapter from the Telegram bot to execution-trade's paper engine."""

from __future__ import annotations

import hashlib
import logging
import uuid
from collections.abc import Callable
from datetime import date
from pathlib import Path

from execution_trade.broker.paper import PaperBroker
from execution_trade.config import (
    Config,
    ExecutionConfig,
    PaperConfig,
    PaperPolicyConfig,
    PortfolioConfig,
    RegimeConfig,
    RiskConfig,
    SignalsConfig,
    StorageConfig,
)
from execution_trade.journal import Journal
from execution_trade.models import OrderStatus, OrderType, Product, Side, Signal
from execution_trade.paper.book import ClosedTrade, PaperBook
from execution_trade.paper.cycle import (
    BookSpec,
    PortfolioReport,
    book_specs,
    run_paper_phase,
)
from execution_trade.paper.market_data import SessionBar
from execution_trade.paper.performance import compute_metrics, equity_curve
from execution_trade.storage import Store, open_store
from execution_trade.storage.paper_state import state_store_for

from ..config import BotConfig
from .engine import DailyReport
from .execution_migration import MigrationReport, migrate_legacy_paper_state
from .portfolio import TradeAction
from .signals import SignalService

logger = logging.getLogger(__name__)

StoreFactory = Callable[[], Store]
RegimeProvider = Callable[[str], str | None]

# Older pinned execution-trade revisions lack charges_bps; plumb it only when present.
_SUPPORTS_PORTFOLIO_CHARGES = "charges_bps" in PortfolioConfig.model_fields
_SUPPORTS_PAPER_CHARGES = "charges_bps" in PaperConfig.model_fields
_CHARGES_UNSUPPORTED_WARNED = False


def _warn_charges_unsupported_once() -> None:
    global _CHARGES_UNSUPPORTED_WARNED
    if _CHARGES_UNSUPPORTED_WARNED:
        return
    _CHARGES_UNSUPPORTED_WARNED = True
    logger.warning(
        "installed execution-trade has no charges_bps; transaction charges "
        "ignored — bump the dependency rev"
    )


def build_execution_config(config: BotConfig) -> Config:
    portfolios = []
    for name, portfolio in config.paper_trading.portfolios.items():
        extra: dict = {}
        if _SUPPORTS_PORTFOLIO_CHARGES:
            extra["charges_bps"] = portfolio.charges_bps
        elif portfolio.charges_bps:
            _warn_charges_unsupported_once()
        portfolios.append(
            PortfolioConfig(
                name=name,
                market=portfolio.market,
                exchange="NSE" if portfolio.market == "india" else "NASDAQ",
                criteria=[portfolio.strategy],
                capital=portfolio.initial_capital,
                slots=portfolio.slots,
                top_n=max(portfolio.slots * 3, 10),
                stop_loss_pct=portfolio.stop_loss_pct,
                take_profit_pct=portfolio.take_profit_pct,
                trailing_stop_pct=portfolio.trailing_stop_pct,
                slippage_bps=portfolio.slippage_bps,
                enabled=portfolio.enabled,
                **extra,
            )
        )
    largest_capital = max(
        (
            portfolio.initial_capital
            for portfolio in config.paper_trading.portfolios.values()
        ),
        default=1_000_000.0,
    )
    largest_book = max(
        (portfolio.slots for portfolio in config.paper_trading.portfolios.values()),
        default=5,
    )
    return Config(
        broker="paper",
        journal_db=Path("~/.screener_bot/execution_trade.db"),
        storage=StorageConfig(backend="turso", account="paper-bot"),
        risk=RiskConfig(
            capital=largest_capital,
            max_positions=largest_book,
            max_position_pct=1.0,
            min_price=1.0,
            kill_switch_file=Path("~/.screener_bot/PAPER_KILL"),
        ),
        execution=ExecutionConfig(order_type=OrderType.MARKET, product=Product.CNC),
        paper=PaperConfig(
            starting_cash=largest_capital,
            state_file=Path("~/.screener_bot/execution_paper_state.json"),
        ),
        paper_policy=PaperPolicyConfig(
            portfolios=portfolios,
            regime=RegimeConfig(
                enabled=config.paper.regime_gate,
                blocked=list(config.paper.blocked_regimes),
            ),
            slot_sizing=True,
        ),
    )


class _BotBars:
    def __init__(self, signals: SignalService) -> None:
        self.signals = signals
        self.cache: dict[tuple[str, str], SessionBar | None] = {}

    def session_bar(self, symbol: str, market: str) -> SessionBar | None:
        key = (symbol, market)
        if key not in self.cache:
            source = self.signals.fetch_session_bar(symbol, market)
            self.cache[key] = (
                SessionBar(
                    symbol=symbol,
                    at=source.at,
                    open=source.open,
                    high=source.high,
                    low=source.low,
                    close=source.close,
                )
                if source is not None
                else None
            )
        return self.cache[key]


class ExecutionTradePaperEngine:
    """The old bot engine's public API, backed by execution-trade state."""

    def __init__(
        self,
        config: BotConfig,
        *,
        signal_service: SignalService | None = None,
        store_factory: StoreFactory | None = None,
    ) -> None:
        self.bot_config = config
        self.config = build_execution_config(config)
        self._signals = signal_service or SignalService()
        self._store_factory = store_factory or (lambda: open_store(self.config))
        self._regime_provider: RegimeProvider | None = None
        self._tickers = {
            name: (
                [item.strip() for item in pf.tickers.split(",") if item.strip()]
                if pf.tickers
                else None
            )
            for name, pf in config.paper_trading.portfolios.items()
        }

    def configure_regime_gate(
        self,
        provider: RegimeProvider | None,
        *,
        enabled: bool,
        blocked_regimes: list[str],
    ) -> None:
        self._regime_provider = provider
        self.config.paper_policy.regime.enabled = enabled
        self.config.paper_policy.regime.blocked = list(blocked_regimes)

    def migrate_legacy_state(self) -> MigrationReport:
        with self._store_factory() as store:
            return migrate_legacy_paper_state(self.config, store)

    def _specs(self) -> list[BookSpec]:
        if not self.config.paper_policy.portfolios:
            return []
        return book_specs(self.config)

    def _spec(self, name: str) -> BookSpec | None:
        return next(
            (spec for spec in self._specs() if spec.portfolio.name == name),
            None,
        )

    def _broker(self, store: Store, spec: BookSpec) -> PaperBroker:
        portfolio = spec.portfolio
        extra: dict = {}
        if _SUPPORTS_PAPER_CHARGES:
            charges = getattr(portfolio, "charges_bps", None)
            if charges is None:
                bot_pf = self.bot_config.paper_trading.portfolios.get(portfolio.name)
                charges = bot_pf.charges_bps if bot_pf is not None else 0.0
            extra["charges_bps"] = float(charges or 0.0)
        else:
            bot_pf = self.bot_config.paper_trading.portfolios.get(portfolio.name)
            if bot_pf is not None and bot_pf.charges_bps:
                _warn_charges_unsupported_once()
        return PaperBroker(
            PaperConfig(
                starting_cash=portfolio.capital,
                slippage_bps=float(portfolio.slippage_bps or 0.0),
                state_file=spec.state_file,
                **extra,
            ),
            state_store=state_store_for(store, spec.account, spec.state_file),
        )

    def _filtered_config(self, name: str | None, market: str | None) -> Config:
        selected = [
            portfolio
            for portfolio in self.config.paper_policy.portfolios
            if (name is None or portfolio.name == name)
            and (market is None or portfolio.market == market)
        ]
        return self.config.model_copy(
            update={
                "paper_policy": self.config.paper_policy.model_copy(
                    update={"portfolios": selected}
                )
            }
        )

    def _load_signals(
        self, config: SignalsConfig, portfolio: PortfolioConfig
    ) -> list[Signal]:
        strategy = config.criteria[0] if config.criteria else "rs_breakout"
        result = self._signals.scan_entry_signals(
            strategy,
            config.market,
            self._tickers.get(portfolio.name),
        )
        return [
            Signal(
                symbol=symbol,
                market=config.market,
                side=Side.BUY,
                criteria=strategy,
                as_of=result.as_of,
            )
            for symbol in result.candidates[: config.top_n]
        ]

    def _run(
        self, phase: str, portfolio_name: str | None, market: str | None
    ) -> list[DailyReport]:
        config = self._filtered_config(portfolio_name, market)
        if not config.paper_policy.portfolios:
            return []
        bars = _BotBars(self._signals)
        with self._store_factory() as store:
            reports = run_paper_phase(
                config,
                store,
                phase,
                bar_source=bars,
                regime_provider=self._regime_provider,
                portfolio_signal_loader=self._load_signals,
            )
            return [self._daily_report(store, report) for report in reports]

    def run_evening_signals(
        self, portfolio_name: str | None = None, market: str | None = None
    ) -> list[DailyReport]:
        return self._run("evening", portfolio_name, market)

    def run_morning_fills(
        self, portfolio_name: str | None = None, market: str | None = None
    ) -> list[DailyReport]:
        return self._run("morning", portfolio_name, market)

    def _daily_report(self, store: Store, report: PortfolioReport) -> DailyReport:
        spec = self._spec(report.portfolio)
        if spec is None:  # pragma: no cover - report came from these specs
            raise RuntimeError(f"unknown execution-trade portfolio {report.portfolio}")
        status = self._status(store, spec, mark_to_market=False)
        actions: list[TradeAction] = []
        broker = self._broker(store, spec)
        orders = [
            order
            for order in broker.orders()
            if order.status is OrderStatus.COMPLETE and order.avg_fill_price is not None
        ]
        trades = PaperBook(store, spec.account).trades()
        for symbol, reason in report.filled:
            matching = [order for order in orders if order.symbol == symbol]
            if not matching:
                continue
            # The report only names a symbol, so the newest COMPLETE order for
            # it is the one this run filled; list order breaks ties and stands
            # in only when the broker recorded no timestamps.
            timed = [
                (index, order)
                for index, order in enumerate(matching)
                if (order.updated_at or order.placed_at) is not None
            ]
            order = (
                max(
                    timed,
                    key=lambda pair: (pair[1].updated_at or pair[1].placed_at, pair[0]),
                )[1]
                if timed
                else matching[-1]
            )
            trade = next(
                (
                    item
                    for item in trades
                    if item.broker_order_id == order.broker_order_id
                ),
                None,
            )
            actions.append(
                TradeAction(
                    portfolio_name=report.portfolio,
                    ticker=symbol,
                    side="buy" if order.side is Side.BUY else "sell",
                    price=float(order.avg_fill_price),
                    shares=float(order.filled_qty),
                    reason=reason,
                    pnl=(trade.pnl if trade is not None else None),
                    return_pct=(trade.return_pct if trade is not None else None),
                    days_held=(trade.days_held if trade is not None else None),
                )
            )
        return DailyReport(
            portfolio_name=report.portfolio,
            market=report.market,
            actions=actions,
            errors=[f"{symbol}: {message}" for symbol, message in report.errors],
            notes=list(report.notes),
            pending_orders=len(report.queued),
            open_count=report.open_positions,
            total_slots=spec.portfolio.slots,
            current_cash=report.cash,
            portfolio_value=float(status["portfolio_value"]),
            initial_capital=spec.portfolio.capital,
        )

    def _portfolio_dict(self, store: Store, spec: BookSpec, cash: float) -> dict:
        portfolio = spec.portfolio
        return {
            "name": portfolio.name,
            "market": portfolio.market,
            "strategy": portfolio.criteria[0] if portfolio.criteria else "rs_breakout",
            "enabled": PaperBook(store, spec.account).enabled(portfolio.enabled),
            "initial_capital": portfolio.capital,
            "current_cash": cash,
            "slots": portfolio.slots,
            "stop_loss_pct": portfolio.stop_loss_pct,
            "take_profit_pct": portfolio.take_profit_pct,
            "trailing_stop_pct": portfolio.trailing_stop_pct,
            "slippage_bps": portfolio.slippage_bps or 0.0,
            "tickers": self.bot_config.paper_trading.portfolios[portfolio.name].tickers,
        }

    def _status(
        self, store: Store, spec: BookSpec, *, mark_to_market: bool = True
    ) -> dict:
        broker = self._broker(store, spec)
        positions = broker.positions()
        if mark_to_market:
            prices = self._signals.fetch_close_prices(
                [position.symbol for position in positions], spec.portfolio.market
            )
            broker.set_prices(prices)
            positions = broker.positions()
        book = PaperBook(store, spec.account)
        details: list[dict] = []
        total_unrealized = 0.0
        positions_value = 0.0
        for position in positions:
            meta = book.meta(position.symbol)
            current = position.last_price or position.avg_price
            unrealized = (current - position.avg_price) * position.qty
            positions_value += current * position.qty
            total_unrealized += unrealized
            details.append(
                {
                    "ticker": position.symbol,
                    "entry_date": (
                        meta.entry_date.isoformat()
                        if meta
                        else date.today().isoformat()
                    ),
                    "entry_price": (meta.entry_price if meta else position.avg_price),
                    "shares": float(position.qty),
                    "slot_capital": position.avg_price * position.qty,
                    "peak_price": (meta.peak_price if meta else current),
                    "stop_price": (meta.stop_price if meta else None),
                    "current_price": current,
                    "unrealized_pnl": unrealized,
                    "unrealized_pct": (
                        (current - position.avg_price) / position.avg_price * 100
                        if position.avg_price > 0
                        else 0.0
                    ),
                    "days_held": (
                        max((date.today() - meta.entry_date).days, 0) if meta else 0
                    ),
                }
            )
        cash = broker.margins().available_cash
        value = cash + positions_value
        portfolio = self._portfolio_dict(store, spec, cash)
        return {
            "portfolio": portfolio,
            "positions": details,
            "total_unrealized_pnl": total_unrealized,
            "portfolio_value": value,
            "total_return_pct": (
                (value / spec.portfolio.capital - 1) * 100
                if spec.portfolio.capital > 0
                else 0.0
            ),
        }

    def get_portfolio_status(self, portfolio_name: str) -> dict | None:
        spec = self._spec(portfolio_name)
        if spec is None:
            return None
        with self._store_factory() as store:
            return self._status(store, spec)

    def get_all_portfolios_status(self) -> list[dict]:
        with self._store_factory() as store:
            return [self._status(store, spec) for spec in self._specs()]

    def open_symbols(self) -> set[tuple[str, str]]:
        result: set[tuple[str, str]] = set()
        with self._store_factory() as store:
            for spec in self._specs():
                for position in self._broker(store, spec).positions():
                    result.add((position.symbol, spec.portfolio.market))
        return result

    @staticmethod
    def _trade_dict(trade: ClosedTrade) -> dict:
        return {
            "ticker": trade.symbol,
            "entry_date": trade.entry_date.isoformat(),
            "entry_price": trade.entry_price,
            "exit_date": trade.exit_date.isoformat(),
            "exit_price": trade.exit_price,
            "shares": trade.qty,
            "pnl": trade.pnl,
            "return_pct": trade.return_pct,
            "exit_reason": trade.exit_reason,
            "days_held": trade.days_held,
        }

    def get_recent_trades(
        self, portfolio_name: str, limit: int = 50
    ) -> tuple[dict, list[dict]] | None:
        spec = self._spec(portfolio_name)
        if spec is None:
            return None
        with self._store_factory() as store:
            broker = self._broker(store, spec)
            portfolio = self._portfolio_dict(
                store, spec, broker.margins().available_cash
            )
            trades = [
                self._trade_dict(trade)
                for trade in PaperBook(store, spec.account).trades(limit)
            ]
            return portfolio, trades

    def get_all_trades(self, portfolio_name: str) -> list[dict] | None:
        spec = self._spec(portfolio_name)
        if spec is None:
            return None
        with self._store_factory() as store:
            trades = PaperBook(store, spec.account).trades()
            return [self._trade_dict(trade) for trade in reversed(trades)]

    def set_portfolio_enabled(self, portfolio_name: str, enabled: bool) -> int:
        spec = self._spec(portfolio_name)
        if spec is None:
            return 0
        with self._store_factory() as store:
            PaperBook(store, spec.account).set_enabled(enabled)
        return 1

    def reset_portfolio(self, portfolio_name: str) -> float | None:
        spec = self._spec(portfolio_name)
        if spec is None:
            return None
        with self._store_factory() as store:
            self._broker(store, spec).reset()
            PaperBook(store, spec.account).clear()
            Journal(store, account=spec.account).snapshot_positions([])
        return spec.portfolio.capital

    def equity_curve(self, portfolio_name: str) -> list[tuple[str, float]]:
        spec = self._spec(portfolio_name)
        if spec is None:
            return []
        with self._store_factory() as store:
            return equity_curve(
                PaperBook(store, spec.account).trades(), spec.portfolio.capital
            )

    def compute_metrics(self, portfolio_name: str) -> dict:
        spec = self._spec(portfolio_name)
        if spec is None:
            return {}
        with self._store_factory() as store:
            return compute_metrics(
                PaperBook(store, spec.account).trades(), spec.portfolio.capital
            ).as_dict()

    def place_entry_order(self, ticker: str, market: str) -> dict:
        if (
            self.config.paper_policy.regime.enabled
            and self._regime_provider is not None
        ):
            regime = self._regime_provider(market)
            if regime in self.config.paper_policy.regime.blocked:
                return {
                    "ok": False,
                    "reason": f"New entries skipped: {regime} market regime.",
                }
        bar = _BotBars(self._signals).session_bar(ticker, market)
        if bar is None:
            return {"ok": False, "reason": f"No price data available for {ticker}."}
        with self._store_factory() as store:
            for spec in self._specs():
                if spec.portfolio.market != market:
                    continue
                book = PaperBook(store, spec.account)
                if not book.enabled(spec.portfolio.enabled):
                    continue
                broker = self._broker(store, spec)
                held = {position.symbol for position in broker.positions()}
                pending = book.pending()
                if ticker in held:
                    return {"ok": False, "reason": f"{ticker} is already held."}
                if any(
                    item.symbol == ticker and item.side is Side.BUY for item in pending
                ):
                    return {
                        "ok": False,
                        "reason": f"A buy for {ticker} is already pending.",
                    }
                if (
                    len(held) + sum(item.side is Side.BUY for item in pending)
                    >= spec.portfolio.slots
                ):
                    continue
                # Dedup is enforced by the held/pending checks above, so this
                # key only needs to be unique: a nonce keeps a repeated same-bar
                # manual buy from reusing a consumed key against an old order.
                key = hashlib.sha1(
                    f"manual:{spec.account}:{bar.at}:{ticker}:{uuid.uuid4()}".encode()
                ).hexdigest()[:8]
                book.insert_pending(
                    ticker,
                    Side.BUY,
                    "manual_entry",
                    bar.close,
                    bar.at,
                    key,
                    criteria=spec.portfolio.criteria[0],
                )
                return {
                    "ok": True,
                    "portfolio": spec.portfolio.name,
                    "ticker": ticker,
                    "price": bar.close,
                }
        return {"ok": False, "reason": f"No free slot in a {market} portfolio."}

    def raise_stop(self, ticker: str, market: str) -> dict:
        with self._store_factory() as store:
            for spec in self._specs():
                if spec.portfolio.market != market:
                    continue
                broker = self._broker(store, spec)
                if ticker not in {position.symbol for position in broker.positions()}:
                    continue
                book = PaperBook(store, spec.account)
                meta = book.meta(ticker)
                if meta is None:
                    return {"ok": False, "reason": f"No metadata for {ticker}."}
                old_stop = meta.stop_price or 0.0
                new_stop = max(old_stop, meta.entry_price)
                if new_stop <= old_stop:
                    return {
                        "ok": False,
                        "reason": f"Stop for {ticker} is already at breakeven or higher.",
                    }
                book.raise_stop(ticker, new_stop)
                return {
                    "ok": True,
                    "portfolio": spec.portfolio.name,
                    "ticker": ticker,
                    "old_stop": old_stop,
                    "new_stop": new_stop,
                }
        return {"ok": False, "reason": f"No open paper position for {ticker}."}
