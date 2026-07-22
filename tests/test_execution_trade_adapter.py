"""Bot compatibility and rollback tests for the execution-trade paper engine."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest
from execution_trade.config import PaperConfig, PortfolioConfig
from execution_trade.models import Side
from execution_trade.paper.book import PaperBook
from execution_trade.paper.cycle import book_specs
from execution_trade.storage.local import LocalStore

from screener_bot.config import BotConfig
from screener_bot.paper.execution_adapter import (
    ExecutionTradePaperEngine,
    build_execution_config,
)
from screener_bot.paper.execution_migration import migrate_legacy_paper_state
from screener_bot.paper.signals import ScanResult, SessionPriceBar
from screener_bot.paper.store import (
    ensure_paper_tables,
    insert_pending_order,
    insert_position,
    insert_trade,
    upsert_portfolio,
)

MON = date(2026, 7, 6)
TUE = date(2026, 7, 7)


class SharedLocalStore(LocalStore):
    """SQLite with remote-store semantics for shared paper-state tests."""

    backend = "test-remote"


class FakeSignals:
    def __init__(self) -> None:
        self.at = MON

    def scan_entry_signals(
        self, strategy_name: str, market: str, tickers: list[str] | None = None
    ) -> ScanResult:
        assert strategy_name == "rs_breakout"
        assert market == "india"
        assert tickers == ["TCS"]
        return ScanResult(candidates=["TCS"], as_of=self.at)

    def fetch_session_bar(self, ticker: str, market: str) -> SessionPriceBar:
        assert ticker == "TCS"
        assert market == "india"
        price = 100.0 if self.at == MON else 105.0
        return SessionPriceBar(
            at=self.at,
            open=price,
            high=price + 2,
            low=price - 2,
            close=price,
        )

    def fetch_close_prices(self, tickers: list[str], market: str) -> dict[str, float]:
        assert market == "india"
        return {ticker: 105.0 for ticker in tickers}


def _bot_config(
    *, engine: str = "execution_trade", charges_bps: float = 0.0
) -> BotConfig:
    return BotConfig.model_validate(
        {
            "telegram": {"allowed_chat_ids": [1]},
            "portfolio": [{"symbol": "NSE:TCS", "market": "india", "ruleset": "x"}],
            "rulesets": {"x": {}},
            "paper": {"engine": engine, "regime_gate": False},
            "paper_trading": {
                "portfolios": {
                    "momo": {
                        "market": "india",
                        "strategy": "rs_breakout",
                        "initial_capital": 100_000,
                        "slots": 2,
                        "slippage_bps": 10,
                        "charges_bps": charges_bps,
                        "tickers": "TCS",
                    }
                }
            },
        }
    )


def _factory(path: Path):
    return lambda: SharedLocalStore(path)


def test_adapter_runs_two_phase_cycle_and_preserves_bot_api(tmp_path: Path) -> None:
    signals = FakeSignals()
    engine = ExecutionTradePaperEngine(
        _bot_config(),
        signal_service=signals,
        store_factory=_factory(tmp_path / "state.db"),
    )
    engine.configure_regime_gate(None, enabled=False, blocked_regimes=["bear"])

    migration = engine.migrate_legacy_state()
    evening = engine.run_evening_signals("momo")
    signals.at = TUE
    morning = engine.run_morning_fills("momo")
    status = engine.get_portfolio_status("momo")

    assert migration.portfolios == 0
    assert evening[0].pending_orders == 1
    assert morning[0].actions[0].ticker == "TCS"
    assert morning[0].actions[0].side == "buy"
    assert morning[0].actions[0].price == pytest.approx(105.105)
    assert status is not None
    assert status["portfolio"]["name"] == "momo"
    assert status["positions"][0]["ticker"] == "TCS"
    assert engine.open_symbols() == {("TCS", "india")}
    assert engine.set_portfolio_enabled("momo", False) == 1
    assert engine.run_evening_signals("momo") == []
    assert engine.set_portfolio_enabled("momo", True) == 1
    raised = engine.raise_stop("TCS", "india")
    assert raised["ok"] is True
    assert raised["new_stop"] == pytest.approx(105.0)
    assert engine.reset_portfolio("momo") == pytest.approx(100_000)
    assert engine.open_symbols() == set()
    assert engine.place_entry_order("TCS", "india")["ok"] is True


def test_migration_is_idempotent_and_leaves_legacy_rollback_state(
    tmp_path: Path,
) -> None:
    path = tmp_path / "migration.db"
    config = build_execution_config(_bot_config())
    with SharedLocalStore(path) as store:
        ensure_paper_tables(store)
        portfolio = upsert_portfolio(
            store,
            name="momo",
            market="india",
            strategy="rs_breakout",
            enabled=True,
            initial_capital=100_000,
            current_cash=40_000,
            slots=2,
            stop_loss_pct=0.08,
            take_profit_pct=0.15,
            trailing_stop_pct=0.10,
            slippage_bps=10,
            tickers="TCS",
        )
        portfolio_id = int(portfolio["id"])
        insert_position(
            store,
            portfolio_id=portfolio_id,
            ticker="TCS",
            entry_date=MON.isoformat(),
            entry_price=100,
            shares=2.75,
            slot_capital=275.275,
            peak_price=110,
        )
        insert_pending_order(
            store,
            portfolio_id=portfolio_id,
            ticker="INFY",
            side="buy",
            reason="entry_signal",
            signal_price=200,
            signal_date=MON.isoformat(),
        )
        insert_trade(
            store,
            portfolio_id=portfolio_id,
            ticker="OLD",
            entry_date=MON.isoformat(),
            entry_price=100,
            exit_date=TUE.isoformat(),
            exit_price=120,
            shares=1.5,
            pnl=30,
            return_pct=0.2,
            exit_reason="target",
            days_held=1,
        )
        source_before = {
            table: store.execute(f"SELECT * FROM {table} ORDER BY id").rows
            for table in (
                "paper_portfolio",
                "paper_position",
                "paper_pending_order",
                "paper_trade",
            )
        }

        report = migrate_legacy_paper_state(config, store)
        repeated = migrate_legacy_paper_state(config, store)
        spec = book_specs(config)[0]
        book = PaperBook(store, spec.account)
        engine = ExecutionTradePaperEngine(_bot_config(), store_factory=_factory(path))
        broker = engine._broker(store, spec)
        source_after = {
            table: store.execute(f"SELECT * FROM {table} ORDER BY id").rows
            for table in source_before
        }

        assert report.portfolios == 1
        assert report.positions == 1
        assert report.pending_orders == 1
        assert report.trades == 1
        assert report.fractional_shares_refunded == pytest.approx(0.75)
        assert repeated.already_completed is True
        assert source_after == source_before
        assert broker.margins().available_cash == pytest.approx(40_000 + 0.75 * 100.1)
        assert broker.positions()[0].qty == 2
        assert broker.positions()[0].avg_price == pytest.approx(100.1)
        assert book.pending()[0].symbol == "INFY"
        assert book.trades()[0].qty == pytest.approx(1.5)
        assert book.trades()[0].entry_price == pytest.approx(100.1)
        assert book.trades()[0].exit_price == pytest.approx(119.88)

    recent = engine.get_recent_trades("momo")
    assert recent is not None
    assert recent[1][0]["ticker"] == "OLD"
    assert engine.get_all_trades("momo")[0]["shares"] == pytest.approx(1.5)
    assert engine.compute_metrics("momo")["trade_count"] == 1
    assert engine.equity_curve("momo") == [
        (MON.isoformat(), 100_000.0),
        (TUE.isoformat(), pytest.approx(100_029.67)),
    ]


def test_execution_config_keeps_legacy_as_the_safe_default() -> None:
    config = _bot_config(engine="legacy")
    assert config.paper.engine == "legacy"
    execution = build_execution_config(config)
    assert execution.broker == "paper"
    assert execution.paper_policy.portfolios[0].exchange == "NSE"


def test_build_execution_config_maps_charges_bps() -> None:
    if "charges_bps" not in PortfolioConfig.model_fields:
        pytest.skip("pinned execution-trade lacks charges_bps")
    execution = build_execution_config(_bot_config(charges_bps=12.0))
    assert execution.paper_policy.portfolios[0].charges_bps == pytest.approx(12.0)


def test_broker_paper_config_maps_charges_bps(tmp_path: Path) -> None:
    if "charges_bps" not in PaperConfig.model_fields:
        pytest.skip("pinned execution-trade lacks charges_bps")
    engine = ExecutionTradePaperEngine(
        _bot_config(charges_bps=12.0),
        store_factory=_factory(tmp_path / "charges.db"),
    )
    with engine._store_factory() as store:
        spec = engine._specs()[0]
        broker = engine._broker(store, spec)
        assert broker.config.charges_bps == pytest.approx(12.0)


def test_adapter_does_not_create_an_implicit_book_without_bot_portfolios(
    tmp_path: Path,
) -> None:
    raw = _bot_config().model_dump()
    raw["paper_trading"] = {"portfolios": {}}
    config = BotConfig.model_validate(raw)
    engine = ExecutionTradePaperEngine(
        config, store_factory=_factory(tmp_path / "empty.db")
    )

    assert engine.migrate_legacy_state().portfolios == 0
    assert engine.get_all_portfolios_status() == []
    assert engine.open_symbols() == set()


def test_migration_refuses_to_overwrite_unmarked_execution_state(
    tmp_path: Path,
) -> None:
    config = build_execution_config(_bot_config())
    with SharedLocalStore(tmp_path / "occupied.db") as store:
        spec = book_specs(config)[0]
        PaperBook(store, spec.account).insert_pending(
            "TCS",
            side=Side.BUY,
            reason="existing",
            signal_price=100,
            signal_date=MON,
            client_key="occupied",
        )

        with pytest.raises(RuntimeError, match="refusing to overwrite"):
            migrate_legacy_paper_state(config, store)
