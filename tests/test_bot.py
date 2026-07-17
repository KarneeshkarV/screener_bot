from __future__ import annotations

import asyncio
import logging
import sys
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pandas as pd
import pytest
from telegram.ext import CallbackQueryHandler

from screener_bot import bot as botmod
from screener_bot.bot import (
    BOT_COMMANDS,
    HELP_TEXT,
    _alerts_status,
    _authorized,
    _guard,
    _holdings_keyboard,
    _job_status_report,
    _regime_banner,
    _register_commands,
    _schedule_alert_jobs,
    _schedule_portfolio_refresh_jobs,
    _schedule_portfolio_jobs,
    _schedule_screener_jobs,
    _scheduled_screener_callback,
    _scheduled_status,
    build_application,
)
from screener_bot.config import BotConfig, EnvSettings, PortfolioItem
from screener_bot.scheduled_screener import ScheduledScreenerService
from screener_bot.technical import DetailStatus, RuleStatus, TechnicalStatus
from screener_bot.watchdog import JobWatchdog


# --- config / stub services ------------------------------------------------


def _config(**overrides) -> BotConfig:
    base = {
        "telegram": {"allowed_chat_ids": [1]},
        "portfolio": [
            {"symbol": "NSE:RELIANCE", "market": "india", "ruleset": "x"},
            {"symbol": "AAPL", "market": "us", "ruleset": "x"},
        ],
        "rulesets": {"x": {}},
    }
    base.update(overrides)
    return BotConfig.model_validate(base)


class StubTechnical:
    def __init__(
        self, *, statuses=None, detail=None, bars=(None, None, None), raises=False
    ):
        self._statuses = statuses or []
        self._detail = detail
        self._bars = bars
        self._raises = raises

    def check_portfolio(self):
        if self._raises:
            raise RuntimeError("boom")
        return self._statuses

    def detail(self, symbol, market=None):
        if self._raises:
            raise RuntimeError("boom")
        return self._detail or DetailStatus(symbol=symbol, market=market)

    def bars(self, symbol, market=None):
        return self._bars


class StubOwnership:
    def check_portfolio(self, items):
        return {}


class StubScreener:
    def __init__(self, *, report="<b>Screener</b>", raises=False):
        self.report = report
        self.raises = raises
        self.calls: list[tuple] = []

    async def run(self, query=None, full_list=False):
        self.calls.append((query, full_list))
        if self.raises:
            raise RuntimeError("boom")
        return self.report

    def chat_ids(self):
        return [1]


class StubAlert:
    def __init__(self, *, report=None, watch_report=None, raises=False):
        self.report = report
        self.watch_report = watch_report
        self.raises = raises
        self.last_changed: list[tuple[str, str]] = []
        self.watchlist_calls: list = []

    def evaluate(self):
        if self.raises:
            raise RuntimeError("boom")
        self.last_changed = [("AAPL", "us")] if self.report else []
        return self.report

    def evaluate_watchlist(self, items):
        self.watchlist_calls.append(list(items))
        if self.raises:
            raise RuntimeError("boom")
        self.last_changed = [("TSLA", "us")] if self.watch_report else []
        return self.watch_report

    def chat_ids(self):
        return [1]


class StubWatchlist:
    def __init__(self, *, entries=None, raises=False):
        self.entries = list(entries or [])
        self.raises = raises
        self.add_calls: list = []
        self.remove_calls: list = []

    def list_entries(self):
        if self.raises:
            raise RuntimeError("boom")
        return list(self.entries)

    def add(self, symbol, market):
        self.add_calls.append((symbol, market))
        if self.raises:
            raise RuntimeError("boom")
        if any(e["symbol"] == symbol for e in self.entries):
            return False
        self.entries.append({"symbol": symbol, "market": market})
        return True

    def remove(self, symbol):
        self.remove_calls.append(symbol)
        if self.raises:
            raise RuntimeError("boom")
        kept = [e for e in self.entries if e["symbol"] != symbol]
        changed = len(kept) != len(self.entries)
        self.entries = kept
        return changed


class StubPaper:
    def __init__(self, *, buy=None, raised=None, open_positions=None):
        self.buy = buy or {
            "ok": True,
            "portfolio": "us-paper",
            "price": 190.0,
        }
        self.raised = raised or {"ok": True, "old_stop": 180.0, "new_stop": 190.0}
        self.open_positions = set(open_positions or [])
        self.buy_calls: list[tuple[str, str]] = []
        self.raise_calls: list[tuple[str, str]] = []

    def configure_regime_gate(self, provider, *, enabled, blocked_regimes):
        return None

    def open_symbols(self):
        return self.open_positions

    def place_entry_order(self, symbol, market):
        self.buy_calls.append((symbol, market))
        return self.buy

    def raise_stop(self, symbol, market):
        self.raise_calls.append((symbol, market))
        return self.raised

    def get_all_portfolios_status(self):
        return [
            {
                "portfolio": {"name": "us-paper", "market": "us"},
                "total_return_pct": 12.0,
            }
        ]

    def compute_metrics(self, name):
        return {
            "trade_count": 1,
            "winning_trades": 1,
            "losing_trades": 0,
            "hit_rate": 100.0,
            "total_pnl": 1200.0,
            "avg_return_pct": 12.0,
            "best_trade": 12.0,
            "worst_trade": 12.0,
            "profit_factor": float("inf"),
            "avg_days_held": 4.0,
        }

    def equity_curve(self, name):
        return [("2025-01-01", 10_000.0), ("2025-01-05", 11_200.0)]


class StubRepo:
    def __init__(self, rows=None, raises=False):
        self.rows = rows or [{"symbol": "MSFT", "market": "us", "ruleset": "x"}]
        self.raises = raises

    def list(self):
        if self.raises:
            raise RuntimeError("boom")
        return self.rows


def _settings(token="123:ABC") -> EnvSettings:
    return EnvSettings(telegram_bot_token=token)


class StubInsights:
    def __init__(self, *, card=None, seasonality=None, event=None, raises=False):
        self.card = card
        self.seasonality_report = seasonality
        self.event = event
        self.raises = raises
        self.calls: list[tuple] = []

    def conviction(self, symbol, market):
        self.calls.append(("conviction", symbol, market))
        if self.raises:
            raise RuntimeError("boom")
        return self.card

    def seasonality(self, symbol, market):
        self.calls.append(("seasonality", symbol, market))
        if self.raises:
            raise RuntimeError("boom")
        return symbol, self.seasonality_report

    def unusual_volume(self, symbol, market):
        self.calls.append(("uvol", symbol, market))
        if self.raises:
            raise RuntimeError("boom")
        return symbol, self.event


class StubMarketData:
    def __init__(self, summaries=None, raises=False):
        self.summaries = summaries or {}
        self.raises = raises

    def regime(self, market):
        return None

    def regime_summary(self, market):
        if self.raises:
            raise RuntimeError("boom")
        return self.summaries.get(market)


def _build(
    *,
    config=None,
    technical=None,
    ownership=None,
    screener=None,
    alert=None,
    insights=None,
    watchlist=None,
    paper=None,
    market_data=None,
    repo=None,
):
    return build_application(
        _settings(),
        config or _config(),
        technical or StubTechnical(),
        ownership or StubOwnership(),
        screener or StubScreener(),
        alert or StubAlert(),
        repo or StubRepo(),
        paper_engine=paper or StubPaper(),
        insights_service=insights or StubInsights(),
        watchlist_store=watchlist or StubWatchlist(),
        paper_market_data=market_data,
    )


# --- fakes for telegram Update / Context -----------------------------------


class FakeMessage:
    def __init__(self):
        self.reply_text = AsyncMock()
        self.reply_photo = AsyncMock()


def make_update(*, chat_id=1, message=True, callback_data=None):
    msg = FakeMessage() if message else None
    cq = None
    if callback_data is not None:
        cq = SimpleNamespace(
            answer=AsyncMock(), data=callback_data, message=FakeMessage()
        )
    return SimpleNamespace(
        effective_chat=SimpleNamespace(id=chat_id), message=msg, callback_query=cq
    )


def make_context(args=None):
    return SimpleNamespace(
        args=list(args or []), bot=SimpleNamespace(send_message=AsyncMock())
    )


def run(coro):
    return asyncio.run(coro)


def handler(app, command):
    for group in app.handlers.values():
        for h in group:
            commands = getattr(h, "commands", None)
            if commands and command in commands:
                return h.callback
    raise KeyError(command)


def callback_handler(app):
    for group in app.handlers.values():
        for h in group:
            if isinstance(h, CallbackQueryHandler):
                return h.callback
    raise KeyError("callback")


def texts(message):
    return [call.args[0] for call in message.reply_text.await_args_list]


class FakeJobQueue:
    def __init__(self):
        self.daily: list = []
        self.repeating: list = []

    def run_daily(self, callback, *, time, name, data=None):
        self.daily.append(
            SimpleNamespace(callback=callback, time=time, name=name, data=data)
        )

    def run_repeating(self, callback, *, interval, first, name):
        self.repeating.append(
            SimpleNamespace(
                callback=callback, interval=interval, first=first, name=name
            )
        )


# --- guards / helpers ------------------------------------------------------


def test_authorized_true_false_and_no_chat() -> None:
    config = _config()
    assert _authorized(config, make_update(chat_id=1)) is True
    assert _authorized(config, make_update(chat_id=999)) is False
    no_chat = SimpleNamespace(effective_chat=None, message=None, callback_query=None)
    assert _authorized(config, no_chat) is False


def test_guard_replies_when_unauthorized() -> None:
    update = make_update(chat_id=999)
    assert run(_guard(_config(), update)) is False
    update.message.reply_text.assert_awaited_once_with("Unauthorized chat.")


def test_guard_passes_when_authorized() -> None:
    assert run(_guard(_config(), make_update(chat_id=1))) is True


def test_holdings_keyboard_groups_into_rows_of_three() -> None:
    config = _config(
        portfolio=[
            {"symbol": f"S{i}", "market": "us", "ruleset": "x"} for i in range(5)
        ]
    )
    rows = _holdings_keyboard(config).inline_keyboard
    assert len(rows) == 2
    assert len(rows[0]) == 3 and len(rows[1]) == 2
    assert rows[0][0].callback_data.startswith("d|us|S0")


def test_build_application_requires_token() -> None:
    with pytest.raises(RuntimeError):
        build_application(SimpleNamespace(telegram_bot_token=""), _config())


def test_bot_never_reaches_into_paper_store() -> None:
    source = (botmod.__file__ and open(botmod.__file__, encoding="utf-8").read()) or ""
    assert "paper_engine._store" not in source


def test_build_application_constructs_default_services(monkeypatch) -> None:
    monkeypatch.setattr(botmod, "TechnicalService", lambda config: StubTechnical())
    monkeypatch.setattr(botmod, "OwnershipService", lambda: StubOwnership())
    monkeypatch.setattr(
        botmod, "ScheduledScreenerService", lambda config: StubScreener()
    )
    monkeypatch.setattr(botmod, "AlertService", lambda config, technical: StubAlert())
    app = build_application(_settings(), _config())
    assert handler(app, "start") is not None


def test_default_paper_engine_uses_flag_and_runs_migration(monkeypatch) -> None:
    class FakeExecutionEngine:
        def __init__(self, config) -> None:
            self.config = config
            self.migrated = False

        def migrate_legacy_state(self):
            self.migrated = True
            return SimpleNamespace(
                portfolios=1,
                positions=2,
                pending_orders=3,
                trades=4,
                already_completed=False,
            )

    monkeypatch.setattr(botmod, "ExecutionTradePaperEngine", FakeExecutionEngine)
    config = _config(paper={"engine": "execution_trade"})

    engine = botmod._default_paper_engine(config)

    assert isinstance(engine, FakeExecutionEngine)
    assert engine.migrated is True


def test_default_paper_engine_keeps_legacy_default(monkeypatch) -> None:
    sentinel = object()
    monkeypatch.setattr(botmod, "PaperTradingEngine", lambda: sentinel)
    assert botmod._default_paper_engine(_config()) is sentinel


# --- simple command handlers -----------------------------------------------


def test_start_handler() -> None:
    app = _build()
    update = make_update()
    run(handler(app, "start")(update, make_context()))
    assert "ready" in texts(update.message)[0]


def test_help_handler() -> None:
    app = _build()
    update = make_update()
    run(handler(app, "help")(update, make_context()))
    assert texts(update.message)[0] == HELP_TEXT


def test_status_handler() -> None:
    config = _config(
        scheduled_screener={
            "enabled": True,
            "times": ["16:00"],
            "commands": [{"label": "t", "command": ["true"]}],
        },
        alerts={"enabled": True, "interval_minutes": 30},
    )
    app = _build(config=config)
    update = make_update()
    run(handler(app, "status")(update, make_context()))
    text = texts(update.message)[0]
    assert "Configured holdings: 2" in text
    assert "enabled at 16:00" in text
    assert "every 30m" in text


def test_handler_blocks_unauthorized_chat() -> None:
    app = _build()
    update = make_update(chat_id=999)
    run(handler(app, "status")(update, make_context()))
    update.message.reply_text.assert_awaited_once_with("Unauthorized chat.")


# --- check_portfolio -------------------------------------------------------


def _holding_status(close=100.0):
    item = PortfolioItem(symbol="AAPL", market="us", ruleset="x")
    status = TechnicalStatus(item=item, ticker="AAPL", close=close)
    status.entry = RuleStatus(True)
    status.exit = RuleStatus(False)
    return status


def test_check_portfolio_sends_report() -> None:
    app = _build(technical=StubTechnical(statuses=[_holding_status()]))
    update = make_update()
    run(handler(app, "check_portfolio")(update, make_context()))
    sent = texts(update.message)
    assert sent[0] == "Checking portfolio..."
    assert len(sent) >= 2


def test_check_portfolio_reports_failure() -> None:
    app = _build(technical=StubTechnical(raises=True))
    update = make_update()
    run(handler(app, "check_portfolio")(update, make_context()))
    assert "Portfolio check failed. See logs." in texts(update.message)


def test_check_portfolio_no_message_is_noop() -> None:
    app = _build()
    update = SimpleNamespace(
        effective_chat=SimpleNamespace(id=1), message=None, callback_query=None
    )
    run(handler(app, "check_portfolio")(update, make_context()))  # must not raise


# --- run / run_all ---------------------------------------------------------


def test_run_handler_with_query() -> None:
    screener = StubScreener(report="<b>Changes</b>")
    app = _build(screener=screener)
    update = make_update()
    context = make_context(args=["india", "ema"])
    run(handler(app, "run")(update, context))
    assert screener.calls == [("india ema", False)]
    assert "india ema" in texts(update.message)[0]
    context.bot.send_message.assert_awaited()


def test_run_handler_without_args() -> None:
    screener = StubScreener()
    app = _build(screener=screener)
    update = make_update()
    run(handler(app, "run")(update, make_context()))
    assert screener.calls == [(None, False)]
    assert texts(update.message)[0] == "Running screener changes..."


def test_run_handler_reports_failure() -> None:
    app = _build(screener=StubScreener(raises=True))
    update = make_update()
    run(handler(app, "run")(update, make_context()))
    assert "Screener run failed. See logs." in texts(update.message)


def test_run_all_handler_with_query() -> None:
    screener = StubScreener()
    app = _build(screener=screener)
    update = make_update()
    run(handler(app, "run_all")(update, make_context(args=["india"])))
    assert screener.calls == [("india", True)]
    assert "india" in texts(update.message)[0]


def test_run_all_handler_without_args_and_failure() -> None:
    app = _build(screener=StubScreener(raises=True))
    update = make_update()
    run(handler(app, "run_all")(update, make_context()))
    sent = texts(update.message)
    assert sent[0] == "Running full screener..."
    assert "Screener run failed. See logs." in sent


# --- stock -----------------------------------------------------------------


def test_stock_handler_unauthorized() -> None:
    app = _build()
    update = make_update(chat_id=999)
    run(handler(app, "stock")(update, make_context(args=["AAPL"])))
    update.message.reply_text.assert_awaited_once_with("Unauthorized chat.")


def test_stock_handler_usage_without_args() -> None:
    app = _build()
    update = make_update()
    run(handler(app, "stock")(update, make_context()))
    assert "Usage:" in texts(update.message)[0]


def test_stock_handler_sends_detail_with_market_hint() -> None:
    detail = DetailStatus(symbol="AAPL", market="us", close=190.0)
    app = _build(technical=StubTechnical(detail=detail))
    update = make_update()
    run(handler(app, "stock")(update, make_context(args=["AAPL", "us"])))
    sent = texts(update.message)
    assert sent[0] == "Fetching AAPL..."
    assert any("AAPL" in t for t in sent[1:])
    update.message.reply_photo.assert_not_awaited()


def _chart_bars():
    idx = pd.date_range("2025-01-01", periods=30)
    close = pd.Series([1.5] * 30, index=idx, dtype=float)
    return pd.DataFrame(
        {
            "open": close,
            "high": close + 1,
            "low": close - 1,
            "close": close,
            "volume": 100.0,
        },
        index=idx,
    )


def test_stock_handler_sends_chart(monkeypatch) -> None:
    monkeypatch.setattr(botmod, "render_price_chart", lambda bars, symbol: b"PNGDATA")
    detail = DetailStatus(symbol="AAPL", market="us", close=1.5)
    app = _build(
        technical=StubTechnical(detail=detail, bars=("us", "AAPL", _chart_bars()))
    )
    update = make_update()
    run(handler(app, "stock")(update, make_context(args=["aapl"])))
    update.message.reply_photo.assert_awaited_once()
    assert update.message.reply_photo.await_args.kwargs["photo"] == b"PNGDATA"


def test_stock_handler_detail_failure() -> None:
    app = _build(technical=StubTechnical(raises=True))
    update = make_update()
    run(handler(app, "stock")(update, make_context(args=["AAPL"])))
    assert "Stock lookup failed. See logs." in texts(update.message)


def test_stock_chart_render_failure_is_swallowed(monkeypatch) -> None:
    def boom(bars, symbol):
        raise RuntimeError("render fail")

    monkeypatch.setattr(botmod, "render_price_chart", boom)
    detail = DetailStatus(symbol="AAPL", market="us", close=1.5)
    app = _build(
        technical=StubTechnical(detail=detail, bars=("us", "AAPL", _chart_bars()))
    )
    update = make_update()
    run(handler(app, "stock")(update, make_context(args=["AAPL"])))
    update.message.reply_photo.assert_not_awaited()
    assert any("AAPL" in t for t in texts(update.message))


def test_stock_send_chart_failure_is_swallowed(monkeypatch) -> None:
    monkeypatch.setattr(botmod, "render_price_chart", lambda bars, symbol: b"PNG")
    detail = DetailStatus(symbol="AAPL", market="us", close=1.5)
    app = _build(
        technical=StubTechnical(detail=detail, bars=("us", "AAPL", _chart_bars()))
    )
    update = make_update()
    update.message.reply_photo.side_effect = RuntimeError("send fail")
    run(handler(app, "stock")(update, make_context(args=["AAPL"])))
    assert any("AAPL" in t for t in texts(update.message))


# --- alerts ----------------------------------------------------------------


def test_alerts_command_unauthorized() -> None:
    app = _build()
    update = make_update(chat_id=999)
    run(handler(app, "alerts")(update, make_context()))
    update.message.reply_text.assert_awaited_once_with("Unauthorized chat.")


def test_alerts_command_reports_changes() -> None:
    app = _build(alert=StubAlert(report="<b>Alerts</b> changed"))
    update = make_update()
    run(handler(app, "alerts")(update, make_context()))
    sent = texts(update.message)
    assert sent[0] == "Checking for alerts..."
    assert any("Alerts" in t for t in sent[1:])


def test_alerts_command_no_changes() -> None:
    app = _build(alert=StubAlert(report=None))
    update = make_update()
    run(handler(app, "alerts")(update, make_context()))
    assert "No changes since last check." in texts(update.message)


def test_alerts_command_failure() -> None:
    app = _build(alert=StubAlert(raises=True))
    update = make_update()
    run(handler(app, "alerts")(update, make_context()))
    assert "Alert check failed. See logs." in texts(update.message)


def test_alerts_overlap_guard_skips_concurrent_run(caplog) -> None:
    started = threading.Event()
    release = threading.Event()

    class SlowAlert(StubAlert):
        def __init__(self):
            super().__init__(report=None)
            self.calls = 0

        def evaluate(self):
            self.calls += 1
            started.set()
            release.wait(timeout=5)
            return None

    alert = SlowAlert()
    app = _build(alert=alert)

    async def scenario():
        first = make_update()
        task = asyncio.create_task(handler(app, "alerts")(first, make_context()))
        await asyncio.to_thread(started.wait, 5)  # first run holds the lock
        second = make_update()
        await handler(app, "alerts")(second, make_context())
        release.set()
        await task
        return second

    with caplog.at_level(logging.WARNING):
        second = run(scenario())

    assert alert.calls == 1  # the overlapping run never evaluated
    assert "Alert check already running." in texts(second.message)
    assert any(
        "previous run still in progress" in record.getMessage()
        for record in caplog.records
    )


# --- detail callback -------------------------------------------------------


def test_detail_callback_sends_detail() -> None:
    detail = DetailStatus(symbol="AAPL", market="us", close=10.0)
    app = _build(technical=StubTechnical(detail=detail))
    update = make_update(callback_data="d|us|AAPL")
    run(callback_handler(app)(update, make_context()))
    update.callback_query.answer.assert_awaited()
    assert update.callback_query.message.reply_text.await_count >= 1


def test_detail_callback_unauthorized() -> None:
    app = _build()
    update = make_update(chat_id=999, callback_data="d|us|AAPL")
    run(callback_handler(app)(update, make_context()))
    update.callback_query.answer.assert_awaited_once_with(
        "Unauthorized chat.", show_alert=True
    )


def test_detail_callback_none_query_is_noop() -> None:
    app = _build()
    update = SimpleNamespace(
        effective_chat=SimpleNamespace(id=1), message=None, callback_query=None
    )
    run(callback_handler(app)(update, make_context()))  # must not raise


def test_detail_callback_bad_data_is_ignored() -> None:
    app = _build()
    update = make_update(callback_data="garbage")
    run(callback_handler(app)(update, make_context()))
    update.callback_query.answer.assert_awaited()
    update.callback_query.message.reply_text.assert_not_awaited()


def test_detail_callback_without_message() -> None:
    app = _build()
    cq = SimpleNamespace(answer=AsyncMock(), data="d|us|AAPL", message=None)
    update = SimpleNamespace(
        effective_chat=SimpleNamespace(id=1), message=None, callback_query=cq
    )
    run(callback_handler(app)(update, make_context()))
    cq.answer.assert_awaited()


# --- scheduling: standalone branches ---------------------------------------


def test_schedule_portfolio_jobs_without_queue() -> None:
    _schedule_portfolio_jobs(SimpleNamespace(job_queue=None), _config(), AsyncMock())


def test_schedule_portfolio_refresh_jobs_without_queue() -> None:
    _schedule_portfolio_refresh_jobs(
        SimpleNamespace(job_queue=None), _config(), AsyncMock()
    )


def test_schedule_alert_jobs_disabled() -> None:
    config = _config(alerts={"enabled": False})
    app = SimpleNamespace(job_queue=FakeJobQueue())
    _schedule_alert_jobs(app, config, AsyncMock())
    assert app.job_queue.repeating == []


def test_schedule_alert_jobs_without_queue() -> None:
    _schedule_alert_jobs(SimpleNamespace(job_queue=None), _config(), AsyncMock())


def test_schedule_screener_jobs_disabled() -> None:
    config = _config(scheduled_screener={"enabled": False})
    app = SimpleNamespace(job_queue=FakeJobQueue())
    _schedule_screener_jobs(app, config, ScheduledScreenerService(config))
    assert app.job_queue.daily == []


def test_schedule_screener_jobs_without_queue() -> None:
    config = _config(
        scheduled_screener={
            "enabled": True,
            "times": ["16:00"],
            "commands": [{"label": "t", "command": ["true"]}],
        }
    )
    _schedule_screener_jobs(
        SimpleNamespace(job_queue=None), config, ScheduledScreenerService(config)
    )


def test_register_commands() -> None:
    app = SimpleNamespace(bot=SimpleNamespace(set_my_commands=AsyncMock()))
    run(_register_commands(app))
    app.bot.set_my_commands.assert_awaited_once_with(BOT_COMMANDS)


def test_scheduled_status_variants() -> None:
    assert (
        _scheduled_status(_config(scheduled_screener={"enabled": False})) == "disabled"
    )
    assert (
        _scheduled_status(_config(scheduled_screener={"enabled": True}))
        == "enabled, no times configured"
    )
    enabled = _config(scheduled_screener={"enabled": True, "times": ["16:00", "02:30"]})
    assert _scheduled_status(enabled) == "enabled at 16:00, 02:30"


def test_alerts_status_variants() -> None:
    assert _alerts_status(_config(alerts={"enabled": False})) == "disabled"
    assert (
        _alerts_status(_config(alerts={"enabled": True, "interval_minutes": 45}))
        == "enabled, every 45m"
    )


# --- scheduled screener callback (standalone) ------------------------------


def test_scheduled_screener_callback_missing_service() -> None:
    context = SimpleNamespace(
        job=SimpleNamespace(data="not a service"),
        bot=SimpleNamespace(send_message=AsyncMock()),
    )
    run(_scheduled_screener_callback(context))
    context.bot.send_message.assert_not_awaited()


def test_scheduled_screener_callback_handles_failure(monkeypatch, tmp_path) -> None:
    config = _config(
        scheduled_screener={"commands": [{"label": "t", "command": ["true"]}]}
    )
    service = ScheduledScreenerService(config, tmp_path / "s.json")

    async def boom(*args, **kwargs):
        raise RuntimeError("send failed")

    monkeypatch.setattr(botmod, "send_screener_report", boom)
    context = SimpleNamespace(
        job=SimpleNamespace(data=service), bot=SimpleNamespace(send_message=AsyncMock())
    )
    run(_scheduled_screener_callback(context))  # must swallow the failure


# --- post_init wires + runs every scheduled callback -----------------------


def test_post_init_schedules_and_invokes_callbacks(monkeypatch, tmp_path) -> None:
    config = _config(
        scheduled_screener={
            "enabled": True,
            "times": ["16:00", "02:30"],
            "commands": [
                {
                    "label": "India EMA",
                    "command": [
                        sys.executable,
                        "-c",
                        "print('name,close,change,setup_score');print('AAA,1,1,1')",
                    ],
                }
            ],
        },
        alerts={"enabled": True, "interval_minutes": 30},
    )
    real_screener = ScheduledScreenerService(config, tmp_path / "snap.json")
    app = _build(
        config=config,
        technical=StubTechnical(statuses=[_holding_status()]),
        screener=real_screener,
        alert=StubAlert(report="<b>Alert</b>"),
    )

    fake_jq = FakeJobQueue()
    app._job_queue = fake_jq
    monkeypatch.setattr(botmod, "_register_commands", AsyncMock())

    run(app.post_init(app))

    botmod._register_commands.assert_awaited_once()
    daily_names = {job.name for job in fake_jq.daily}
    assert "scheduled-screener-16:00" in daily_names
    assert "scheduled-screener-02:30" in daily_names
    assert "portfolio-refresh" in daily_names
    assert "scheduled-portfolio-check" in daily_names
    assert [job.name for job in fake_jq.repeating] == ["portfolio-alerts"]

    # scheduled screener callback
    screener_job = next(
        j for j in fake_jq.daily if j.name == "scheduled-screener-16:00"
    )
    sctx = SimpleNamespace(
        bot=SimpleNamespace(send_message=AsyncMock()),
        job=SimpleNamespace(data=screener_job.data),
    )
    run(screener_job.callback(sctx))
    sctx.bot.send_message.assert_awaited()

    # scheduled Turso portfolio refresh
    refresh_job = next(j for j in fake_jq.daily if j.name == "portfolio-refresh")
    rctx = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))
    run(refresh_job.callback(rctx))
    assert [item.symbol for item in config.portfolio] == ["MSFT"]
    rctx.bot.send_message.assert_not_awaited()

    # scheduled portfolio check
    portfolio_job = next(
        j for j in fake_jq.daily if j.name == "scheduled-portfolio-check"
    )
    pctx = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))
    run(portfolio_job.callback(pctx))
    pctx.bot.send_message.assert_awaited()

    # scheduled alert check
    alert_job = fake_jq.repeating[0]
    actx = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))
    run(alert_job.callback(actx))
    actx.bot.send_message.assert_awaited()


def test_scheduled_portfolio_check_handles_failure(monkeypatch, tmp_path) -> None:
    config = _config(
        scheduled_screener={
            "enabled": True,
            "times": ["16:00"],
            "commands": [{"label": "t", "command": ["true"]}],
        }
    )
    app = _build(config=config, technical=StubTechnical(raises=True))
    fake_jq = FakeJobQueue()
    app._job_queue = fake_jq
    monkeypatch.setattr(botmod, "_register_commands", AsyncMock())
    run(app.post_init(app))

    portfolio_job = next(
        j for j in fake_jq.daily if j.name == "scheduled-portfolio-check"
    )
    pctx = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))
    run(portfolio_job.callback(pctx))  # swallows failure
    pctx.bot.send_message.assert_not_awaited()


def test_scheduled_alert_check_handles_failure(monkeypatch) -> None:
    # alert raising -> swallowed; no message sent
    app = _build(alert=StubAlert(raises=True))
    fake_jq = FakeJobQueue()
    app._job_queue = fake_jq
    monkeypatch.setattr(botmod, "_register_commands", AsyncMock())
    run(app.post_init(app))
    alert_job = fake_jq.repeating[0]
    actx = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))
    run(alert_job.callback(actx))
    actx.bot.send_message.assert_not_awaited()


# --- admin error notifications ----------------------------------------------


def test_admin_notifier_fires_and_throttles() -> None:
    config = _config(telegram={"allowed_chat_ids": [1], "admin_chat_id": 777})
    notifier = botmod._AdminNotifier(config)
    bot = SimpleNamespace(send_message=AsyncMock())

    async def scenario():
        await notifier.notify(bot, "portfolio-alerts", RuntimeError("boom"))
        await notifier.notify(bot, "portfolio-alerts", RuntimeError("boom"))
        await notifier.notify(bot, "scheduled-screener", ValueError("other"))

    run(scenario())
    # Second portfolio-alerts failure within the hour is throttled; the other
    # job has its own throttle bucket.
    assert bot.send_message.await_count == 2
    first = bot.send_message.await_args_list[0].kwargs
    assert first["chat_id"] == 777
    assert "portfolio-alerts" in first["text"]
    assert "RuntimeError" in first["text"]


def test_admin_notifier_unthrottles_after_an_hour(monkeypatch) -> None:
    now = {"value": 1000.0}
    monkeypatch.setattr(botmod, "monotonic", lambda: now["value"])
    config = _config(telegram={"allowed_chat_ids": [1], "admin_chat_id": 777})
    notifier = botmod._AdminNotifier(config)
    bot = SimpleNamespace(send_message=AsyncMock())
    run(notifier.notify(bot, "job", RuntimeError("a")))
    now["value"] += 3601.0
    run(notifier.notify(bot, "job", RuntimeError("b")))
    assert bot.send_message.await_count == 2


def test_admin_notifier_noop_without_chat_id() -> None:
    notifier = botmod._AdminNotifier(_config())
    bot = SimpleNamespace(send_message=AsyncMock())
    run(notifier.notify(bot, "job", RuntimeError("boom")))
    bot.send_message.assert_not_awaited()


def test_admin_notifier_send_failure_is_swallowed() -> None:
    config = _config(telegram={"allowed_chat_ids": [1], "admin_chat_id": 777})
    notifier = botmod._AdminNotifier(config)
    bot = SimpleNamespace(send_message=AsyncMock(side_effect=RuntimeError("down")))
    run(notifier.notify(bot, "job", RuntimeError("boom")))  # must not raise


def test_scheduled_alert_failure_notifies_admin(monkeypatch) -> None:
    config = _config(telegram={"allowed_chat_ids": [1], "admin_chat_id": 777})
    app = _build(config=config, alert=StubAlert(raises=True))
    fake_jq = FakeJobQueue()
    app._job_queue = fake_jq
    monkeypatch.setattr(botmod, "_register_commands", AsyncMock())
    run(app.post_init(app))
    alert_job = fake_jq.repeating[0]
    actx = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))
    run(alert_job.callback(actx))
    actx.bot.send_message.assert_awaited_once()
    kwargs = actx.bot.send_message.await_args.kwargs
    assert kwargs["chat_id"] == 777
    assert "portfolio-alerts" in kwargs["text"]
    assert "RuntimeError" in kwargs["text"]


def test_scheduled_alert_check_with_no_report(monkeypatch) -> None:
    # evaluate() returning None -> early return, no message sent
    app = _build(alert=StubAlert(report=None))
    fake_jq = FakeJobQueue()
    app._job_queue = fake_jq
    monkeypatch.setattr(botmod, "_register_commands", AsyncMock())
    run(app.post_init(app))
    alert_job = fake_jq.repeating[0]
    actx = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))
    run(alert_job.callback(actx))
    actx.bot.send_message.assert_not_awaited()


# --- conviction / seasonality / uvol / chart / size --------------------------


def _conviction_card():
    from datetime import date

    from screener.conviction import ConvictionCard, PillarResult

    return ConvictionCard(
        symbol="AAPL",
        market="us",
        as_of=date(2026, 7, 9),
        composite=68.4,
        pillars=[
            PillarResult(
                name="trend", score=80.0, evidence="EMA stack 4/4", status="ok"
            ),
            PillarResult(name="risk", status="skipped", reason="no pledge data"),
        ],
    )


def _seasonality_report():
    from datetime import date

    from screener.seasonality import GroupStats, SeasonalityReport

    stats = GroupStats(
        label="Jan",
        count=5,
        mean=0.021,
        median=0.015,
        win_rate=0.8,
        best=0.1,
        worst=-0.05,
    )
    return SeasonalityReport(
        ticker="AAPL",
        start=date(2016, 1, 4),
        end=date(2026, 7, 9),
        monthly=[stats],
        turn_of_month=[],
        day_of_week=[],
    )


def _uvol_event():
    from datetime import date

    from screener.unusual_volume.detector import Event

    return Event(
        symbol="AAPL",
        date=date(2026, 7, 9),
        close=190.0,
        pct_change=2.5,
        volume=9_000_000.0,
        avg_volume_20d=3_000_000.0,
        rvol=3.0,
        rvol_5d=2.8,
        rvol_50d=2.5,
        rvol_90d=2.2,
        z_score=3.4,
        pct_rank_252d=0.99,
        direction="BUYING",
        strength="HIGH",
    )


def test_new_commands_are_registered() -> None:
    for fragment in ("/conviction", "/seasonality", "/uvol", "/chart", "/size"):
        assert fragment in HELP_TEXT
    names = {command.command for command in BOT_COMMANDS}
    assert {"conviction", "seasonality", "uvol", "chart", "size"} <= names
    app = _build()
    for command in ("conviction", "seasonality", "uvol", "chart", "size"):
        assert handler(app, command) is not None


def test_conviction_usage_without_args() -> None:
    app = _build()
    update = make_update()
    run(handler(app, "conviction")(update, make_context()))
    assert "Usage: /conviction" in texts(update.message)[0]


def test_conviction_rejects_unknown_token() -> None:
    insights = StubInsights(card=_conviction_card())
    app = _build(insights=insights)
    update = make_update()
    run(handler(app, "conviction")(update, make_context(args=["AAPL", "bogus"])))
    assert "Usage: /conviction" in texts(update.message)[0]
    assert insights.calls == []


def test_conviction_sends_card() -> None:
    insights = StubInsights(card=_conviction_card())
    app = _build(insights=insights)
    update = make_update()
    run(handler(app, "conviction")(update, make_context(args=["aapl"])))
    sent = texts(update.message)
    assert sent[0] == "Computing conviction for AAPL..."
    assert insights.calls == [("conviction", "AAPL", "us")]
    body = "\n".join(sent[1:])
    assert "Composite: 68.4/100" in body
    assert "skipped: no pledge data" in body


def test_conviction_market_token_overrides_inference() -> None:
    insights = StubInsights(card=_conviction_card())
    app = _build(insights=insights)
    update = make_update()
    run(handler(app, "conviction")(update, make_context(args=["TCS", "india"])))
    assert insights.calls == [("conviction", "TCS", "india")]


def test_conviction_failure_reports_error() -> None:
    app = _build(insights=StubInsights(raises=True))
    update = make_update()
    run(handler(app, "conviction")(update, make_context(args=["AAPL"])))
    assert "Conviction check failed. See logs." in texts(update.message)


def test_seasonality_sends_report() -> None:
    insights = StubInsights(seasonality=_seasonality_report())
    app = _build(insights=insights)
    update = make_update()
    run(handler(app, "seasonality")(update, make_context(args=["AAPL"])))
    sent = texts(update.message)
    assert sent[0] == "Computing seasonality for AAPL..."
    body = "\n".join(sent[1:])
    assert "Seasonality — AAPL" in body
    assert "Jan" in body


def test_seasonality_usage_and_no_data() -> None:
    app = _build(insights=StubInsights(seasonality=None))
    update = make_update()
    run(handler(app, "seasonality")(update, make_context()))
    assert "Usage: /seasonality" in texts(update.message)[0]

    update = make_update()
    run(handler(app, "seasonality")(update, make_context(args=["AAPL"])))
    assert "No price data available for AAPL." in texts(update.message)


def test_seasonality_failure_reports_error() -> None:
    app = _build(insights=StubInsights(raises=True))
    update = make_update()
    run(handler(app, "seasonality")(update, make_context(args=["AAPL"])))
    assert "Seasonality check failed. See logs." in texts(update.message)


def test_uvol_sends_reading() -> None:
    insights = StubInsights(event=_uvol_event())
    app = _build(insights=insights)
    update = make_update()
    run(handler(app, "uvol")(update, make_context(args=["aapl", "us"])))
    sent = texts(update.message)
    assert sent[0] == "Checking volume for AAPL..."
    assert insights.calls == [("uvol", "AAPL", "us")]
    body = "\n".join(sent[1:])
    assert "RVOL 20d:" in body and "3.0×" in body
    assert "Z-score 90d:</b> 3.4" in body
    assert "BUYING" in body


def test_uvol_without_event_and_usage() -> None:
    app = _build(insights=StubInsights(event=None))
    update = make_update()
    run(handler(app, "uvol")(update, make_context(args=["AAPL"])))
    assert any("No volume reading available" in t for t in texts(update.message))

    update = make_update()
    run(handler(app, "uvol")(update, make_context()))
    assert "Usage: /uvol" in texts(update.message)[0]


def test_uvol_failure_reports_error() -> None:
    app = _build(insights=StubInsights(raises=True))
    update = make_update()
    run(handler(app, "uvol")(update, make_context(args=["AAPL"])))
    assert "Volume check failed. See logs." in texts(update.message)


def test_chart_command_renders_default_period(monkeypatch) -> None:
    captured = {}

    def fake_render(bars, symbol, lookback=180):
        captured["symbol"] = symbol
        captured["lookback"] = lookback
        return b"PNGDATA"

    monkeypatch.setattr(botmod, "render_price_chart", fake_render)
    app = _build(technical=StubTechnical(bars=("us", "AAPL", _chart_bars())))
    update = make_update()
    run(handler(app, "chart")(update, make_context(args=["aapl"])))
    assert texts(update.message)[0] == "Rendering 6m chart for AAPL..."
    assert captured == {"symbol": "AAPL", "lookback": 126}
    update.message.reply_photo.assert_awaited_once()


def test_chart_command_period_and_market_tokens(monkeypatch) -> None:
    captured = {}

    def fake_render(bars, symbol, lookback=180):
        captured["lookback"] = lookback
        return b"PNGDATA"

    monkeypatch.setattr(botmod, "render_price_chart", fake_render)
    app = _build(technical=StubTechnical(bars=("india", "TCS.NS", _chart_bars())))
    update = make_update()
    run(handler(app, "chart")(update, make_context(args=["TCS", "3m", "india"])))
    assert captured["lookback"] == 63
    update.message.reply_photo.assert_awaited_once()


def test_chart_command_usage_and_bad_token() -> None:
    app = _build()
    update = make_update()
    run(handler(app, "chart")(update, make_context()))
    assert "Usage: /chart" in texts(update.message)[0]

    update = make_update()
    run(handler(app, "chart")(update, make_context(args=["AAPL", "2w"])))
    assert "Usage: /chart" in texts(update.message)[0]


def test_chart_command_no_data() -> None:
    app = _build(technical=StubTechnical(bars=(None, None, None)))
    update = make_update()
    run(handler(app, "chart")(update, make_context(args=["AAPL"])))
    assert "No price data available for AAPL." in texts(update.message)


def test_chart_command_render_failure(monkeypatch) -> None:
    def boom(bars, symbol, lookback=180):
        raise RuntimeError("render fail")

    monkeypatch.setattr(botmod, "render_price_chart", boom)
    app = _build(technical=StubTechnical(bars=("us", "AAPL", _chart_bars())))
    update = make_update()
    run(handler(app, "chart")(update, make_context(args=["AAPL"])))
    assert "Chart failed. See logs." in texts(update.message)


def test_chart_command_send_failure(monkeypatch) -> None:
    monkeypatch.setattr(botmod, "render_price_chart", lambda *a, **k: b"PNG")
    app = _build(technical=StubTechnical(bars=("us", "AAPL", _chart_bars())))
    update = make_update()
    update.message.reply_photo.side_effect = RuntimeError("send fail")
    run(handler(app, "chart")(update, make_context(args=["AAPL"])))
    assert "Chart failed. See logs." in texts(update.message)


def test_size_command_happy_path() -> None:
    detail = DetailStatus(symbol="AAPL", market="us", close=100.0, atr14=2.5)
    app = _build(technical=StubTechnical(detail=detail))
    update = make_update()
    run(handler(app, "size")(update, make_context(args=["aapl", "90"])))
    sent = texts(update.message)
    assert sent[0] == "Sizing AAPL..."
    body = "\n".join(sent[1:])
    assert "Shares:</b> 1,000" in body
    assert "(10.0% of capital)" in body
    assert "ATR 14:" in body


def test_size_command_custom_risk_and_capital() -> None:
    detail = DetailStatus(symbol="AAPL", market="us", close=100.0)
    app = _build(technical=StubTechnical(detail=detail))
    update = make_update()
    run(
        handler(app, "size")(
            update, make_context(args=["AAPL", "95", "risk=2", "capital=50000"])
        )
    )
    body = "\n".join(texts(update.message)[1:])
    # budget 1,000 / risk-per-share 5 -> 200 shares
    assert "Shares:</b> 200" in body


def test_size_command_validation() -> None:
    detail = DetailStatus(symbol="AAPL", market="us", close=100.0)
    app = _build(technical=StubTechnical(detail=detail))

    update = make_update()
    run(handler(app, "size")(update, make_context(args=["AAPL"])))
    assert "Usage: /size" in texts(update.message)[0]

    update = make_update()
    run(handler(app, "size")(update, make_context(args=["AAPL", "-5"])))
    assert "STOP must be a positive number." in texts(update.message)

    update = make_update()
    run(handler(app, "size")(update, make_context(args=["AAPL", "90", "risk=0"])))
    assert "risk must be a positive percent below 100." in texts(update.message)

    update = make_update()
    run(handler(app, "size")(update, make_context(args=["AAPL", "90", "capital=x"])))
    assert "capital must be a positive number." in texts(update.message)

    update = make_update()
    run(handler(app, "size")(update, make_context(args=["AAPL", "90", "bogus"])))
    assert "Usage: /size" in texts(update.message)[0]

    update = make_update()
    run(handler(app, "size")(update, make_context(args=["AAPL", "120"])))
    assert any(
        "STOP must be below the current price" in t for t in texts(update.message)
    )


def test_size_command_no_price_data() -> None:
    detail = DetailStatus(symbol="AAPL", error="No price data available")
    app = _build(technical=StubTechnical(detail=detail))
    update = make_update()
    run(handler(app, "size")(update, make_context(args=["AAPL", "90"])))
    assert "No price data available for AAPL." in texts(update.message)


def test_size_command_failure_reports_error() -> None:
    app = _build(technical=StubTechnical(raises=True))
    update = make_update()
    run(handler(app, "size")(update, make_context(args=["AAPL", "90"])))
    assert "Position sizing failed. See logs." in texts(update.message)


# --- watchlist commands ------------------------------------------------------


def test_watchlist_commands_are_registered() -> None:
    for fragment in ("/watch", "/unwatch", "/watchlist"):
        assert fragment in HELP_TEXT
    names = {command.command for command in BOT_COMMANDS}
    assert {"watch", "unwatch", "watchlist"} <= names
    app = _build()
    for command in ("watch", "unwatch", "watchlist"):
        assert handler(app, command) is not None


def test_paper_metrics_command_formats_benchmark_line(monkeypatch) -> None:
    class Fetcher:
        def fetch(self, tickers, start, end):
            index = pd.date_range("2025-01-01", periods=2)
            return {tickers[0]: pd.DataFrame({"close": [100.0, 110.0]}, index=index)}

    technical = StubTechnical()
    technical.price_fetcher = Fetcher()
    monkeypatch.setattr(botmod, "render_equity_curve", lambda curves: None)
    app = _build(technical=technical, paper=StubPaper())
    update = make_update()
    run(handler(app, "paper_metrics")(update, make_context(args=["us-paper"])))
    body = "\n".join(texts(update.message))
    assert "Portfolio vs S&amp;P 500: +12.00% vs +10.00%" in body


def test_watch_adds_and_infers_market() -> None:
    wl = StubWatchlist()
    app = _build(watchlist=wl)
    update = make_update()
    run(handler(app, "watch")(update, make_context(args=["aapl"])))
    assert wl.add_calls == [("AAPL", "us")]
    assert "Watching AAPL (us)" in texts(update.message)[0]


def test_watch_with_market_token() -> None:
    wl = StubWatchlist()
    app = _build(watchlist=wl)
    update = make_update()
    run(handler(app, "watch")(update, make_context(args=["tcs", "india"])))
    assert wl.add_calls == [("TCS", "india")]


def test_watch_duplicate_is_reported() -> None:
    wl = StubWatchlist(entries=[{"symbol": "AAPL", "market": "us"}])
    app = _build(watchlist=wl)
    update = make_update()
    run(handler(app, "watch")(update, make_context(args=["AAPL"])))
    assert "already on the watchlist" in texts(update.message)[0]


def test_watch_usage_and_bad_token() -> None:
    app = _build()
    update = make_update()
    run(handler(app, "watch")(update, make_context()))
    assert "Usage: /watch" in texts(update.message)[0]

    update = make_update()
    run(handler(app, "watch")(update, make_context(args=["AAPL", "bogus"])))
    assert "Usage: /watch" in texts(update.message)[0]


def test_watch_reports_store_failure() -> None:
    app = _build(watchlist=StubWatchlist(raises=True))
    update = make_update()
    run(handler(app, "watch")(update, make_context(args=["AAPL"])))
    assert "Watchlist update failed. See logs." in texts(update.message)


def test_watch_unauthorized() -> None:
    wl = StubWatchlist()
    app = _build(watchlist=wl)
    update = make_update(chat_id=999)
    run(handler(app, "watch")(update, make_context(args=["AAPL"])))
    update.message.reply_text.assert_awaited_once_with("Unauthorized chat.")
    assert wl.add_calls == []


def test_unwatch_removes_present_symbol() -> None:
    wl = StubWatchlist(entries=[{"symbol": "AAPL", "market": "us"}])
    app = _build(watchlist=wl)
    update = make_update()
    run(handler(app, "unwatch")(update, make_context(args=["aapl"])))
    assert wl.remove_calls == ["AAPL"]
    assert "Removed AAPL" in texts(update.message)[0]


def test_unwatch_absent_symbol() -> None:
    app = _build(watchlist=StubWatchlist())
    update = make_update()
    run(handler(app, "unwatch")(update, make_context(args=["ZZZ"])))
    assert "not on the watchlist" in texts(update.message)[0]


def test_unwatch_usage_without_args() -> None:
    app = _build()
    update = make_update()
    run(handler(app, "unwatch")(update, make_context()))
    assert "Usage: /unwatch" in texts(update.message)[0]


def test_watchlist_lists_one_line_quotes() -> None:
    wl = StubWatchlist(entries=[{"symbol": "AAPL", "market": "us"}])
    detail = DetailStatus(
        symbol="AAPL", market="us", close=190.0, daily_change_pct=1.25
    )
    app = _build(watchlist=wl, technical=StubTechnical(detail=detail))
    update = make_update()
    run(handler(app, "watchlist")(update, make_context()))
    sent = texts(update.message)
    assert sent[0] == "Fetching watchlist..."
    body = "\n".join(sent[1:])
    assert "AAPL" in body and "190.00" in body and "+1.25%" in body


def test_watchlist_empty_message() -> None:
    app = _build(watchlist=StubWatchlist())
    update = make_update()
    run(handler(app, "watchlist")(update, make_context()))
    assert any("Watchlist is empty" in t for t in texts(update.message))


def test_watchlist_handles_missing_quote_data() -> None:
    wl = StubWatchlist(entries=[{"symbol": "AAPL", "market": "us"}])
    detail = DetailStatus(symbol="AAPL", market="us", error="No price data available")
    app = _build(watchlist=wl, technical=StubTechnical(detail=detail))
    update = make_update()
    run(handler(app, "watchlist")(update, make_context()))
    assert any("no data" in t for t in texts(update.message))


def test_watchlist_reports_store_failure() -> None:
    app = _build(watchlist=StubWatchlist(raises=True))
    update = make_update()
    run(handler(app, "watchlist")(update, make_context()))
    assert "Watchlist check failed. See logs." in texts(update.message)


# --- alert inline keyboards --------------------------------------------------


def test_alerts_command_attaches_action_keyboard() -> None:
    app = _build(alert=StubAlert(report="<b>Alerts</b> changed"))
    update = make_update()
    run(handler(app, "alerts")(update, make_context()))
    markups = [
        call.kwargs.get("reply_markup")
        for call in update.message.reply_text.await_args_list
    ]
    assert any(markup is not None for markup in markups)


def test_alerts_command_includes_watchlist_alerts() -> None:
    alert = StubAlert(report=None, watch_report="<b>Watchlist</b> up")
    wl = StubWatchlist(entries=[{"symbol": "TSLA", "market": "us"}])
    app = _build(alert=alert, watchlist=wl)
    update = make_update()
    run(handler(app, "alerts")(update, make_context()))
    sent = texts(update.message)
    assert any("Watchlist" in t for t in sent)
    assert alert.watchlist_calls  # evaluate_watchlist was invoked


def test_alert_keyboard_caps_and_pairs_chart_detail() -> None:
    changed = [(f"S{i}", "us") for i in range(10)]
    rows = botmod._alert_keyboard(changed).inline_keyboard
    assert len(rows) == botmod._ALERT_BUTTON_LIMIT
    assert len(rows[0]) == 2
    assert rows[0][0].callback_data.startswith("c|us|S0")
    assert rows[0][1].callback_data.startswith("d|us|S0")


def test_alert_keyboard_empty_is_none() -> None:
    assert botmod._alert_keyboard([]) is None


def test_alert_keyboard_adds_raise_stop_only_for_open_position() -> None:
    rows = botmod._alert_keyboard(
        [("AAPL", "us"), ("TSLA", "us")], {("AAPL", "us")}
    ).inline_keyboard
    assert len(rows[0]) == 3
    assert rows[0][2].callback_data == "rs|us|AAPL"
    assert len(rows[1]) == 2


# --- screener delta keyboard -------------------------------------------------


def test_screener_keyboard_caps_and_labels() -> None:
    service = SimpleNamespace(last_added=[(f"SYM{i}", "us") for i in range(8)])
    rows = botmod._screener_keyboard(service).inline_keyboard
    assert len(rows) == botmod._SCREENER_BUTTON_LIMIT
    assert rows[0][0].callback_data.startswith("w|us|SYM0")
    assert rows[0][1].callback_data.startswith("cv|us|SYM0")
    assert rows[0][2].callback_data.startswith("pb|us|SYM0")


def test_screener_keyboard_none_when_empty() -> None:
    assert botmod._screener_keyboard(SimpleNamespace(last_added=[])) is None
    assert botmod._screener_keyboard(SimpleNamespace()) is None


def test_callback_data_never_exceeds_64_bytes() -> None:
    long_symbol = "NSE:" + "X" * 90
    for action in ("c", "d", "w", "cv", "pb", "rs"):
        data = botmod._callback_data(action, "india", long_symbol)
        assert len(data.encode("utf-8")) <= 64


# --- unified callback dispatcher ---------------------------------------------


def test_callback_chart_path(monkeypatch) -> None:
    monkeypatch.setattr(botmod, "render_price_chart", lambda *a, **k: b"PNGDATA")
    app = _build(technical=StubTechnical(bars=("us", "AAPL", _chart_bars())))
    update = make_update(callback_data="c|us|AAPL")
    run(callback_handler(app)(update, make_context()))
    update.callback_query.answer.assert_awaited()
    update.callback_query.message.reply_photo.assert_awaited_once()


def test_callback_chart_no_data() -> None:
    app = _build(technical=StubTechnical(bars=(None, None, None)))
    update = make_update(callback_data="c|us|AAPL")
    run(callback_handler(app)(update, make_context()))
    assert any(
        "No price data available" in call.args[0]
        for call in update.callback_query.message.reply_text.await_args_list
    )


def test_callback_conviction_path() -> None:
    insights = StubInsights(card=_conviction_card())
    app = _build(insights=insights)
    update = make_update(callback_data="cv|us|AAPL")
    run(callback_handler(app)(update, make_context()))
    assert insights.calls == [("conviction", "AAPL", "us")]
    assert update.callback_query.message.reply_text.await_count >= 1


def test_callback_watch_path() -> None:
    wl = StubWatchlist()
    app = _build(watchlist=wl)
    update = make_update(callback_data="w|us|AAPL")
    run(callback_handler(app)(update, make_context()))
    assert wl.add_calls == [("AAPL", "us")]
    assert any(
        "Watching AAPL" in call.args[0]
        for call in update.callback_query.message.reply_text.await_args_list
    )


def test_callback_watch_infers_market_when_blank() -> None:
    wl = StubWatchlist()
    app = _build(watchlist=wl)
    update = make_update(callback_data="w||NSE:TCS")
    run(callback_handler(app)(update, make_context()))
    assert wl.add_calls == [("NSE:TCS", "india")]


def test_callback_paper_buy_success() -> None:
    paper = StubPaper()
    app = _build(paper=paper)
    update = make_update(callback_data="pb|us|AAPL")
    run(callback_handler(app)(update, make_context()))
    assert paper.buy_calls == [("AAPL", "us")]
    assert any(
        "Paper buy queued" in text for text in texts(update.callback_query.message)
    )


def test_callback_raise_stop_success_and_no_position() -> None:
    paper = StubPaper()
    app = _build(paper=paper)
    update = make_update(callback_data="rs|us|AAPL")
    run(callback_handler(app)(update, make_context()))
    assert paper.raise_calls == [("AAPL", "us")]
    assert any(
        "180.00 → 190.00" in text for text in texts(update.callback_query.message)
    )

    paper = StubPaper(raised={"ok": False, "reason": "No open paper position."})
    app = _build(paper=paper)
    update = make_update(callback_data="rs|us|AAPL")
    run(callback_handler(app)(update, make_context()))
    assert any(
        "No open paper position" in text
        for text in texts(update.callback_query.message)
    )


def test_callback_paper_actions_auth_reject_and_malformed() -> None:
    paper = StubPaper()
    app = _build(paper=paper)
    update = make_update(chat_id=999, callback_data="pb|us|AAPL")
    run(callback_handler(app)(update, make_context()))
    update.callback_query.answer.assert_awaited_once_with(
        "Unauthorized chat.", show_alert=True
    )
    assert paper.buy_calls == []

    update = make_update(callback_data="rs|us")
    run(callback_handler(app)(update, make_context()))
    update.callback_query.answer.assert_awaited()
    assert paper.raise_calls == []


def test_callback_malformed_two_parts_ignored() -> None:
    app = _build()
    update = make_update(callback_data="c|us")
    run(callback_handler(app)(update, make_context()))
    update.callback_query.answer.assert_awaited()
    update.callback_query.message.reply_text.assert_not_awaited()


def test_callback_unknown_action_ignored() -> None:
    app = _build()
    update = make_update(callback_data="zz|us|AAPL")
    run(callback_handler(app)(update, make_context()))
    update.callback_query.answer.assert_awaited()
    update.callback_query.message.reply_text.assert_not_awaited()


def test_callback_empty_symbol_ignored() -> None:
    app = _build()
    update = make_update(callback_data="d|us|")
    run(callback_handler(app)(update, make_context()))
    update.callback_query.answer.assert_awaited()
    update.callback_query.message.reply_text.assert_not_awaited()


# --- job watchdog + /status job health ---------------------------------------


def _fake_clock(start):
    state = {"now": start}

    def now():
        return state["now"]

    return state, now


def test_job_status_report_states() -> None:
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo

    tz = ZoneInfo("Asia/Kolkata")
    state, now = _fake_clock(datetime(2026, 7, 10, 12, 0, tzinfo=tz))
    watchdog = JobWatchdog("Asia/Kolkata", now=now)

    assert _job_status_report(watchdog) == "no scheduled jobs registered"

    watchdog.register_interval("alerts", 3600)
    watchdog.register_cron("portfolio", ["06:00"])
    report = _job_status_report(watchdog)
    assert "• alerts (every 60m): never ran" in report
    assert "• portfolio (daily at 06:00): never ran" in report

    watchdog.record("alerts", ok=True)
    watchdog.record("portfolio", ok=False)
    report = _job_status_report(watchdog)
    assert "✅ alerts (every 60m): last run 2026-07-10 12:00, ok" in report
    assert "❌ portfolio (daily at 06:00): last run 2026-07-10 12:00, failed" in report
    assert "overdue" not in report

    state["now"] += timedelta(hours=2)  # > 1.5x the 60m alert interval
    report = _job_status_report(watchdog)
    assert "✅ alerts (every 60m): last run 2026-07-10 12:00, ok ⚠️ overdue" in report


def test_status_handler_shows_job_health(monkeypatch) -> None:
    app = _build(technical=StubTechnical(statuses=[_holding_status()]))
    fake_jq = FakeJobQueue()
    app._job_queue = fake_jq
    monkeypatch.setattr(botmod, "_register_commands", AsyncMock())
    run(app.post_init(app))

    # Before any run: jobs are registered but have never run.
    update = make_update()
    run(handler(app, "status")(update, make_context()))
    text = texts(update.message)[0]
    assert "Jobs:" in text
    assert "• scheduled-portfolio-check (daily at 06:00): never ran" in text
    assert "• portfolio-alerts (every 60m): never ran" in text

    # After a successful portfolio run the job shows up as ok.
    portfolio_job = next(
        j for j in fake_jq.daily if j.name == "scheduled-portfolio-check"
    )
    pctx = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))
    run(portfolio_job.callback(pctx))
    update = make_update()
    run(handler(app, "status")(update, make_context()))
    text = texts(update.message)[0]
    assert "✅ scheduled-portfolio-check (daily at 06:00): last run" in text


def test_status_handler_shows_failed_job(monkeypatch) -> None:
    app = _build(alert=StubAlert(raises=True))
    fake_jq = FakeJobQueue()
    app._job_queue = fake_jq
    monkeypatch.setattr(botmod, "_register_commands", AsyncMock())
    run(app.post_init(app))
    alert_job = fake_jq.repeating[0]
    actx = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))
    run(alert_job.callback(actx))

    update = make_update()
    run(handler(app, "status")(update, make_context()))
    text = texts(update.message)[0]
    assert "❌ portfolio-alerts (every 60m): last run" in text
    assert "failed" in text


def test_status_without_scheduling_reports_no_jobs() -> None:
    app = _build()
    update = make_update()
    run(handler(app, "status")(update, make_context()))
    text = texts(update.message)[0]
    assert "Jobs:\nno scheduled jobs registered" in text


def test_scheduled_screener_records_watchdog_outcome(monkeypatch, tmp_path) -> None:
    config = _config(
        scheduled_screener={
            "enabled": True,
            "times": ["16:00"],
            "commands": [
                {
                    "label": "India EMA",
                    "command": [
                        sys.executable,
                        "-c",
                        "print('name,close,change,setup_score');print('AAA,1,1,1')",
                    ],
                }
            ],
        },
    )
    real_screener = ScheduledScreenerService(config, tmp_path / "snap.json")
    app = _build(config=config, screener=real_screener)
    fake_jq = FakeJobQueue()
    app._job_queue = fake_jq
    monkeypatch.setattr(botmod, "_register_commands", AsyncMock())
    run(app.post_init(app))

    screener_job = next(
        j for j in fake_jq.daily if j.name == "scheduled-screener-16:00"
    )
    sctx = SimpleNamespace(
        bot=SimpleNamespace(send_message=AsyncMock()),
        job=SimpleNamespace(data=screener_job.data, name="scheduled-screener-16:00"),
    )
    run(screener_job.callback(sctx))

    update = make_update()
    run(handler(app, "status")(update, make_context()))
    text = texts(update.message)[0]
    assert "✅ scheduled-screener-16:00 (daily at 16:00): last run" in text


# --- regime banner on the daily portfolio report ------------------------------


def test_regime_banner_formats_markets() -> None:
    market_data = StubMarketData({"india": "Bull (high vol)", "us": "Pullback"})
    banner = _regime_banner(market_data, {"india", "us"})
    assert banner == "🌊 NIFTY: Bull (high vol) | S&amp;P 500: Pullback"


def test_regime_banner_filters_to_requested_markets() -> None:
    market_data = StubMarketData({"india": "Bull", "us": "Bear"})
    assert _regime_banner(market_data, {"india"}) == "🌊 NIFTY: Bull"


def test_regime_banner_absent_without_data() -> None:
    assert _regime_banner(None, {"india", "us"}) is None
    assert _regime_banner(StubMarketData(), {"india", "us"}) is None
    assert _regime_banner(StubMarketData(raises=True), {"india", "us"}) is None


def test_scheduled_report_starts_with_regime_banner(monkeypatch) -> None:
    app = _build(
        technical=StubTechnical(statuses=[_holding_status()]),
        market_data=StubMarketData({"india": "Bull", "us": "Pullback"}),
    )
    fake_jq = FakeJobQueue()
    app._job_queue = fake_jq
    monkeypatch.setattr(botmod, "_register_commands", AsyncMock())
    run(app.post_init(app))
    portfolio_job = next(
        j for j in fake_jq.daily if j.name == "scheduled-portfolio-check"
    )
    pctx = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))
    run(portfolio_job.callback(pctx))
    text = pctx.bot.send_message.await_args_list[0].kwargs["text"]
    assert text.startswith("🌊 NIFTY: Bull | S&amp;P 500: Pullback\n")
    assert "Portfolio Check" in text


def test_scheduled_report_sends_without_banner_when_unavailable(monkeypatch) -> None:
    app = _build(
        technical=StubTechnical(statuses=[_holding_status()]),
        market_data=StubMarketData(raises=True),
    )
    fake_jq = FakeJobQueue()
    app._job_queue = fake_jq
    monkeypatch.setattr(botmod, "_register_commands", AsyncMock())
    run(app.post_init(app))
    portfolio_job = next(
        j for j in fake_jq.daily if j.name == "scheduled-portfolio-check"
    )
    pctx = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))
    run(portfolio_job.callback(pctx))
    text = pctx.bot.send_message.await_args_list[0].kwargs["text"]
    assert not text.startswith("🌊")
    assert "Portfolio Check" in text


def test_manual_check_portfolio_has_no_banner() -> None:
    app = _build(
        technical=StubTechnical(statuses=[_holding_status()]),
        market_data=StubMarketData({"india": "Bull", "us": "Pullback"}),
    )
    update = make_update()
    run(handler(app, "check_portfolio")(update, make_context()))
    report = texts(update.message)[1]
    assert not report.startswith("🌊")
