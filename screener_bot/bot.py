from __future__ import annotations

import asyncio
import logging
import math
from datetime import date, datetime, time
from html import escape
from time import monotonic
from zoneinfo import ZoneInfo

from telegram import (
    BotCommand,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Update,
)
from telegram.constants import ParseMode
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
)

from . import portfolio_store
from .alerts import AlertService
from .charts import render_equity_curve, render_price_chart
from .config import BotConfig, EnvSettings, PortfolioItem
from .formatting import (
    format_detail_report,
    format_portfolio_report,
    split_messages,
)
from .insights import (
    InsightsService,
    format_conviction_card,
    format_position_size,
    format_seasonality,
    format_unusual_volume,
)
from .ownership import OwnershipService
from .paper.engine import PaperTradingEngine
from .paper.execution_adapter import ExecutionTradePaperEngine
from .paper.market_data import PaperMarketData
from .paper.reporting import (
    format_daily_report,
    format_metrics,
    format_portfolios_list,
    format_portfolio_status,
    format_trades,
    format_weekly_report,
)
from .scheduled_screener import ScheduledScreenerService, send_screener_report
from .technical import TechnicalService
from .watchdog import JobWatchdog
from .watchlist_store import WatchlistStore


HELP_TEXT = (
    "Commands:\n"
    "/run - run screener changes now\n"
    "/run india ema - run one screener and show added/removed entries\n"
    "/run_all - run all screeners and show the current lists\n"
    "/run_all india ema - run one screener and show all returned rows\n"
    "/check_portfolio - check every configured holding\n"
    "/stock SYMBOL - detailed technicals + chart for any symbol\n"
    "/chart SYMBOL [1m|3m|6m|1y] [us|india] - price chart with EMA overlays\n"
    "/conviction SYMBOL [us|india] - composite conviction card\n"
    "/seasonality SYMBOL [us|india] - monthly seasonality stats\n"
    "/uvol SYMBOL [us|india] - unusual-volume reading (RVOL/z-score)\n"
    "/size SYMBOL STOP [risk=1] [capital=1000000] - position sizing\n"
    "/add SYMBOL AVG_PRICE [us|india] [sl=STOP] - add or update a holding\n"
    "/remove SYMBOL - remove a holding\n"
    "/setstop SYMBOL STOP - update a holding's stop-loss\n"
    "/watch SYMBOL [us|india] - add a symbol to the watchlist\n"
    "/unwatch SYMBOL - remove a symbol from the watchlist\n"
    "/watchlist - list watched symbols with a one-line quote\n"
    "/alerts - check holdings for changes now\n"
    "/paper_status [name] - paper portfolio status\n"
    "/paper_portfolios - list all paper portfolios\n"
    "/paper_trades [name] - recent paper trades\n"
    "/paper_metrics [name] - metrics, benchmark comparison + equity curve\n"
    "/paper_enable name - enable a paper portfolio\n"
    "/paper_disable name - disable a paper portfolio\n"
    "/paper_reset name - reset a paper portfolio\n"
    "/status - show bot status and scheduled job health\n"
    "/help - show this help"
)

ADD_USAGE = (
    "Usage: /add SYMBOL AVG_PRICE [us|india] [sl=STOP]\n"
    "Examples: /add AAPL 190.5 · /add NSE:TCS 3500 sl=3300 · /add TCS 3500 india"
)
REMOVE_USAGE = "Usage: /remove SYMBOL"
SETSTOP_USAGE = "Usage: /setstop SYMBOL STOP"
CONVICTION_USAGE = (
    "Usage: /conviction SYMBOL [us|india]\n"
    "Examples: /conviction AAPL · /conviction NSE:NMDC · /conviction TCS india"
)
SEASONALITY_USAGE = (
    "Usage: /seasonality SYMBOL [us|india]\n"
    "Examples: /seasonality AAPL · /seasonality TCS india"
)
UVOL_USAGE = "Usage: /uvol SYMBOL [us|india]\nExamples: /uvol AAPL · /uvol TCS india"
CHART_USAGE = (
    "Usage: /chart SYMBOL [1m|3m|6m|1y] [us|india]\n"
    "Examples: /chart AAPL · /chart TCS 3m india"
)
SIZE_USAGE = (
    "Usage: /size SYMBOL STOP [risk=1] [capital=1000000]\n"
    "Examples: /size AAPL 180 · /size NSE:TCS 3300 risk=0.5 capital=2000000"
)
WATCH_USAGE = (
    "Usage: /watch SYMBOL [us|india]\n"
    "Examples: /watch AAPL · /watch NSE:NMDC · /watch TCS india"
)
UNWATCH_USAGE = "Usage: /unwatch SYMBOL"

# Trading-bar lookback per /chart period token.
CHART_PERIODS = {"1m": 21, "3m": 63, "6m": 126, "1y": 252}
DEFAULT_CHART_PERIOD = "6m"
DEFAULT_SIZE_RISK_PCT = 1.0
DEFAULT_SIZE_CAPITAL = 1_000_000.0

# Inline-button callback action prefixes. Callback data is
# ``"<action>|<market>|<symbol>"`` (market before symbol, matching the holdings
# keyboard), truncated to Telegram's 64-byte limit and parsed defensively.
CALLBACK_CHART = "c"
CALLBACK_DETAIL = "d"
CALLBACK_WATCH = "w"
CALLBACK_CONVICTION = "cv"
CALLBACK_PAPER_BUY = "pb"
CALLBACK_RAISE_STOP = "rs"
_CALLBACK_ACTIONS = (
    CALLBACK_CHART,
    CALLBACK_DETAIL,
    CALLBACK_WATCH,
    CALLBACK_CONVICTION,
    CALLBACK_PAPER_BUY,
    CALLBACK_RAISE_STOP,
)
# Cap inline buttons so an alert / screener message never sprouts a huge grid.
_ALERT_BUTTON_LIMIT = 6
_SCREENER_BUTTON_LIMIT = 6

BOT_COMMANDS = [
    BotCommand("start", "Start the bot"),
    BotCommand("help", "Show available commands"),
    BotCommand("status", "Show bot status and scheduled job health"),
    BotCommand("run", "Run screener changes now"),
    BotCommand("run_all", "Run all screeners and show current lists"),
    BotCommand("check_portfolio", "Check every configured holding"),
    BotCommand("stock", "Detailed technicals + chart for any symbol"),
    BotCommand("chart", "Price chart with EMA overlays"),
    BotCommand("conviction", "Composite conviction card for a symbol"),
    BotCommand("seasonality", "Monthly seasonality stats for a symbol"),
    BotCommand("uvol", "Unusual-volume reading for a symbol"),
    BotCommand("size", "Position sizing from stop and risk budget"),
    BotCommand("add", "Add or update a holding"),
    BotCommand("remove", "Remove a holding"),
    BotCommand("setstop", "Update a holding's stop-loss"),
    BotCommand("watch", "Add a symbol to the watchlist"),
    BotCommand("unwatch", "Remove a symbol from the watchlist"),
    BotCommand("watchlist", "List watched symbols with a one-line quote"),
    BotCommand("alerts", "Check holdings for changes now"),
    BotCommand("paper_status", "Paper portfolio status"),
    BotCommand("paper_portfolios", "List all paper portfolios"),
    BotCommand("paper_trades", "Recent paper trades"),
    BotCommand("paper_metrics", "Paper metrics and equity curve"),
    BotCommand("paper_enable", "Enable a paper portfolio"),
    BotCommand("paper_disable", "Disable a paper portfolio"),
    BotCommand("paper_reset", "Reset a paper portfolio"),
]


def _parse_positive(text: str) -> float | None:
    """Parse a strictly positive, finite number; None when invalid."""
    try:
        value = float(text.replace(",", ""))
    except ValueError:
        return None
    if not math.isfinite(value) or value <= 0:
        return None
    return value


def _infer_market(symbol: str) -> str:
    """Default market for a normalized symbol.

    Mirrors ``TechnicalService._candidate_markets``: NSE/BSE prefixes and
    .NS/.BO suffixes mean India, everything else defaults to the US market.
    """
    if ":" in symbol:
        exchange = symbol.split(":", 1)[0]
        return "india" if exchange in {"NSE", "BSE"} else "us"
    if symbol.endswith((".NS", ".BO")):
        return "india"
    return "us"


def _parse_symbol_market(args: list[str]) -> tuple[str, str] | None:
    """Parse ``SYMBOL [us|india]`` command args; None when invalid.

    The market defaults to :func:`_infer_market` when the optional token is
    omitted. Any other trailing token is a usage error.
    """
    if not args or not args[0].strip():
        return None
    symbol = args[0].strip().upper()
    market: str | None = None
    for extra in args[1:]:
        token = extra.lower()
        if token in {"us", "india"}:
            market = token
        else:
            return None
    return symbol, market or _infer_market(symbol)


def _sync_saved_holding(config: BotConfig, saved: dict) -> None:
    """Reflect an upserted row in the in-memory portfolio."""
    item = PortfolioItem.model_validate(saved)
    for index, existing in enumerate(config.portfolio):
        if existing.symbol == item.symbol and existing.market == item.market:
            config.portfolio[index] = item
            return
    config.portfolio.append(item)


def _sync_removed_holding(config: BotConfig, symbol: str) -> None:
    config.portfolio[:] = [item for item in config.portfolio if item.symbol != symbol]


def _sync_stop_loss(config: BotConfig, symbol: str, stop_loss: float) -> None:
    for item in config.portfolio:
        if item.symbol == symbol:
            item.stop_loss = stop_loss


def _sync_portfolio(config: BotConfig, rows: list[dict]) -> int:
    """Replace the in-memory portfolio with rows fetched from Turso."""
    config.portfolio[:] = [PortfolioItem.model_validate(row) for row in rows]
    return len(config.portfolio)


def _symbol_is_valid(status) -> bool:
    return status.error is None and status.close is not None


def _holdings_keyboard(config: BotConfig) -> InlineKeyboardMarkup:
    buttons = []
    row: list[InlineKeyboardButton] = []
    for item in config.portfolio:
        label = item.symbol.split(":")[-1]
        row.append(
            InlineKeyboardButton(
                f"📈 {label}",
                callback_data=f"{CALLBACK_DETAIL}|{item.market}|{item.symbol}"[:64],
            )
        )
        if len(row) == 3:
            buttons.append(row)
            row = []
    if row:
        buttons.append(row)
    return InlineKeyboardMarkup(buttons)


def _callback_data(action: str, market: str, symbol: str) -> str:
    """Compact ``action|market|symbol`` callback data (≤64 bytes)."""
    raw = f"{action}|{market}|{symbol}".encode("utf-8")[:64]
    return raw.decode("utf-8", errors="ignore")


def _alert_keyboard(
    changed: list[tuple[str, str]],
    open_positions: set[tuple[str, str]] | None = None,
) -> InlineKeyboardMarkup | None:
    """One [Chart] [Detail] row per changed symbol, capped for sanity."""
    buttons: list[list[InlineKeyboardButton]] = []
    for symbol, market in changed[:_ALERT_BUTTON_LIMIT]:
        label = symbol.split(":")[-1]
        row = [
            InlineKeyboardButton(
                f"📈 Chart {label}",
                callback_data=_callback_data(CALLBACK_CHART, market, symbol),
            ),
            InlineKeyboardButton(
                f"🔎 Detail {label}",
                callback_data=_callback_data(CALLBACK_DETAIL, market, symbol),
            ),
        ]
        if open_positions and (symbol, market) in open_positions:
            row.append(
                InlineKeyboardButton(
                    f"⬆️ Raise stop {label}",
                    callback_data=_callback_data(CALLBACK_RAISE_STOP, market, symbol),
                )
            )
        buttons.append(row)
    return InlineKeyboardMarkup(buttons) if buttons else None


def _screener_keyboard(service: object) -> InlineKeyboardMarkup | None:
    """Action buttons for the first few newly-added symbols."""
    added: list[tuple[str, str]] = list(getattr(service, "last_added", []) or [])
    buttons: list[list[InlineKeyboardButton]] = []
    for symbol, market in added[:_SCREENER_BUTTON_LIMIT]:
        label = symbol.split(":")[-1]
        buttons.append(
            [
                InlineKeyboardButton(
                    f"👁 Watch {label}",
                    callback_data=_callback_data(CALLBACK_WATCH, market, symbol),
                ),
                InlineKeyboardButton(
                    f"🎯 Conviction {label}",
                    callback_data=_callback_data(CALLBACK_CONVICTION, market, symbol),
                ),
                InlineKeyboardButton(
                    f"📝 Paper buy {label}",
                    callback_data=_callback_data(CALLBACK_PAPER_BUY, market, symbol),
                ),
            ]
        )
    return InlineKeyboardMarkup(buttons) if buttons else None


# Notify the admin at most once per job per hour.
_ADMIN_NOTIFY_SECONDS = 3600.0


class _AdminNotifier:
    """Send short failure notes to an optional admin chat, throttled per job."""

    def __init__(self, config: BotConfig) -> None:
        self._chat_id = config.telegram.admin_chat_id
        self._timezone = config.timezone
        self._last_sent: dict[str, float] = {}

    async def notify(self, bot, job_name: str, error: BaseException) -> None:
        if self._chat_id is None:
            return
        now = monotonic()
        last = self._last_sent.get(job_name)
        if last is not None and now - last < _ADMIN_NOTIFY_SECONDS:
            return
        self._last_sent[job_name] = now
        timestamp = datetime.now(ZoneInfo(self._timezone)).strftime("%Y-%m-%d %H:%M")
        text = f"⚠️ Job {job_name} failed: {type(error).__name__} at {timestamp}"
        try:
            await bot.send_message(chat_id=self._chat_id, text=text)
        except Exception:
            logging.exception("admin error notification failed for job %s", job_name)


def _authorized(config: BotConfig, update: Update) -> bool:
    chat = update.effective_chat
    return bool(chat and chat.id in config.telegram.allowed_chat_ids)


async def _guard(config: BotConfig, update: Update) -> bool:
    if _authorized(config, update):
        return True
    if update.message:
        await update.message.reply_text("Unauthorized chat.")
    return False


PaperEngine = PaperTradingEngine | ExecutionTradePaperEngine


def _default_paper_engine(config: BotConfig) -> PaperEngine:
    if config.paper.engine == "legacy":
        return PaperTradingEngine()
    engine = ExecutionTradePaperEngine(config)
    report = engine.migrate_legacy_state()
    logging.info(
        "execution-trade paper migration: portfolios=%d positions=%d "
        "pending=%d trades=%d already_completed=%s",
        report.portfolios,
        report.positions,
        report.pending_orders,
        report.trades,
        report.already_completed,
    )
    return engine


def build_application(
    settings: EnvSettings,
    config: BotConfig,
    technical_service: TechnicalService | None = None,
    ownership_service: OwnershipService | None = None,
    screener_service: ScheduledScreenerService | None = None,
    alert_service: AlertService | None = None,
    portfolio_repo: portfolio_store.PortfolioRepo | None = None,
    paper_engine: PaperEngine | None = None,
    insights_service: InsightsService | None = None,
    watchlist_store: WatchlistStore | None = None,
    paper_market_data: PaperMarketData | None = None,
) -> Application:
    if not settings.telegram_bot_token:
        raise RuntimeError("TELEGRAM_BOT_TOKEN is required")

    watchlist_store = watchlist_store or WatchlistStore()
    technical_service = technical_service or TechnicalService(config)
    ownership_service = ownership_service or OwnershipService()
    screener_service = screener_service or ScheduledScreenerService(config)
    # Share the technical service (and its price cache) with the alert engine.
    alert_service = alert_service or AlertService(config, technical_service)
    portfolio_repo = portfolio_repo or portfolio_store.PortfolioRepo()
    paper_engine = paper_engine or _default_paper_engine(config)
    price_fetcher = getattr(technical_service, "price_fetcher", None)
    paper_market_data = paper_market_data or (
        PaperMarketData(price_fetcher) if price_fetcher else None
    )
    paper_engine.configure_regime_gate(
        paper_market_data.regime if paper_market_data else None,
        enabled=config.paper.regime_gate,
        blocked_regimes=config.paper.blocked_regimes,
    )
    # Shares the technical service's price cache for on-demand analysis.
    insights_service = insights_service or InsightsService(technical_service)
    app = Application.builder().token(settings.telegram_bot_token).build()
    notifier = _AdminNotifier(config)
    # In-process job watchdog backing the /status job-health section.
    watchdog = JobWatchdog(config.timezone)
    # Prevents a manual /alerts check and the scheduled job from overlapping.
    alert_lock = asyncio.Lock()

    async def start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if await _guard(config, update) and update.message:
            await update.message.reply_text(
                "Screener bot is ready. Use /check_portfolio."
            )

    async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if await _guard(config, update) and update.message:
            await update.message.reply_text(HELP_TEXT)

    async def status(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if await _guard(config, update) and update.message:
            await update.message.reply_text(
                f"Configured holdings: {len(config.portfolio)}\n"
                f"Timezone: {config.timezone}\n"
                f"Scheduled screener: {_scheduled_status(config)}\n"
                f"Scheduled portfolio check: daily at "
                f"{PORTFOLIO_CHECK_TIME} {config.timezone}\n"
                f"Alerts: {_alerts_status(config)}\n"
                f"Jobs:\n{_job_status_report(watchdog)}"
            )

    def _portfolio_report(include_regime: bool = False) -> str:
        technical = technical_service.check_portfolio()
        ownership = ownership_service.check_portfolio(config.portfolio)
        report = format_portfolio_report(technical, ownership)
        if include_regime:
            markets = {item.market for item in config.portfolio}
            banner = _regime_banner(paper_market_data, markets)
            if banner:
                report = f"{banner}\n{report}"
        return report

    async def _run_portfolio_check(update: Update) -> None:
        if not update.message:
            return
        await update.message.reply_text("Checking portfolio...")
        try:
            report = await asyncio.to_thread(_portfolio_report)
        except Exception:
            logging.exception("portfolio check failed")
            await update.message.reply_text("Portfolio check failed. See logs.")
            return
        messages = split_messages(report)
        for index, message in enumerate(messages):
            await update.message.reply_text(
                message,
                parse_mode=ParseMode.HTML,
                reply_markup=(
                    _holdings_keyboard(config) if index == len(messages) - 1 else None
                ),
            )

    async def _scheduled_portfolio_check(
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        try:
            report = await asyncio.to_thread(_portfolio_report, True)
        except Exception as exc:
            watchdog.record("scheduled-portfolio-check", ok=False)
            logging.exception("scheduled portfolio check failed")
            await notifier.notify(context.bot, "scheduled-portfolio-check", exc)
            return
        watchdog.record("scheduled-portfolio-check", ok=True)
        targets = config.scheduled_screener.chat_ids or config.telegram.allowed_chat_ids
        for chat_id in targets:
            messages = split_messages(report)
            for index, message in enumerate(messages):
                try:
                    await context.bot.send_message(
                        chat_id=chat_id,
                        text=message,
                        parse_mode=ParseMode.HTML,
                        reply_markup=(
                            _holdings_keyboard(config)
                            if index == len(messages) - 1
                            else None
                        ),
                    )
                except Exception:
                    logging.exception(
                        "failed to send portfolio report message to chat %s", chat_id
                    )

    async def _refresh_portfolio(context: ContextTypes.DEFAULT_TYPE) -> None:
        try:
            rows = await asyncio.to_thread(portfolio_repo.list)
            count = _sync_portfolio(config, rows)
            logging.info("refreshed %d holdings from Turso", count)
        except Exception as exc:
            logging.exception("scheduled portfolio refresh failed")
            await notifier.notify(context.bot, "portfolio-refresh", exc)

    async def run(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if await _guard(config, update) and update.effective_chat and update.message:
            query = " ".join(context.args) if context.args else None
            label = (
                f"Running screener changes for {query}..."
                if query
                else "Running screener changes..."
            )
            await update.message.reply_text(label)
            try:
                await send_screener_report(
                    context,
                    screener_service,
                    [update.effective_chat.id],
                    query=query,
                    keyboard_factory=_screener_keyboard,
                )
            except Exception:
                logging.exception("scheduled screener manual run failed")
                await update.message.reply_text("Screener run failed. See logs.")

    async def run_all(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if await _guard(config, update) and update.effective_chat and update.message:
            query = " ".join(context.args) if context.args else None
            label = (
                f"Running full screener for {query}..."
                if query
                else "Running full screener..."
            )
            await update.message.reply_text(label)
            try:
                await send_screener_report(
                    context,
                    screener_service,
                    [update.effective_chat.id],
                    query=query,
                    full_list=True,
                )
            except Exception:
                logging.exception("scheduled screener full manual run failed")
                await update.message.reply_text("Screener run failed. See logs.")

    async def check_portfolio(
        update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        if await _guard(config, update):
            await _run_portfolio_check(update)

    def _detail_report(symbol: str, market: str | None) -> str:
        status = technical_service.detail(symbol, market)
        return format_detail_report(status)

    def _chart_png(symbol: str, market: str | None) -> bytes | None:
        _, _, bars = technical_service.bars(symbol, market)
        if bars is None:
            return None
        return render_price_chart(bars, symbol)

    async def _build_chart(symbol: str, market: str | None) -> bytes | None:
        try:
            return await asyncio.to_thread(_chart_png, symbol, market)
        except Exception:  # a chart failure should never block the text report
            logging.exception("chart render failed for %s", symbol)
            return None

    async def _send_detail(message, symbol: str, market: str | None) -> None:
        try:
            report = await asyncio.to_thread(_detail_report, symbol, market)
        except Exception:
            logging.exception("stock detail failed for %s", symbol)
            await message.reply_text("Stock lookup failed. See logs.")
            return
        chart = await _build_chart(symbol, market)
        if chart is not None:
            try:
                await message.reply_photo(photo=chart)
            except Exception:
                logging.exception("sending chart failed for %s", symbol)
        await message.reply_text(report, parse_mode=ParseMode.HTML)

    async def stock(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not (await _guard(config, update) and update.message):
            return
        if not context.args:
            await update.message.reply_text(
                "Usage: /stock SYMBOL [us|india]\n"
                "Examples: /stock AAPL · /stock NSE:NMDC · /stock TCS india"
            )
            return
        symbol = context.args[0]
        market = None
        if len(context.args) > 1 and context.args[1].lower() in {"us", "india"}:
            market = context.args[1].lower()
        await update.message.reply_text(f"Fetching {symbol}...")
        await _send_detail(update.message, symbol, market)

    async def conviction_cmd(
        update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        if not (await _guard(config, update) and update.message):
            return
        parsed = _parse_symbol_market(list(context.args or []))
        if parsed is None:
            await update.message.reply_text(CONVICTION_USAGE)
            return
        symbol, market = parsed
        await update.message.reply_text(f"Computing conviction for {symbol}...")
        try:
            card = await asyncio.to_thread(insights_service.conviction, symbol, market)
        except Exception:
            logging.exception("conviction card failed for %s", symbol)
            await update.message.reply_text("Conviction check failed. See logs.")
            return
        for message in split_messages(format_conviction_card(card)):
            await update.message.reply_text(message, parse_mode=ParseMode.HTML)

    async def seasonality_cmd(
        update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        if not (await _guard(config, update) and update.message):
            return
        parsed = _parse_symbol_market(list(context.args or []))
        if parsed is None:
            await update.message.reply_text(SEASONALITY_USAGE)
            return
        symbol, market = parsed
        await update.message.reply_text(f"Computing seasonality for {symbol}...")
        try:
            _, report = await asyncio.to_thread(
                insights_service.seasonality, symbol, market
            )
        except Exception:
            logging.exception("seasonality failed for %s", symbol)
            await update.message.reply_text("Seasonality check failed. See logs.")
            return
        if report is None:
            await update.message.reply_text(f"No price data available for {symbol}.")
            return
        for message in split_messages(format_seasonality(symbol, market, report)):
            await update.message.reply_text(message, parse_mode=ParseMode.HTML)

    async def uvol_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not (await _guard(config, update) and update.message):
            return
        parsed = _parse_symbol_market(list(context.args or []))
        if parsed is None:
            await update.message.reply_text(UVOL_USAGE)
            return
        symbol, market = parsed
        await update.message.reply_text(f"Checking volume for {symbol}...")
        try:
            _, event = await asyncio.to_thread(
                insights_service.unusual_volume, symbol, market
            )
        except Exception:
            logging.exception("unusual volume check failed for %s", symbol)
            await update.message.reply_text("Volume check failed. See logs.")
            return
        report = format_unusual_volume(symbol, market, event)
        for message in split_messages(report):
            await update.message.reply_text(message, parse_mode=ParseMode.HTML)

    def _period_chart_png(
        symbol: str, market: str | None, lookback: int
    ) -> bytes | None:
        _, _, bars = technical_service.bars(symbol, market)
        if bars is None:
            return None
        return render_price_chart(bars, symbol, lookback=lookback)

    async def chart_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not (await _guard(config, update) and update.message):
            return
        args = list(context.args or [])
        if not args or not args[0].strip():
            await update.message.reply_text(CHART_USAGE)
            return
        symbol = args[0].strip().upper()
        period = DEFAULT_CHART_PERIOD
        market: str | None = None
        for extra in args[1:]:
            token = extra.lower()
            if token in CHART_PERIODS:
                period = token
            elif token in {"us", "india"}:
                market = token
            else:
                await update.message.reply_text(CHART_USAGE)
                return
        await update.message.reply_text(f"Rendering {period} chart for {symbol}...")
        try:
            png = await asyncio.to_thread(
                _period_chart_png, symbol, market, CHART_PERIODS[period]
            )
        except Exception:
            logging.exception("chart render failed for %s", symbol)
            await update.message.reply_text("Chart failed. See logs.")
            return
        if png is None:
            await update.message.reply_text(f"No price data available for {symbol}.")
            return
        try:
            await update.message.reply_photo(photo=png)
        except Exception:
            logging.exception("sending chart failed for %s", symbol)
            await update.message.reply_text("Chart failed. See logs.")

    async def size_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not (await _guard(config, update) and update.message):
            return
        args = list(context.args or [])
        if len(args) < 2 or not args[0].strip():
            await update.message.reply_text(SIZE_USAGE)
            return
        symbol = args[0].strip().upper()
        stop = _parse_positive(args[1])
        if stop is None:
            await update.message.reply_text("STOP must be a positive number.")
            return
        risk_pct = DEFAULT_SIZE_RISK_PCT
        capital = DEFAULT_SIZE_CAPITAL
        for extra in args[2:]:
            token = extra.lower()
            if token.startswith("risk="):
                parsed_risk = _parse_positive(token[5:])
                if parsed_risk is None or parsed_risk >= 100:
                    await update.message.reply_text(
                        "risk must be a positive percent below 100."
                    )
                    return
                risk_pct = parsed_risk
            elif token.startswith("capital="):
                parsed_capital = _parse_positive(token[8:])
                if parsed_capital is None:
                    await update.message.reply_text(
                        "capital must be a positive number."
                    )
                    return
                capital = parsed_capital
            else:
                await update.message.reply_text(SIZE_USAGE)
                return
        await update.message.reply_text(f"Sizing {symbol}...")
        try:
            status = await asyncio.to_thread(technical_service.detail, symbol, None)
        except Exception:
            logging.exception("position sizing failed for %s", symbol)
            await update.message.reply_text("Position sizing failed. See logs.")
            return
        if status.close is None:
            await update.message.reply_text(f"No price data available for {symbol}.")
            return
        if stop >= status.close:
            await update.message.reply_text(
                f"STOP must be below the current price ({status.close:.2f})."
            )
            return
        report = format_position_size(
            symbol,
            status.market or _infer_market(symbol),
            status.close,
            stop,
            risk_pct,
            capital,
            status.atr14,
        )
        await update.message.reply_text(report, parse_mode=ParseMode.HTML)

    async def add_holding(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not (await _guard(config, update) and update.message):
            return
        args = list(context.args or [])
        if len(args) < 2 or not args[0].strip():
            await update.message.reply_text(ADD_USAGE)
            return
        symbol = args[0].strip().upper()
        avg_price = _parse_positive(args[1])
        if avg_price is None:
            await update.message.reply_text("AVG_PRICE must be a positive number.")
            return
        market: str | None = None
        stop_loss: float | None = None
        for extra in args[2:]:
            token = extra.lower()
            if token in {"us", "india"}:
                market = token
            elif token.startswith("sl="):
                stop_loss = _parse_positive(token[3:])
                if stop_loss is None:
                    await update.message.reply_text("STOP must be a positive number.")
                    return
            else:
                await update.message.reply_text(ADD_USAGE)
                return
        market = market or _infer_market(symbol)
        await update.message.reply_text(f"Validating {symbol}...")
        try:
            detail = await asyncio.to_thread(technical_service.detail, symbol, market)
        except Exception:
            logging.exception("validating holding %s failed", symbol)
            await update.message.reply_text("Ticker validation failed. See logs.")
            return
        if not _symbol_is_valid(detail):
            reason = detail.error or "No price data available"
            await update.message.reply_text(
                f"{symbol} could not be validated: {reason}"
            )
            return
        try:
            saved = await asyncio.to_thread(
                portfolio_repo.upsert, symbol, market, avg_price, stop_loss
            )
        except Exception:
            logging.exception("adding holding %s failed", symbol)
            await update.message.reply_text("Portfolio update failed. See logs.")
            return
        _sync_saved_holding(config, saved)
        stop_text = saved["stop_loss"] if saved["stop_loss"] is not None else "none"
        await update.message.reply_text(
            f"Saved {saved['symbol']} ({saved['market']}): "
            f"avg {saved['avg_price']}, stop {stop_text}, "
            f"ruleset {saved['ruleset']}"
        )

    async def remove_holding(
        update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        if not (await _guard(config, update) and update.message):
            return
        args = list(context.args or [])
        if not args or not args[0].strip():
            await update.message.reply_text(REMOVE_USAGE)
            return
        symbol = args[0].strip().upper()
        try:
            removed = await asyncio.to_thread(portfolio_repo.remove, symbol)
        except Exception:
            logging.exception("removing holding %s failed", symbol)
            await update.message.reply_text("Portfolio update failed. See logs.")
            return
        if not removed:
            await update.message.reply_text(f"{symbol} is not in the portfolio.")
            return
        _sync_removed_holding(config, symbol)
        await update.message.reply_text(f"Removed {symbol}.")

    async def set_stop(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not (await _guard(config, update) and update.message):
            return
        args = list(context.args or [])
        if len(args) < 2 or not args[0].strip():
            await update.message.reply_text(SETSTOP_USAGE)
            return
        symbol = args[0].strip().upper()
        stop_loss = _parse_positive(args[1])
        if stop_loss is None:
            await update.message.reply_text("STOP must be a positive number.")
            return
        try:
            updated = await asyncio.to_thread(
                portfolio_repo.set_stop, symbol, stop_loss
            )
        except Exception:
            logging.exception("updating stop for %s failed", symbol)
            await update.message.reply_text("Portfolio update failed. See logs.")
            return
        if not updated:
            await update.message.reply_text(f"{symbol} is not in the portfolio.")
            return
        _sync_stop_loss(config, symbol, stop_loss)
        await update.message.reply_text(f"Stop for {symbol} set to {stop_loss}.")

    def _watchlist_items() -> list[PortfolioItem]:
        """Watchlist entries as portfolio items for the alert engine (blocking)."""
        entries = watchlist_store.list_entries()
        return [
            PortfolioItem(
                symbol=entry["symbol"],
                market=entry["market"],
                ruleset=portfolio_store.DEFAULT_RULESET,
            )
            for entry in entries
        ]

    async def watch_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not (await _guard(config, update) and update.message):
            return
        parsed = _parse_symbol_market(list(context.args or []))
        if parsed is None:
            await update.message.reply_text(WATCH_USAGE)
            return
        symbol, market = parsed
        try:
            added = await asyncio.to_thread(watchlist_store.add, symbol, market)
        except Exception:
            logging.exception("watchlist add failed for %s", symbol)
            await update.message.reply_text("Watchlist update failed. See logs.")
            return
        if added:
            await update.message.reply_text(f"👁 Watching {symbol} ({market}).")
        else:
            await update.message.reply_text(f"{symbol} is already on the watchlist.")

    async def unwatch_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not (await _guard(config, update) and update.message):
            return
        args = list(context.args or [])
        if not args or not args[0].strip():
            await update.message.reply_text(UNWATCH_USAGE)
            return
        symbol = args[0].strip().upper()
        try:
            removed = await asyncio.to_thread(watchlist_store.remove, symbol)
        except Exception:
            logging.exception("watchlist remove failed for %s", symbol)
            await update.message.reply_text("Watchlist update failed. See logs.")
            return
        if removed:
            await update.message.reply_text(f"Removed {symbol} from the watchlist.")
        else:
            await update.message.reply_text(f"{symbol} is not on the watchlist.")

    def _build_watchlist_report() -> str:
        entries = watchlist_store.list_entries()
        if not entries:
            return "Watchlist is empty. Add one with /watch SYMBOL."
        lines = ["<b>👁 Watchlist</b>"]
        for entry in entries:
            symbol = entry["symbol"]
            market = entry["market"]
            label = escape(symbol.split(":")[-1])
            flag = "🇮🇳" if market == "india" else "🇺🇸"
            try:
                status = technical_service.detail(symbol, market)
            except Exception:  # a single bad symbol must not sink the list
                logging.exception("watchlist quote failed for %s", symbol)
                status = None
            if status is None or status.close is None:
                lines.append(f"{flag} <b>{label}</b> <i>no data</i>")
                continue
            currency = "₹" if (status.market or market) == "india" else "$"
            daily = (
                f" ({status.daily_change_pct:+.2f}%)"
                if status.daily_change_pct is not None
                else ""
            )
            lines.append(f"{flag} <b>{label}</b> {currency}{status.close:.2f}{daily}")
        return "\n".join(lines)

    async def watchlist_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not (await _guard(config, update) and update.message):
            return
        await update.message.reply_text("Fetching watchlist...")
        try:
            report = await asyncio.to_thread(_build_watchlist_report)
        except Exception:
            logging.exception("watchlist report failed")
            await update.message.reply_text("Watchlist check failed. See logs.")
            return
        for message in split_messages(report):
            await update.message.reply_text(message, parse_mode=ParseMode.HTML)

    def _alert_pass() -> tuple[
        str | None,
        list[tuple[str, str]],
        str | None,
        list[tuple[str, str]],
        set[tuple[str, str]],
    ]:
        """Run both alert diffs on a worker thread; returns reports + changes."""
        portfolio_report = alert_service.evaluate()
        portfolio_changed = list(alert_service.last_changed)
        watch_report = alert_service.evaluate_watchlist(_watchlist_items())
        watch_changed = list(alert_service.last_changed)
        try:
            open_positions = paper_engine.open_symbols()
        except Exception:
            logging.warning(
                "paper positions unavailable for alert buttons", exc_info=True
            )
            open_positions = set()
        return (
            portfolio_report,
            portfolio_changed,
            watch_report,
            watch_changed,
            open_positions,
        )

    async def alerts_command(
        update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        if not (await _guard(config, update) and update.message):
            return
        if alert_lock.locked():
            logging.warning("alert check skipped: previous run still in progress")
            await update.message.reply_text("Alert check already running.")
            return
        async with alert_lock:
            await update.message.reply_text("Checking for alerts...")
            try:
                (
                    report,
                    changed,
                    watch_report,
                    watch_changed,
                    open_positions,
                ) = await asyncio.to_thread(_alert_pass)
            except Exception:
                logging.exception("manual alert check failed")
                await update.message.reply_text("Alert check failed. See logs.")
                return
            if not report and not watch_report:
                await update.message.reply_text("No changes since last check.")
                return
            for text, keyboard in (
                (report, _alert_keyboard(changed, open_positions)),
                (watch_report, _alert_keyboard(watch_changed, open_positions)),
            ):
                if not text:
                    continue
                messages = split_messages(text)
                for index, message in enumerate(messages):
                    await update.message.reply_text(
                        message,
                        parse_mode=ParseMode.HTML,
                        reply_markup=(keyboard if index == len(messages) - 1 else None),
                    )

    async def _alert_check(context: ContextTypes.DEFAULT_TYPE) -> None:
        if alert_lock.locked():
            logging.warning("alert check skipped: previous run still in progress")
            return
        async with alert_lock:
            try:
                (
                    report,
                    changed,
                    watch_report,
                    watch_changed,
                    open_positions,
                ) = await asyncio.to_thread(_alert_pass)
            except Exception as exc:
                watchdog.record("portfolio-alerts", ok=False)
                logging.exception("scheduled alert check failed")
                await notifier.notify(context.bot, "portfolio-alerts", exc)
                return
            watchdog.record("portfolio-alerts", ok=True)
            for text, keyboard in (
                (report, _alert_keyboard(changed, open_positions)),
                (watch_report, _alert_keyboard(watch_changed, open_positions)),
            ):
                if not text:
                    continue
                for chat_id in alert_service.chat_ids():
                    messages = split_messages(text)
                    for index, message in enumerate(messages):
                        try:
                            await context.bot.send_message(
                                chat_id=chat_id,
                                text=message,
                                parse_mode=ParseMode.HTML,
                                reply_markup=(
                                    keyboard if index == len(messages) - 1 else None
                                ),
                            )
                        except Exception:
                            logging.exception(
                                "failed to send alert message to chat %s", chat_id
                            )

    async def _send_chart_message(message, symbol: str, market: str | None) -> None:
        png = await _build_chart(symbol, market)
        if png is None:
            await message.reply_text(f"No price data available for {symbol}.")
            return
        try:
            await message.reply_photo(photo=png)
        except Exception:
            logging.exception("sending chart failed for %s", symbol)

    async def _send_conviction_message(
        message, symbol: str, market: str | None
    ) -> None:
        try:
            card = await asyncio.to_thread(
                insights_service.conviction, symbol, market or _infer_market(symbol)
            )
        except Exception:
            logging.exception("conviction card failed for %s", symbol)
            await message.reply_text("Conviction check failed. See logs.")
            return
        for text in split_messages(format_conviction_card(card)):
            await message.reply_text(text, parse_mode=ParseMode.HTML)

    async def _watch_from_callback(message, symbol: str, market: str | None) -> None:
        resolved = market or _infer_market(symbol)
        try:
            added = await asyncio.to_thread(watchlist_store.add, symbol, resolved)
        except Exception:
            logging.exception("watchlist add failed for %s", symbol)
            await message.reply_text("Watchlist update failed. See logs.")
            return
        if added:
            await message.reply_text(f"👁 Watching {symbol} ({resolved}).")
        else:
            await message.reply_text(f"{symbol} is already on the watchlist.")

    async def _paper_buy_from_callback(
        message, symbol: str, market: str | None
    ) -> None:
        resolved = market or _infer_market(symbol)
        try:
            result = await asyncio.to_thread(
                paper_engine.place_entry_order, symbol, resolved
            )
        except Exception:
            logging.exception("paper buy failed for %s", symbol)
            await message.reply_text("Paper buy failed. See logs.")
            return
        if result.get("ok"):
            await message.reply_text(
                f"📝 Paper buy queued: {symbol} @ {result['price']:.2f} "
                f"in {result['portfolio']}."
            )
        else:
            await message.reply_text(
                f"Paper buy failed: {result.get('reason', 'unknown error')}"
            )

    async def _raise_stop_from_callback(
        message, symbol: str, market: str | None
    ) -> None:
        resolved = market or _infer_market(symbol)
        try:
            result = await asyncio.to_thread(paper_engine.raise_stop, symbol, resolved)
        except Exception:
            logging.exception("raising paper stop failed for %s", symbol)
            await message.reply_text("Raise stop failed. See logs.")
            return
        if result.get("ok"):
            await message.reply_text(
                f"⬆️ {symbol} stop raised: {result['old_stop']:.2f} → "
                f"{result['new_stop']:.2f}."
            )
        else:
            await message.reply_text(
                f"Raise stop failed: {result.get('reason', 'unknown error')}"
            )

    async def on_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        query = update.callback_query
        if query is None:
            return
        if not _authorized(config, update):
            await query.answer("Unauthorized chat.", show_alert=True)
            return
        # Answer promptly to stop the spinner before any slow work.
        await query.answer()
        parts = (query.data or "").split("|")
        if len(parts) != 3:
            return
        action, market, symbol = parts
        if action not in _CALLBACK_ACTIONS or not symbol:
            return
        message = query.message
        if message is None:
            return
        resolved_market = market or None
        if action == CALLBACK_DETAIL:
            await _send_detail(message, symbol, resolved_market)
        elif action == CALLBACK_CHART:
            await _send_chart_message(message, symbol, resolved_market)
        elif action == CALLBACK_CONVICTION:
            await _send_conviction_message(message, symbol, resolved_market)
        elif action == CALLBACK_WATCH:
            await _watch_from_callback(message, symbol, resolved_market)
        elif action == CALLBACK_PAPER_BUY:
            await _paper_buy_from_callback(message, symbol, resolved_market)
        elif action == CALLBACK_RAISE_STOP:
            await _raise_stop_from_callback(message, symbol, resolved_market)

    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("help", help_command))
    app.add_handler(CommandHandler("status", status))
    app.add_handler(CommandHandler("run", run))
    app.add_handler(CommandHandler("run_all", run_all))
    app.add_handler(CommandHandler("check_portfolio", check_portfolio))
    app.add_handler(CommandHandler("stock", stock))
    app.add_handler(CommandHandler("chart", chart_cmd))
    app.add_handler(CommandHandler("conviction", conviction_cmd))
    app.add_handler(CommandHandler("seasonality", seasonality_cmd))
    app.add_handler(CommandHandler("uvol", uvol_cmd))
    app.add_handler(CommandHandler("size", size_cmd))
    app.add_handler(CommandHandler("add", add_holding))
    app.add_handler(CommandHandler("remove", remove_holding))
    app.add_handler(CommandHandler("setstop", set_stop))
    app.add_handler(CommandHandler("watch", watch_cmd))
    app.add_handler(CommandHandler("unwatch", unwatch_cmd))
    app.add_handler(CommandHandler("watchlist", watchlist_cmd))
    app.add_handler(CommandHandler("alerts", alerts_command))

    # -- Paper Trading Command Handlers --

    async def paper_status_cmd(
        update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        if not (await _guard(config, update) and update.message):
            return
        name = context.args[0] if context.args else None
        await update.message.reply_text("Fetching paper status...")
        try:
            if name:
                status = await asyncio.to_thread(
                    paper_engine.get_portfolio_status, name
                )
                if status is None:
                    await update.message.reply_text(f"Portfolio '{name}' not found.")
                    return
                report = format_portfolio_status(status)
            else:
                statuses = await asyncio.to_thread(
                    paper_engine.get_all_portfolios_status
                )
                if not statuses:
                    await update.message.reply_text("No paper portfolios configured.")
                    return
                parts = [format_portfolio_status(s) for s in statuses]
                report = "\n\n".join(parts)
        except Exception:
            logging.exception("paper_status failed")
            await update.message.reply_text("Paper status check failed.")
            return
        for msg in split_messages(report):
            await update.message.reply_text(msg, parse_mode=ParseMode.HTML)

    async def paper_portfolios_cmd(
        update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        if not (await _guard(config, update) and update.message):
            return
        try:
            statuses = await asyncio.to_thread(paper_engine.get_all_portfolios_status)
            report = format_portfolios_list(statuses)
        except Exception:
            logging.exception("paper_portfolios failed")
            await update.message.reply_text("Failed to list paper portfolios.")
            return
        await update.message.reply_text(report, parse_mode=ParseMode.HTML)

    async def paper_trades_cmd(
        update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        if not (await _guard(config, update) and update.message):
            return
        if not context.args:
            await update.message.reply_text(
                "Usage: /paper_trades PORTFOLIO_NAME [LIMIT]"
            )
            return
        name = context.args[0]
        limit = 10
        if len(context.args) > 1:
            try:
                limit = int(context.args[1])
            except ValueError:
                pass
        try:
            result = await asyncio.to_thread(
                paper_engine.get_recent_trades, name, limit
            )
            if result is None:
                await update.message.reply_text(f"Portfolio '{name}' not found.")
                return
            pf, trades = result
            report = format_trades(trades, name, pf["market"])
        except Exception:
            logging.exception("paper_trades failed")
            await update.message.reply_text("Failed to fetch trades.")
            return
        for msg in split_messages(report):
            await update.message.reply_text(msg, parse_mode=ParseMode.HTML)

    async def paper_enable_cmd(
        update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        if not (await _guard(config, update) and update.message):
            return
        if not context.args:
            await update.message.reply_text("Usage: /paper_enable PORTFOLIO_NAME")
            return
        name = context.args[0]
        try:
            updated = await asyncio.to_thread(
                paper_engine.set_portfolio_enabled, name, True
            )
        except Exception:
            logging.exception("paper_enable failed")
            await update.message.reply_text("Failed to enable portfolio.")
            return
        if updated:
            await update.message.reply_text(f"✅ Paper portfolio '{name}' enabled.")
        else:
            await update.message.reply_text(f"Portfolio '{name}' not found.")

    async def paper_disable_cmd(
        update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        if not (await _guard(config, update) and update.message):
            return
        if not context.args:
            await update.message.reply_text("Usage: /paper_disable PORTFOLIO_NAME")
            return
        name = context.args[0]
        try:
            updated = await asyncio.to_thread(
                paper_engine.set_portfolio_enabled, name, False
            )
        except Exception:
            logging.exception("paper_disable failed")
            await update.message.reply_text("Failed to disable portfolio.")
            return
        if updated:
            await update.message.reply_text(f"❌ Paper portfolio '{name}' disabled.")
        else:
            await update.message.reply_text(f"Portfolio '{name}' not found.")

    async def paper_reset_cmd(
        update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        if not (await _guard(config, update) and update.message):
            return
        if not context.args:
            await update.message.reply_text("Usage: /paper_reset PORTFOLIO_NAME")
            return
        name = context.args[0]
        try:
            initial_capital = await asyncio.to_thread(
                paper_engine.reset_portfolio, name
            )
            if initial_capital is None:
                await update.message.reply_text(f"Portfolio '{name}' not found.")
                return
        except Exception:
            logging.exception("paper_reset failed")
            await update.message.reply_text("Failed to reset portfolio.")
            return
        await update.message.reply_text(
            f"🔄 Paper portfolio '{name}' reset to "
            f"initial capital {initial_capital:,.0f}."
        )

    def _build_paper_metrics(
        name: str | None,
    ) -> tuple[str, dict[str, list[tuple[str, float]]]]:
        statuses = paper_engine.get_all_portfolios_status()
        if name:
            statuses = [s for s in statuses if s["portfolio"]["name"] == name]
        if not statuses:
            return "", {}
        reports: list[str] = []
        curves: dict[str, list[tuple[str, float]]] = {}
        for status in statuses:
            pf = status["portfolio"]
            pf_name = pf["name"]
            metrics = paper_engine.compute_metrics(pf_name)
            curve = paper_engine.equity_curve(pf_name)
            curves[pf_name] = curve
            benchmark_return = None
            if paper_market_data is not None and curve:
                benchmark_return = paper_market_data.benchmark_return(
                    pf["market"], date.fromisoformat(curve[0][0])
                )
            reports.append(
                format_metrics(
                    metrics,
                    pf_name,
                    pf["market"],
                    portfolio_return=status["total_return_pct"],
                    benchmark_return=benchmark_return,
                )
            )
        return "\n\n".join(reports), curves

    async def paper_metrics_cmd(
        update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        if not (await _guard(config, update) and update.message):
            return
        name = context.args[0] if context.args else None
        try:
            report, curves = await asyncio.to_thread(_build_paper_metrics, name)
            if not report:
                message = (
                    f"Portfolio '{name}' not found."
                    if name
                    else "No paper portfolios configured."
                )
                await update.message.reply_text(message)
                return
            png = await asyncio.to_thread(render_equity_curve, curves)
        except Exception:
            logging.exception("paper_metrics failed")
            await update.message.reply_text("Paper metrics failed. See logs.")
            return
        for msg in split_messages(report):
            await update.message.reply_text(msg, parse_mode=ParseMode.HTML)
        if png is not None:
            await update.message.reply_photo(photo=png)

    app.add_handler(CommandHandler("paper_status", paper_status_cmd))
    app.add_handler(CommandHandler("paper_portfolios", paper_portfolios_cmd))
    app.add_handler(CommandHandler("paper_trades", paper_trades_cmd))
    app.add_handler(CommandHandler("paper_metrics", paper_metrics_cmd))
    app.add_handler(CommandHandler("paper_enable", paper_enable_cmd))
    app.add_handler(CommandHandler("paper_disable", paper_disable_cmd))
    app.add_handler(CommandHandler("paper_reset", paper_reset_cmd))

    app.add_handler(CallbackQueryHandler(on_callback, pattern=r"^(?:cv|c|d|w|pb|rs)\|"))
    app.post_init = _post_init(
        config,
        screener_service,
        _scheduled_portfolio_check,
        _refresh_portfolio,
        _alert_check,
        notifier,
        paper_engine,
        watchdog,
    )
    return app


async def _register_commands(app: Application) -> None:
    await app.bot.set_my_commands(BOT_COMMANDS)


def _post_init(
    config: BotConfig,
    screener_service: ScheduledScreenerService,
    portfolio_callback,
    portfolio_refresh_callback,
    alert_callback,
    notifier: _AdminNotifier | None = None,
    paper_engine: PaperEngine | None = None,
    watchdog: JobWatchdog | None = None,
):
    async def post_init(app: Application) -> None:
        await _register_commands(app)
        _schedule_screener_jobs(app, config, screener_service, notifier, watchdog)
        _schedule_portfolio_refresh_jobs(app, config, portfolio_refresh_callback)
        _schedule_portfolio_jobs(app, config, portfolio_callback, watchdog)
        _schedule_alert_jobs(app, config, alert_callback, watchdog)
        if paper_engine is not None:
            _schedule_paper_trading_jobs(app, config, paper_engine, notifier, watchdog)

    return post_init


PORTFOLIO_CHECK_TIME = "06:00"
PORTFOLIO_REFRESH_TIME = "05:55"


def _schedule_portfolio_refresh_jobs(
    app: Application, config: BotConfig, callback
) -> None:
    if app.job_queue is None:
        logging.warning("portfolio refresh disabled: application has no job queue")
        return

    tz = ZoneInfo(config.timezone)
    hour, minute = (int(part) for part in PORTFOLIO_REFRESH_TIME.split(":"))
    run_time = time(hour=hour, minute=minute, tzinfo=tz)
    app.job_queue.run_daily(
        callback,
        time=run_time,
        name="portfolio-refresh",
    )


def _schedule_portfolio_jobs(
    app: Application,
    config: BotConfig,
    callback,
    watchdog: JobWatchdog | None = None,
) -> None:
    if app.job_queue is None:
        logging.warning(
            "scheduled portfolio check disabled: application has no job queue"
        )
        return

    tz = ZoneInfo(config.timezone)
    hour, minute = (int(part) for part in PORTFOLIO_CHECK_TIME.split(":"))
    run_time = time(hour=hour, minute=minute, tzinfo=tz)
    app.job_queue.run_daily(
        callback,
        time=run_time,
        name="scheduled-portfolio-check",
    )
    if watchdog is not None:
        watchdog.register_cron("scheduled-portfolio-check", [PORTFOLIO_CHECK_TIME])


def _schedule_alert_jobs(
    app: Application,
    config: BotConfig,
    callback,
    watchdog: JobWatchdog | None = None,
) -> None:
    if not config.alerts.enabled:
        return
    if app.job_queue is None:
        logging.warning("alerts disabled: application has no job queue")
        return
    interval = config.alerts.interval_minutes * 60
    app.job_queue.run_repeating(
        callback,
        interval=interval,
        first=60,
        name="portfolio-alerts",
    )
    if watchdog is not None:
        watchdog.register_interval("portfolio-alerts", interval)


def _schedule_screener_jobs(
    app: Application,
    config: BotConfig,
    screener_service: ScheduledScreenerService,
    notifier: _AdminNotifier | None = None,
    watchdog: JobWatchdog | None = None,
) -> None:
    scheduled = config.scheduled_screener
    if not scheduled.enabled or not scheduled.times:
        return
    if app.job_queue is None:
        logging.warning("scheduled screener disabled: application has no job queue")
        return

    async def callback(context: ContextTypes.DEFAULT_TYPE) -> None:
        await _scheduled_screener_callback(context, notifier, watchdog)

    tz = ZoneInfo(config.timezone)
    for item in scheduled.times:
        hour, minute = (int(part) for part in item.split(":"))
        run_time = time(hour=hour, minute=minute, tzinfo=tz)
        app.job_queue.run_daily(
            callback,
            time=run_time,
            data=screener_service,
            name=f"scheduled-screener-{item}",
        )
        if watchdog is not None:
            watchdog.register_cron(f"scheduled-screener-{item}", [item])


async def _scheduled_screener_callback(
    context: ContextTypes.DEFAULT_TYPE,
    notifier: _AdminNotifier | None = None,
    watchdog: JobWatchdog | None = None,
) -> None:
    service = context.job.data
    if not isinstance(service, ScheduledScreenerService):
        logging.error("scheduled screener job missing service")
        return
    job_name = getattr(context.job, "name", None) or "scheduled-screener"
    try:
        await send_screener_report(
            context, service, keyboard_factory=_screener_keyboard
        )
    except Exception as exc:
        if watchdog is not None:
            watchdog.record(job_name, ok=False)
        logging.exception("scheduled screener job failed")
        if notifier is not None:
            await notifier.notify(context.bot, "scheduled-screener", exc)
        return
    if watchdog is not None:
        watchdog.record(job_name, ok=True)


def _scheduled_status(config: BotConfig) -> str:
    scheduled = config.scheduled_screener
    if not scheduled.enabled:
        return "disabled"
    if not scheduled.times:
        return "enabled, no times configured"
    return "enabled at " + ", ".join(scheduled.times)


def _alerts_status(config: BotConfig) -> str:
    alerts = config.alerts
    if not alerts.enabled:
        return "disabled"
    return f"enabled, every {alerts.interval_minutes}m"


def _job_status_report(watchdog: JobWatchdog) -> str:
    """Per-job freshness lines for /status."""
    statuses = watchdog.statuses()
    if not statuses:
        return "no scheduled jobs registered"
    lines = []
    for job in statuses:
        if job.last_run is None:
            icon, detail = "•", "never ran"
        elif job.last_ok:
            icon = "✅"
            detail = f"last run {job.last_run.strftime('%Y-%m-%d %H:%M')}, ok"
        else:
            icon = "❌"
            detail = f"last run {job.last_run.strftime('%Y-%m-%d %H:%M')}, failed"
        overdue = " ⚠️ overdue" if job.overdue else ""
        lines.append(f"{icon} {job.name} ({job.schedule}): {detail}{overdue}")
    return "\n".join(lines)


# Benchmark display names for the daily-report regime banner, keyed by market.
_REGIME_BANNER_LABELS = (("india", "NIFTY"), ("us", "S&P 500"))


def _regime_banner(market_data, markets: set[str]) -> str | None:
    """One-line market regime banner, e.g. ``🌊 NIFTY: Bull | S&P 500: Pullback``.

    Returns None when no regime data is available so the daily report is sent
    unchanged — a banner failure must never block or delay the report.
    """
    if market_data is None:
        return None
    parts: list[str] = []
    for market, label in _REGIME_BANNER_LABELS:
        if market not in markets:
            continue
        try:
            summary = market_data.regime_summary(market)
        except Exception:
            logging.exception("regime banner failed for %s", market)
            summary = None
        if summary:
            parts.append(f"{label}: {summary}")
    if not parts:
        return None
    return escape("🌊 " + " | ".join(parts))


# ---------------------------------------------------------------------------
# Paper Trading Scheduled Jobs
# ---------------------------------------------------------------------------

# Schedule times (IST unless noted)
_INDIA_EVENING_TIME = "16:00"  # India market close
_INDIA_MORNING_TIME = "09:20"  # India market open

# US times are wall-clock America/New_York and scheduled with that tzinfo
# directly (see _schedule_paper_trading_jobs), so DST is handled automatically
# rather than drifting via a fixed IST offset.
_US_EVENING_TIME = "16:00"  # US market close (America/New_York)
_US_MORNING_TIME = "09:45"  # 15 min after the open so the provider has published today's daily bar (fills use the official session open, so the delay does not change fill prices)
_US_MARKET_TZ = ZoneInfo("America/New_York")

_PAPER_DAILY_SUMMARY_TIME = "18:00"
_PAPER_WEEKLY_SUMMARY_DAY = 6  # Sunday
_PAPER_WEEKLY_SUMMARY_TIME = "10:00"


def _schedule_paper_trading_jobs(
    app: Application,
    config: BotConfig,
    paper_engine: PaperEngine,
    notifier: _AdminNotifier | None = None,
    watchdog: JobWatchdog | None = None,
) -> None:
    """Register all paper trading scheduled jobs."""
    if not config.paper_trading.portfolios:
        logging.info("paper trading: no portfolios configured, skipping scheduling")
        return
    if app.job_queue is None:
        logging.warning("paper trading disabled: application has no job queue")
        return

    tz = ZoneInfo(config.timezone)
    targets = config.scheduled_screener.chat_ids or config.telegram.allowed_chat_ids

    # Determine which markets are active
    markets = {
        pf.market for pf in config.paper_trading.portfolios.values() if pf.enabled
    }

    def _record(job_name: str, ok: bool) -> None:
        if watchdog is not None:
            watchdog.record(job_name, ok=ok)

    async def _evening_callback(
        context: ContextTypes.DEFAULT_TYPE, market: str = "india"
    ) -> None:
        try:
            # Run evening signals for portfolios of this market
            market_reports = await asyncio.to_thread(
                paper_engine.run_evening_signals, None, market
            )
            _record(f"paper-evening-{market}", ok=True)
            if market_reports:
                pending_count = sum(r.pending_orders for r in market_reports)
                notes = [note for report in market_reports for note in report.notes]
                if pending_count > 0 or notes:
                    summary = (
                        f"📋 Paper Trading ({market.upper()}): "
                        f"{pending_count} pending orders created for tomorrow's fill."
                    )
                    if notes:
                        summary += "\n" + "\n".join(f"ℹ️ {note}" for note in notes)
                    for chat_id in targets:
                        try:
                            await context.bot.send_message(
                                chat_id=chat_id, text=summary
                            )
                        except Exception:
                            logging.exception(
                                "failed to send paper evening summary to %s", chat_id
                            )
        except Exception as exc:
            _record(f"paper-evening-{market}", ok=False)
            logging.exception("paper evening signals failed for %s", market)
            if notifier:
                await notifier.notify(context.bot, f"paper-evening-{market}", exc)

    async def _morning_callback(
        context: ContextTypes.DEFAULT_TYPE, market: str = "india"
    ) -> None:
        try:
            market_reports = await asyncio.to_thread(
                paper_engine.run_morning_fills, None, market
            )
            _record(f"paper-morning-{market}", ok=True)
            has_actions = any(r.actions for r in market_reports)
            has_issues = any(r.errors or r.notes for r in market_reports)
            if market_reports and (has_actions or has_issues):
                if has_actions:
                    # format_daily_report already appends ⚠️ errors and ℹ️ notes
                    report_text = format_daily_report(market_reports)
                else:
                    lines = [
                        f"📋 Paper Trading ({market.upper()}) morning: no fills."
                    ]
                    for report in market_reports:
                        for error in report.errors:
                            lines.append(f"⚠️ {error}")
                        for note in report.notes:
                            lines.append(f"ℹ️ {note}")
                    report_text = "\n".join(lines)
                for chat_id in targets:
                    for msg in split_messages(report_text):
                        try:
                            await context.bot.send_message(
                                chat_id=chat_id,
                                text=msg,
                                parse_mode=ParseMode.HTML,
                            )
                        except Exception:
                            logging.exception(
                                "failed to send paper morning report to %s", chat_id
                            )
        except Exception as exc:
            _record(f"paper-morning-{market}", ok=False)
            logging.exception("paper morning fills failed for %s", market)
            if notifier:
                await notifier.notify(context.bot, f"paper-morning-{market}", exc)

    async def _daily_summary_callback(
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        try:
            statuses = await asyncio.to_thread(paper_engine.get_all_portfolios_status)
            _record("paper-daily-summary", ok=True)
            if not statuses:
                return
            report = format_portfolios_list(statuses)
            for chat_id in targets:
                for msg in split_messages(report):
                    try:
                        await context.bot.send_message(
                            chat_id=chat_id,
                            text=msg,
                            parse_mode=ParseMode.HTML,
                        )
                    except Exception:
                        logging.exception(
                            "failed to send paper daily summary to %s", chat_id
                        )
        except Exception as exc:
            _record("paper-daily-summary", ok=False)
            logging.exception("paper daily summary failed")
            if notifier:
                await notifier.notify(context.bot, "paper-daily-summary", exc)

    async def _weekly_summary_callback(
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        try:
            from datetime import timedelta

            statuses = await asyncio.to_thread(paper_engine.get_all_portfolios_status)
            _record("paper-weekly-summary", ok=True)
            if not statuses:
                return
            # Gather trades from the past week
            weekly_trades: dict[str, list[dict]] = {}
            curves: dict[str, list[tuple[str, float]]] = {}
            for status in statuses:
                pf = status["portfolio"]
                all_trades = await asyncio.to_thread(
                    paper_engine.get_all_trades, pf["name"]
                )
                all_trades = all_trades or []
                week_ago = (
                    (datetime.now(ZoneInfo(config.timezone)) - timedelta(days=7))
                    .date()
                    .isoformat()
                )
                recent = [t for t in all_trades if t["exit_date"] >= week_ago]
                weekly_trades[pf["name"]] = recent
                curves[pf["name"]] = await asyncio.to_thread(
                    paper_engine.equity_curve, pf["name"]
                )
            report = format_weekly_report(statuses, weekly_trades)
            png = await asyncio.to_thread(render_equity_curve, curves)
            for chat_id in targets:
                for msg in split_messages(report):
                    try:
                        await context.bot.send_message(
                            chat_id=chat_id,
                            text=msg,
                            parse_mode=ParseMode.HTML,
                        )
                    except Exception:
                        logging.exception(
                            "failed to send paper weekly summary to %s", chat_id
                        )
                if png is not None:
                    try:
                        await context.bot.send_photo(chat_id=chat_id, photo=png)
                    except Exception:
                        logging.exception(
                            "failed to send paper weekly equity curve to %s", chat_id
                        )
        except Exception as exc:
            _record("paper-weekly-summary", ok=False)
            logging.exception("paper weekly summary failed")
            if notifier:
                await notifier.notify(context.bot, "paper-weekly-summary", exc)

    # Schedule evening signal evaluation
    if "india" in markets:
        h, m = (int(p) for p in _INDIA_EVENING_TIME.split(":"))
        app.job_queue.run_daily(
            lambda ctx: asyncio.ensure_future(_evening_callback(ctx, "india")),
            time=time(hour=h, minute=m, tzinfo=tz),
            name="paper-evening-india",
        )
        h, m = (int(p) for p in _INDIA_MORNING_TIME.split(":"))
        app.job_queue.run_daily(
            lambda ctx: asyncio.ensure_future(_morning_callback(ctx, "india")),
            time=time(hour=h, minute=m, tzinfo=tz),
            name="paper-morning-india",
        )

    if "us" in markets:
        h, m = (int(p) for p in _US_EVENING_TIME.split(":"))
        app.job_queue.run_daily(
            lambda ctx: asyncio.ensure_future(_evening_callback(ctx, "us")),
            time=time(hour=h, minute=m, tzinfo=_US_MARKET_TZ),
            name="paper-evening-us",
        )
        h, m = (int(p) for p in _US_MORNING_TIME.split(":"))
        app.job_queue.run_daily(
            lambda ctx: asyncio.ensure_future(_morning_callback(ctx, "us")),
            time=time(hour=h, minute=m, tzinfo=_US_MARKET_TZ),
            name="paper-morning-us",
        )

    # Daily summary
    h, m = (int(p) for p in _PAPER_DAILY_SUMMARY_TIME.split(":"))
    app.job_queue.run_daily(
        _daily_summary_callback,
        time=time(hour=h, minute=m, tzinfo=tz),
        name="paper-daily-summary",
    )

    # Weekly summary (Sunday)
    h, m = (int(p) for p in _PAPER_WEEKLY_SUMMARY_TIME.split(":"))
    app.job_queue.run_daily(
        _weekly_summary_callback,
        time=time(hour=h, minute=m, tzinfo=tz),
        days=(_PAPER_WEEKLY_SUMMARY_DAY,),
        name="paper-weekly-summary",
    )

    if watchdog is not None:
        if "india" in markets:
            watchdog.register_cron("paper-evening-india", [_INDIA_EVENING_TIME])
            watchdog.register_cron("paper-morning-india", [_INDIA_MORNING_TIME])
        if "us" in markets:
            watchdog.register_cron(
                "paper-evening-us", [_US_EVENING_TIME], timezone=str(_US_MARKET_TZ)
            )
            watchdog.register_cron(
                "paper-morning-us", [_US_MORNING_TIME], timezone=str(_US_MARKET_TZ)
            )
        watchdog.register_cron("paper-daily-summary", [_PAPER_DAILY_SUMMARY_TIME])
        watchdog.register_cron(
            "paper-weekly-summary",
            [_PAPER_WEEKLY_SUMMARY_TIME],
            days=(_PAPER_WEEKLY_SUMMARY_DAY,),
        )

    logging.info(
        "paper trading: scheduled %d jobs for markets %s",
        sum(
            [
                2 * len(markets),  # evening + morning per market
                1,  # daily summary
                1,  # weekly summary
            ]
        ),
        markets,
    )
