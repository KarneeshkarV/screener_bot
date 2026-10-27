from __future__ import annotations

import asyncio
import logging
import math
from datetime import datetime, time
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

from .alerts import AlertService
from .charts import render_price_chart
from .config import BotConfig, EnvSettings, WatchItem
from .formatting import format_detail_report, split_messages
from .insights import (
    InsightsService,
    format_conviction_card,
    format_position_size,
    format_seasonality,
    format_unusual_volume,
)
from .scheduled_screener import ScheduledScreenerService, send_screener_report
from .technical import TechnicalService
from .watchdog import JobWatchdog
from .watchlist_store import WatchlistStore


HELP_TEXT = (
    "Commands:\n"
    "/run - run the screeners now and show new symbols\n"
    "/run india ema - run one screener and show its new symbols\n"
    "/run_all - run all screeners and show the current lists\n"
    "/run_all india ema - run one screener and show all returned rows\n"
    "/stock SYMBOL - detailed technicals + chart for any symbol\n"
    "/chart SYMBOL [1m|3m|6m|1y] [us|india] - price chart with EMA overlays\n"
    "/conviction SYMBOL [us|india] - composite conviction card\n"
    "/seasonality SYMBOL [us|india] - monthly seasonality stats\n"
    "/uvol SYMBOL [us|india] - unusual-volume reading (RVOL/z-score)\n"
    "/size SYMBOL STOP [risk=1] [capital=1000000] - position sizing\n"
    "/watch SYMBOL [us|india] - add a symbol to the watchlist\n"
    "/unwatch SYMBOL - remove a symbol from the watchlist\n"
    "/watchlist - list watched symbols with a one-line quote\n"
    "/status - show bot status and scheduled job health\n"
    "/help - show this help"
)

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
# ``"<action>|<market>|<symbol>"``, truncated to Telegram's 64-byte limit and parsed defensively.
CALLBACK_CHART = "c"
CALLBACK_DETAIL = "d"
CALLBACK_WATCH = "w"
CALLBACK_CONVICTION = "cv"
_CALLBACK_ACTIONS = (
    CALLBACK_CHART,
    CALLBACK_DETAIL,
    CALLBACK_WATCH,
    CALLBACK_CONVICTION,
)
# Cap inline buttons so an alert / screener message never sprouts a huge grid.
_ALERT_BUTTON_LIMIT = 6
_SCREENER_BUTTON_LIMIT = 6

BOT_COMMANDS = [
    BotCommand("start", "Start the bot"),
    BotCommand("help", "Show available commands"),
    BotCommand("status", "Show bot status and scheduled job health"),
    BotCommand("run", "Run the screeners and show new symbols"),
    BotCommand("run_all", "Run all screeners and show current lists"),
    BotCommand("stock", "Detailed technicals + chart for any symbol"),
    BotCommand("chart", "Price chart with EMA overlays"),
    BotCommand("conviction", "Composite conviction card for a symbol"),
    BotCommand("seasonality", "Monthly seasonality stats for a symbol"),
    BotCommand("uvol", "Unusual-volume reading for a symbol"),
    BotCommand("size", "Position sizing from stop and risk budget"),
    BotCommand("watch", "Add a symbol to the watchlist"),
    BotCommand("unwatch", "Remove a symbol from the watchlist"),
    BotCommand("watchlist", "List watched symbols with a one-line quote"),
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


def _callback_data(action: str, market: str, symbol: str) -> str:
    """Compact ``action|market|symbol`` callback data (≤64 bytes)."""
    raw = f"{action}|{market}|{symbol}".encode("utf-8")[:64]
    return raw.decode("utf-8", errors="ignore")


def _alert_keyboard(changed: list[tuple[str, str]]) -> InlineKeyboardMarkup | None:
    """One [Chart] [Detail] row per changed symbol, capped for sanity."""
    buttons: list[list[InlineKeyboardButton]] = []
    for symbol, market in changed[:_ALERT_BUTTON_LIMIT]:
        label = symbol.split(":")[-1]
        buttons.append(
            [
                InlineKeyboardButton(
                    f"Chart {label}",
                    callback_data=_callback_data(CALLBACK_CHART, market, symbol),
                ),
                InlineKeyboardButton(
                    f"Detail {label}",
                    callback_data=_callback_data(CALLBACK_DETAIL, market, symbol),
                ),
            ]
        )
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
                    f"Watch {label}",
                    callback_data=_callback_data(CALLBACK_WATCH, market, symbol),
                ),
                InlineKeyboardButton(
                    f"Conviction {label}",
                    callback_data=_callback_data(CALLBACK_CONVICTION, market, symbol),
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
        text = f"Job {job_name} failed: {type(error).__name__} at {timestamp}"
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


def build_application(
    settings: EnvSettings,
    config: BotConfig,
    technical_service: TechnicalService | None = None,
    screener_service: ScheduledScreenerService | None = None,
    alert_service: AlertService | None = None,
    insights_service: InsightsService | None = None,
    watchlist_store: WatchlistStore | None = None,
) -> Application:
    if not settings.telegram_bot_token:
        raise RuntimeError("TELEGRAM_BOT_TOKEN is required")

    watchlist_store = watchlist_store or WatchlistStore()
    technical_service = technical_service or TechnicalService(config)
    screener_service = screener_service or ScheduledScreenerService(config)
    # Share the technical service (and its price cache) with the alert engine.
    alert_service = alert_service or AlertService(config, technical_service)
    # Shares the technical service's price cache for on-demand analysis.
    insights_service = insights_service or InsightsService(technical_service)
    app = Application.builder().token(settings.telegram_bot_token).build()
    notifier = _AdminNotifier(config)
    # In-process job watchdog backing the /status job-health section.
    watchdog = JobWatchdog(config.timezone)
    # Prevents two watchlist alert runs from overlapping.
    alert_lock = asyncio.Lock()

    async def start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if await _guard(config, update) and update.message:
            await update.message.reply_text(
                "Screener bot is ready. Use /run or /watchlist."
            )

    async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if await _guard(config, update) and update.message:
            await update.message.reply_text(HELP_TEXT)

    async def status(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if await _guard(config, update) and update.message:
            await update.message.reply_text(
                f"Timezone: {config.timezone}\n"
                f"Scheduled screener: {_scheduled_status(config)}\n"
                f"Watchlist alerts: {_alerts_status(config)}\n"
                f"Jobs:\n{_job_status_report(watchdog)}"
            )

    async def run(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if await _guard(config, update) and update.effective_chat and update.message:
            query = " ".join(context.args) if context.args else None
            label = (
                f"Running screener for {query}..." if query else "Running screeners..."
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

    def _watchlist_items() -> list[WatchItem]:
        """Watchlist entries as items for the alert engine (blocking)."""
        entries = watchlist_store.list_entries()
        return [
            WatchItem.model_validate(
                {"symbol": entry["symbol"], "market": entry["market"]}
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
            await update.message.reply_text(f"Watching {symbol} ({market}).")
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
        lines = ["<b>Watchlist</b>"]
        for entry in entries:
            symbol = entry["symbol"]
            market = entry["market"]
            label = escape(symbol.split(":")[-1])
            try:
                status = technical_service.detail(symbol, market)
            except Exception:  # a single bad symbol must not sink the list
                logging.exception("watchlist quote failed for %s", symbol)
                status = None
            if status is None or status.close is None:
                lines.append(f"<b>{label}</b> <i>no data</i>")
                continue
            currency = "Rs " if (status.market or market) == "india" else "$"
            daily = (
                f" ({status.daily_change_pct:+.2f}%)"
                if status.daily_change_pct is not None
                else ""
            )
            lines.append(f"<b>{label}</b> {currency}{status.close:,.2f}{daily}")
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

    def _alert_pass(markets: set[str]) -> tuple[str | None, list[tuple[str, str]]]:
        """Run the watchlist alert diff on a worker thread."""
        report = alert_service.evaluate_watchlist(_watchlist_items(), markets)
        return report, list(alert_service.last_changed)

    async def _alert_check(context: ContextTypes.DEFAULT_TYPE) -> None:
        markets = _open_markets(datetime.now(ZoneInfo("UTC")))
        if not markets:
            # Outside market hours prices do not move, so there is nothing to
            # report. A skip counts as a healthy run for the watchdog.
            watchdog.record(ALERT_JOB_NAME, ok=True)
            return
        if alert_lock.locked():
            logging.warning("alert check skipped: previous run still in progress")
            return
        async with alert_lock:
            try:
                report, changed = await asyncio.to_thread(_alert_pass, markets)
            except Exception as exc:
                watchdog.record(ALERT_JOB_NAME, ok=False)
                logging.exception("scheduled alert check failed")
                await notifier.notify(context.bot, ALERT_JOB_NAME, exc)
                return
            watchdog.record(ALERT_JOB_NAME, ok=True)
            if not report:
                return
            keyboard = _alert_keyboard(changed)
            for chat_id in alert_service.chat_ids():
                messages = split_messages(report)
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
            await message.reply_text(f"Watching {symbol} ({resolved}).")
        else:
            await message.reply_text(f"{symbol} is already on the watchlist.")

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

    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("help", help_command))
    app.add_handler(CommandHandler("status", status))
    app.add_handler(CommandHandler("run", run))
    app.add_handler(CommandHandler("run_all", run_all))
    app.add_handler(CommandHandler("stock", stock))
    app.add_handler(CommandHandler("chart", chart_cmd))
    app.add_handler(CommandHandler("conviction", conviction_cmd))
    app.add_handler(CommandHandler("seasonality", seasonality_cmd))
    app.add_handler(CommandHandler("uvol", uvol_cmd))
    app.add_handler(CommandHandler("size", size_cmd))
    app.add_handler(CommandHandler("watch", watch_cmd))
    app.add_handler(CommandHandler("unwatch", unwatch_cmd))
    app.add_handler(CommandHandler("watchlist", watchlist_cmd))

    app.add_handler(CallbackQueryHandler(on_callback, pattern=r"^(?:cv|c|d|w)\|"))
    app.post_init = _post_init(
        config, screener_service, _alert_check, notifier, watchdog
    )
    return app


async def _register_commands(app: Application) -> None:
    await app.bot.set_my_commands(BOT_COMMANDS)


def _post_init(
    config: BotConfig,
    screener_service: ScheduledScreenerService,
    alert_callback,
    notifier: _AdminNotifier | None = None,
    watchdog: JobWatchdog | None = None,
):
    async def post_init(app: Application) -> None:
        await _register_commands(app)
        _schedule_screener_jobs(app, config, screener_service, notifier, watchdog)
        _schedule_alert_jobs(app, config, alert_callback, watchdog)

    return post_init


ALERT_JOB_NAME = "watchlist-alerts"

# Regular cash sessions, Monday to Friday, in each exchange's own time zone.
# Exchange holidays are not modelled; on a holiday the run finds no new bar
# and the diff reports nothing.
_MARKET_SESSIONS = (
    ("india", ZoneInfo("Asia/Kolkata"), time(9, 15), time(15, 30)),
    ("us", ZoneInfo("America/New_York"), time(9, 30), time(16, 0)),
)


def _open_markets(now: datetime) -> set[str]:
    """The markets whose cash session is open at ``now``."""
    open_now = set()
    for market, tz, open_at, close_at in _MARKET_SESSIONS:
        local = now.astimezone(tz)
        if local.weekday() < 5 and open_at <= local.time() <= close_at:
            open_now.add(market)
    return open_now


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
        name=ALERT_JOB_NAME,
    )
    if watchdog is not None:
        watchdog.register_interval(ALERT_JOB_NAME, interval)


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
            context, service, keyboard_factory=_screener_keyboard, quiet=True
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
    return f"enabled, every {alerts.interval_minutes}m in market hours"


def _job_status_report(watchdog: JobWatchdog) -> str:
    """Per-job freshness lines for /status."""
    statuses = watchdog.statuses()
    if not statuses:
        return "no scheduled jobs registered"
    lines = []
    for job in statuses:
        if job.last_run is None:
            detail = "never ran"
        elif job.last_ok:
            detail = f"last run {job.last_run.strftime('%Y-%m-%d %H:%M')}, ok"
        else:
            detail = f"last run {job.last_run.strftime('%Y-%m-%d %H:%M')}, FAILED"
        overdue = ", OVERDUE" if job.overdue else ""
        lines.append(f"- {job.name} ({job.schedule}): {detail}{overdue}")
    return "\n".join(lines)
