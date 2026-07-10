# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

```bash
uv sync --all-groups       # install all deps including dev
uv run python -m screener_bot   # run the bot locally

uv run pytest              # run all tests
uv run pytest tests/test_alerts.py   # run a single test file
uv run pytest -k "test_name"         # run a single test by name

uv run ruff check $(git ls-files '*.py')          # lint
uv run ruff format --check $(git ls-files '*.py') # format check
uv run ruff format $(git ls-files '*.py')         # auto-format
uv run mypy                # type-check screener_bot/ (strict, with suppressions)
```

## Architecture

The bot is a `python-telegram-bot` (v21+) polling bot that wraps a sibling `screener` package.

**Entry point**: `main.py` → `screener_bot/__main__.py` → `build_application()` in `bot.py`.

**Configuration** (`config.py`):
- `EnvSettings` (pydantic-settings): reads `.env` for `TELEGRAM_BOT_TOKEN`, `TELEGRAM_ALLOWED_CHAT_IDS`, `TURSO_DATABASE_URL`, `TURSO_AUTH_TOKEN`, `LOG_LEVEL`.
- `BotConfig` (pydantic): portfolio items, rulesets, scheduled screener times, alert thresholds, timezone. Defaults live as constants (`DEFAULT_*`) at the bottom of `config.py`; an optional `config/bot.yaml` (see `config/bot.yaml.example`) overrides timezone, scheduled_screener, alerts, paper, resilience, rulesets, and technical_snapshot — omitted keys keep their defaults, and validation errors fail fast at startup.
- Portfolio items are fetched at startup from Turso/libSQL via `portfolio_store.py` (table `bot_portfolio`); Telegram settings come from `.env`. Neither is read from YAML.

**Services** (all injected into `build_application`):
- `TechnicalService` (`technical.py`): fetches ~370 days of OHLCV from yfinance via the `screener` package, evaluates Pine-like expressions (RSI, EMA, ATR, etc.). Uses `CachedPriceFetcher` (30-min TTL) to avoid redundant fetches across `/check_portfolio`, `/stock`, and the hourly alert job.
- `AlertService` (`alerts.py`): diff-based alert engine. On each run it computes boolean flags per holding (entry/exit signal, 52w high/low, volume spike), diffs against the previous baseline, and only reports what changed. First run is always a silent baseline.
- `ScheduledScreenerService` (`scheduled_screener.py`): runs the built-in screens in-process via `screener_runner.py` (`screener.screen_workflow`), diffs symbol lists against the previous snapshot to report added/removed entries. Delta reports carry [Watch]/[Conviction]/[Paper buy] inline buttons for added symbols.
- `InsightsService` (`insights.py`): conviction scoring, seasonality stats, unusual-volume detection, and position sizing (`/conviction`, `/seasonality`, `/uvol`, `/size`), sharing `TechnicalService`'s price cache. `/chart` renders price+EMA20/50/200 PNGs via `charts.py`.
- `WatchlistStore` (`watchlist_store.py`): `/watch`, `/unwatch`, `/watchlist`; Turso table `bot_watchlist` with JSON fallback `~/.screener_bot/watchlist.json`. Watchlist symbols get a reduced alert pass (entry signal, 52w high/low, volume spike) in the hourly job.
- Paper trading (`paper/`): `PaperTradingEngine` (`engine.py`) with signal-driven entries/exits, regime-gated new entries (`paper.regime_gate`, benchmark regime via `paper/market_data.py` — NIFTY for India, S&P for US; bear blocks entries, data gaps fail open), `/paper_*` commands including `/paper_metrics` (compute_metrics + benchmark comparison + equity-curve PNG).
- `JobWatchdog` (`watchdog.py`): in-memory last-run/outcome registry for every scheduled job; `/status` shows per-job health with ⚠️ overdue flags.
- Diff-state persistence: both services store their baselines in the Turso `bot_state` key-value table via `state_store.py` when Turso is configured (loads prefer Turso, saves mirror to both), falling back transparently to the local JSON files `~/.screener_bot/alert_state.json` / `screener_snapshots.json`. Turso errors never crash a run.
- `OwnershipService` (`ownership.py`): per-holding ownership/promoter data.

**Scheduled jobs** (registered in `bot.py::_post_init`):
- Daily portfolio report at `06:00` local time (configurable timezone, default `Asia/Kolkata`), prefixed with a market-regime banner (omitted if regime data is unavailable).
- Screener jobs at configured times (default `16:00` and `02:30`).
- Hourly alert check (interval configurable via `alerts.interval_minutes`), covering portfolio holdings and the watchlist.
- Paper-trading jobs per market (evening entry/exit evaluation, morning fills) plus daily and weekly (with equity-curve PNG) paper summaries.
- Every job records its run into `JobWatchdog` for `/status`.

**Authorization**: `_guard()` in `bot.py` checks every command against `config.telegram.allowed_chat_ids`; the callback-query dispatcher applies the same check. The chat ID list comes from `TELEGRAM_ALLOWED_CHAT_IDS` in `.env`.

**Inline buttons**: one `CallbackQueryHandler` dispatches callback data of the form `action|market|symbol` (≤64 bytes) for actions `cv` (conviction), `c` (chart), `d` (detail), `w` (watch), `pb` (paper buy), `rs` (raise stop).

**Message splitting**: Telegram has a 4096-char limit; `formatting.py::split_messages` handles this.

## Key Design Constraints

- All CPU-bound work (price fetches, indicator eval, alert diff) runs in `asyncio.to_thread()` to avoid blocking the event loop.
- Data gaps never produce spurious alerts — missing price data preserves the previous baseline rather than clearing it.
- `CachedPriceFetcher` is shared between `TechnicalService`, `AlertService`, `InsightsService`, and the paper engine's market data (passed via constructor) so jobs and commands don't double-fetch. The fetch stack is `CachedPriceFetcher(ResilientPriceFetcher(...))` (`pricecache.py`): retries with backoff and a circuit breaker sit under the cache, and a breaker-open condition surfaces as an empty (uncached) result — i.e. a data gap, never a signal.
- The `screener` package is a git dependency (`github.com/KarneeshkarV/screener`); its `backtester.data` and `backtester.pine` modules provide the price fetcher and expression evaluator respectively.
