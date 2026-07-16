## Screener Bot

Telegram polling bot for on-demand portfolio checks using the sibling
`../screener` package.

### Setup

```bash
uv sync
cp .env.example .env
```

Edit `.env` with `TELEGRAM_BOT_TOKEN`, `TELEGRAM_ALLOWED_CHAT_IDS`, and the
Turso credentials; holdings live in the Turso `bot_portfolio` table. To
override the built-in defaults (screener commands, alert thresholds, schedule
times, rulesets), copy `config/bot.yaml.example` to `config/bot.yaml` and edit
it — the file is optional and any omitted key keeps its default.

Run locally:

```bash
uv run python -m screener_bot
```

### Commands

- `/start`
- `/help`
- `/status` — bot status plus per-job health (last run, ⚠️ overdue flags)
- `/run` — run screener changes now (`/run india ema` for one screener)
- `/run_all` — run all screeners and show the full lists
- `/check_portfolio` — check every configured holding
- `/stock SYMBOL [us|india]` — detailed technicals plus a candlestick chart
  (EMA 20/50/200 overlay + volume)
- `/chart SYMBOL [1m|3m|6m|1y] [us|india]` — price chart with EMA overlays
- `/conviction SYMBOL [us|india]` — composite conviction card
- `/seasonality SYMBOL [us|india]` — monthly seasonality stats
- `/uvol SYMBOL [us|india]` — unusual-volume reading (RVOL / z-score)
- `/size SYMBOL STOP [risk=1] [capital=1000000]` — position sizing
- `/add SYMBOL AVG_PRICE [us|india] [sl=STOP]` — add or update a holding
- `/remove SYMBOL` / `/setstop SYMBOL STOP` — manage holdings
- `/watch SYMBOL [us|india]` / `/unwatch SYMBOL` / `/watchlist` — watchlist
  (watched symbols also get hourly change alerts)
- `/alerts` — run a change check now
- `/paper_status`, `/paper_portfolios`, `/paper_trades`, `/paper_metrics`,
  `/paper_enable`, `/paper_disable`, `/paper_reset` — paper-trading book
  (`/paper_metrics` includes a benchmark comparison and equity-curve chart)

Reports also carry inline buttons: screener deltas offer [Watch],
[Conviction] and [Paper buy] on added symbols; alerts offer [Chart]/[Detail]
and [Raise stop] when a paper position is open.

Only chat IDs listed in `telegram.allowed_chat_ids` can use the bot.

### Paper engine cutover

The bot defaults to its legacy paper engine. To use the durable, risk-gated
`execution-trade` engine, set the feature flag in `config/bot.yaml`:

```yaml
paper:
  engine: execution_trade
```

Flip `paper.engine` only while the bot is stopped, not during a live deploy
overlap: the migration snapshot must not race the legacy engine's scheduled
jobs still writing the source tables.

On the first startup with that flag, the bot copies each configured legacy
portfolio, open position, pending order, enabled state, cash balance, and
closed-trade history into execution-trade's account-scoped tables. The marker
and copied state live in the same Turso database, so an interrupted migration
is cleaned up and retried; an already completed migration is not applied
twice. Existing execution-trade state without a migration marker is never
overwritten.

Legacy open positions may contain fractional shares while execution-trade
places whole-share orders. Migration floors only open quantities and refunds
the removed fraction at the slipped entry cost. Historical closed trades keep
their fractional quantities. The four legacy tables are never modified.

To roll back, stop the bot, change `paper.engine` to `legacy`, and restart. The
legacy engine resumes from its untouched pre-cutover rows. Trades made after
cutover are intentionally not mirrored back, so compare both engines during a
paper-only observation window before treating the new state as authoritative.

### Alerts

The bot runs a change-based check on every holding on a recurring interval
(default hourly) and only messages you when something changed since the last
check:

- entry/exit ruleset signal flips,
- a new 52-week high or low,
- price moving within `near_high_pct`% of the 52-week high,
- a volume spike: RVOL above `volume_spike_multiple`× the 20-day average, or
  a 90-day volume z-score above `volume_z_threshold`.

The first run records a silent baseline, and data gaps never produce spurious
alerts. State is persisted to the Turso `bot_state` table when Turso is
configured (so it survives redeploys), with `~/.screener_bot/alert_state.json`
as a local fallback/mirror. Configure it under `alerts:` in `config/bot.yaml`:

```yaml
alerts:
  enabled: true
  interval_minutes: 60
  near_high_pct: 15
  volume_spike_multiple: 2.0
  volume_z_threshold: 2.0
  # chat_ids: []   # defaults to telegram.allowed_chat_ids
```

### Deployment

`render.yaml` defines a Render worker that starts polling with:

```bash
uv run python -m screener_bot
```

For deployment, replace the local editable screener source in `pyproject.toml`
with:

```toml
[tool.uv.sources]
screener = { git = "https://github.com/KarneeshkarV/screener.git" }
```
