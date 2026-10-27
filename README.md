## Screener Bot

Telegram polling bot that sends screener digests and watchlist alerts, built on the sibling `../screener` package.
It sends a message only when there is something new to read.

### Setup

```bash
uv sync
cp .env.example .env
```

Edit `.env` with `TELEGRAM_BOT_TOKEN`, `TELEGRAM_ALLOWED_CHAT_IDS`, and the Turso credentials.
The watchlist lives in the Turso `bot_watchlist` table, with `~/.screener_bot/watchlist.json` as a fallback.
To override the built-in defaults (screener commands, alert thresholds, schedule times, rulesets), copy `config/bot.yaml.example` to `config/bot.yaml` and edit it.
The file is optional, and any omitted key keeps its default.

Run locally:

```bash
uv run python -m screener_bot
```

### Commands

- `/start`, `/help`
- `/status` - bot status plus per-job health (last run, failed and overdue flags)
- `/run` - run the screeners now and show new symbols (`/run india ema` for one screener)
- `/run_all` - run all screeners and show the full lists
- `/watch SYMBOL [us|india]`, `/unwatch SYMBOL`, `/watchlist` - manage the watchlist
- `/stock SYMBOL [us|india]` - detailed technicals plus a candlestick chart
- `/chart SYMBOL [1m|3m|6m|1y] [us|india]` - price chart with EMA overlays
- `/conviction SYMBOL [us|india]` - composite conviction card
- `/seasonality SYMBOL [us|india]` - monthly seasonality stats
- `/uvol SYMBOL [us|india]` - unusual-volume reading (RVOL and z-score)
- `/size SYMBOL STOP [risk=1] [capital=1000000]` - position sizing

Screener digests carry Watch and Conviction buttons for new symbols.
Watchlist alerts carry Chart and Detail buttons.

Only chat IDs listed in `TELEGRAM_ALLOWED_CHAT_IDS` can use the bot.

### Screener digest

The screeners run at 16:00 and 02:30 (bot timezone, default `Asia/Kolkata`).
Each run is compared with the previous run, and the digest lists only screens with new symbols.
Failed screens go on one line at the end; the failure detail goes to the logs.
A screen that returns zero rows is not a failure: it keeps its previous list and is not shown.
A scheduled run with no new symbols and no failures sends nothing.
A manual `/run` always replies.

```
Screener - 27 Oct 16:00

India GARP - 3 new
TATAELXSI, KPITTECH, PERSISTENT

Failed: US GARP (timeout)
```

### Watchlist alerts

The bot checks the watchlist on an interval (default hourly).
Each symbol is checked only while its own market is open:
India 09:15-15:30 IST and US 09:30-16:00 New York time, Monday to Friday.
Exchange holidays are not modelled.
It sends a message only when one of these turned on since the last check:

- the ruleset entry signal,
- a new 52-week high or low,
- a volume spike: RVOL at or above `volume_spike_multiple` times the 20-day average, or a 90-day volume z-score at or above `volume_z_threshold`.

Each symbol gets one aligned line, and entry signals and 52-week events come first:

```
Watchlist - 27 Oct 14:00
ROLEXRINGS  Rs 1,480.00 (+4.1%)  entry signal
NVDA        $182.10 (+1.2%)      volume 2.4x avg
```

The first run records a silent baseline, and data gaps never produce spurious alerts.
State is persisted to the Turso `bot_state` table when Turso is configured, so it survives redeploys.
`~/.screener_bot/watchlist_alert_state.json` is the local fallback and mirror.
Configure it under `alerts:` in `config/bot.yaml`:

```yaml
alerts:
  enabled: true
  interval_minutes: 60
  volume_spike_multiple: 2.0
  volume_z_threshold: 2.0
  # chat_ids: []   # defaults to TELEGRAM_ALLOWED_CHAT_IDS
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
