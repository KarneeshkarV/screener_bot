from __future__ import annotations

from html import escape
from typing import Any

from .technical import DetailStatus


TELEGRAM_LIMIT = 4096
SAFE_LIMIT = 3800


def _fmt_number(value: Any, digits: int = 2) -> str:
    if value is None:
        return "n/a"
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, (int, float)):
        return f"{value:.{digits}f}"
    return str(value)


def _currency(market: str) -> str:
    return "₹" if market == "india" else "$"


def _rsi_zone(value: float) -> str:
    if value >= 70:
        return "overbought"
    if value >= 55:
        return "bullish"
    if value <= 30:
        return "oversold"
    if value <= 45:
        return "bearish"
    return "neutral"


def _vs(close: float, level: float | None) -> str:
    if level is None:
        return "n/a"
    pct = ((close - level) / level) * 100
    arrow = "▲" if close >= level else "▼"
    return f"{level:.2f}  ({arrow}{abs(pct):.2f}%)"


def format_detail_report(status: DetailStatus) -> str:
    sym = status.symbol.split(":")[-1]
    market = {"india": "India", "us": "US"}.get(status.market or "", "")
    lines = [f"<b>{escape(sym)}</b> {market}".rstrip()]

    if status.error and status.close is None:
        lines.append(f"<i>{escape(status.error)}</i>")
        return "\n".join(lines)

    cur = _currency(status.market or "us")
    daily = (
        f"  ({status.daily_change_pct:+.2f}%)"
        if status.daily_change_pct is not None
        else ""
    )
    lines.append(f"<b>Price:</b> {cur}{_fmt_number(status.close)}{daily}")

    if status.rsi14 is not None:
        lines.append(
            f"<b>RSI 14:</b> {status.rsi14:.1f}  <i>{_rsi_zone(status.rsi14)}</i>"
        )

    close = status.close or 0.0
    lines.append("")
    lines.append("<b>Moving averages</b> <i>(price vs)</i>")
    lines.append(f"<pre>EMA20   {_vs(close, status.ema20)}")
    lines.append(f"EMA50   {_vs(close, status.ema50)}")
    lines.append(f"EMA200  {_vs(close, status.ema200)}")
    lines.append(f"SMA50   {_vs(close, status.sma50)}")
    lines.append(f"SMA200  {_vs(close, status.sma200)}</pre>")

    if status.sma50 is not None and status.sma200 is not None:
        if status.sma50 >= status.sma200:
            lines.append("<b>Trend:</b> golden cross - SMA50 ≥ SMA200")
        else:
            lines.append("<b>Trend:</b> death cross - SMA50 &lt; SMA200")

    if status.atr14 is not None and close:
        atr_pct = (status.atr14 / close) * 100
        lines.append(
            f"<b>ATR 14:</b> {cur}{status.atr14:.2f}  ({atr_pct:.2f}% of price)"
        )

    if status.high_52w is not None and status.low_52w is not None and close:
        from_high = ((close - status.high_52w) / status.high_52w) * 100
        from_low = ((close - status.low_52w) / status.low_52w) * 100
        lines.append(
            f"<b>52w range:</b> {cur}{status.low_52w:.2f} – {cur}{status.high_52w:.2f}"
        )
        lines.append(f"  {from_high:+.1f}% from high · {from_low:+.1f}% from low")

    if status.last_volume is not None and status.avg_volume_20:
        rel = status.last_volume / status.avg_volume_20
        lines.append(f"<b>Volume:</b> {status.last_volume:,.0f}  ({rel:.2f}× 20d avg)")

    return "\n".join(lines)


def split_messages(text: str, limit: int = SAFE_LIMIT) -> list[str]:
    # Telegram rejects messages above TELEGRAM_LIMIT (4096) chars. Clamp to
    # SAFE_LIMIT so HTML tags and escaped entities (&amp; etc.) added around
    # split points always leave headroom below the hard limit.
    limit = max(1, min(limit, SAFE_LIMIT))
    if len(text) <= limit:
        return [text]
    messages: list[str] = []
    current: list[str] = []
    current_len = 0

    def flush_current() -> None:
        nonlocal current, current_len
        if current:
            messages.append("\n".join(current))
            current = []
            current_len = 0

    in_pre = False
    pre_lines: list[str] = []
    for line in text.splitlines():
        if in_pre:
            pre_lines.append(line)
            if "</pre>" in line:
                flush_current()
                messages.extend(_split_pre_block("\n".join(pre_lines), limit))
                pre_lines = []
                in_pre = False
            continue
        if "<pre>" in line and "</pre>" not in line:
            flush_current()
            pre_lines = [line]
            in_pre = True
            continue

        needed = len(line) + 1
        if current and current_len + needed > limit:
            flush_current()
        if needed > limit:
            flush_current()
            messages.extend(_split_long_line(line, limit))
            continue
        current.append(line)
        current_len += needed
    if pre_lines:
        flush_current()
        messages.extend(_split_pre_block("\n".join(pre_lines), limit))
    flush_current()
    # Hard cap: no message may ever exceed the limit, whatever path built it.
    capped: list[str] = []
    for message in messages:
        if len(message) <= limit:
            capped.append(message)
        else:
            capped.extend(_split_long_line(message, limit))
    return capped


def _split_long_line(line: str, limit: int) -> list[str]:
    return [line[start : start + limit] for start in range(0, len(line), limit)]


def _split_pre_block(block: str, limit: int) -> list[str]:
    if len(block) <= limit:
        return [block]
    prefix = "<pre>"
    suffix = "</pre>"
    if not block.startswith(prefix) or not block.endswith(suffix):
        return _split_long_line(block, limit)

    body = block[len(prefix) : -len(suffix)]
    chunk_limit = limit - len(prefix) - len(suffix)
    if chunk_limit <= 0:
        return _split_long_line(block, limit)

    messages: list[str] = []
    current: list[str] = []
    current_len = 0
    for line in body.splitlines():
        needed = len(line) + 1
        if current and current_len + needed > chunk_limit:
            messages.append(prefix + "\n".join(current) + suffix)
            current = []
            current_len = 0
        if needed > chunk_limit:
            for part in _split_long_line(line, chunk_limit):
                messages.append(prefix + part + suffix)
            continue
        current.append(line)
        current_len += needed
    if current:
        messages.append(prefix + "\n".join(current) + suffix)
    return messages
