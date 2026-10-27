from __future__ import annotations

from screener_bot.formatting import (
    SAFE_LIMIT,
    TELEGRAM_LIMIT,
    _currency,
    _fmt_number,
    _rsi_zone,
    _split_long_line,
    _split_pre_block,
    _vs,
    format_detail_report,
    split_messages,
)
from screener_bot.technical import DetailStatus

# --- small formatting helpers ---------------------------------------------


def test_fmt_number_variants() -> None:
    assert _fmt_number(None) == "n/a"
    assert _fmt_number(True) == "yes"
    assert _fmt_number(False) == "no"
    assert _fmt_number(3.14159) == "3.14"
    assert _fmt_number(10, 0) == "10"
    assert _fmt_number("text") == "text"


def test_currency() -> None:
    assert _currency("india") == "₹"
    assert _currency("us") == "$"


def test_rsi_zone_all_bands() -> None:
    assert "overbought" in _rsi_zone(75)
    assert "bullish" in _rsi_zone(60)
    assert "oversold" in _rsi_zone(20)
    assert "bearish" in _rsi_zone(40)
    assert "neutral" in _rsi_zone(50)


def test_vs_variants() -> None:
    assert _vs(100.0, None) == "n/a"
    assert "▲" in _vs(110.0, 100.0)
    assert "▼" in _vs(90.0, 100.0)


# --- detail report ---------------------------------------------------------


def test_detail_report_error_without_close() -> None:
    report = format_detail_report(
        DetailStatus(symbol="AAPL", error="No price data available")
    )
    assert "No price data available" in report


def test_detail_report_full_with_golden_cross() -> None:
    status = DetailStatus(
        symbol="NSE:NMDC",
        market="india",
        close=100.0,
        daily_change_pct=2.0,
        rsi14=72.0,
        ema20=95.0,
        ema50=90.0,
        ema200=80.0,
        sma50=85.0,
        sma200=70.0,
        atr14=3.0,
        high_52w=120.0,
        low_52w=60.0,
        avg_volume_20=1000.0,
        last_volume=2000.0,
    )
    report = format_detail_report(status)
    assert "NMDC" in report
    assert "RSI 14" in report
    assert "overbought" in report
    assert "golden cross" in report
    assert "ATR 14" in report
    assert "52w range" in report
    assert "Volume" in report


def test_detail_report_death_cross_and_oversold() -> None:
    status = DetailStatus(
        symbol="AAPL", market="us", close=50.0, sma50=40.0, sma200=60.0, rsi14=25.0
    )
    report = format_detail_report(status)
    assert "death cross" in report
    assert "oversold" in report


def test_detail_report_unknown_market_minimal() -> None:
    report = format_detail_report(DetailStatus(symbol="X", close=10.0))
    assert report.startswith("<b>X</b>")


# --- message splitting -----------------------------------------------------


def test_split_messages_returns_single_when_short() -> None:
    assert split_messages("hello", limit=100) == ["hello"]


def test_split_messages_breaks_many_lines() -> None:
    messages = split_messages("x\n" * 5000, limit=100)
    assert len(messages) > 1
    assert all(len(message) <= 100 for message in messages)


def test_split_messages_splits_single_overlong_line() -> None:
    messages = split_messages("a" * 250, limit=100)
    assert all(len(message) <= 100 for message in messages)
    assert "".join(messages) == "a" * 250


def test_split_messages_keeps_pre_tags_balanced() -> None:
    text = "<b>R</b>\n<pre>" + "\n".join(f"S{i} 1 2" for i in range(50)) + "</pre>"
    messages = split_messages(text, limit=100)
    assert len(messages) > 1
    assert all(m.count("<pre>") == m.count("</pre>") for m in messages)


def test_split_messages_handles_unclosed_pre_at_end() -> None:
    text = "<pre>" + "\n".join("a" * 30 for _ in range(20))
    messages = split_messages(text, limit=80)
    assert len(messages) >= 1


def test_split_messages_default_limit_stays_below_telegram_cap() -> None:
    text = "\n".join("<b>row</b> " + "y" * 90 for _ in range(200))
    messages = split_messages(text)
    assert len(messages) > 1
    assert all(len(message) <= SAFE_LIMIT for message in messages)
    assert all(len(message) < TELEGRAM_LIMIT for message in messages)


def test_split_messages_clamps_oversized_limit() -> None:
    # A caller-supplied limit above the safe cap must not produce messages
    # that Telegram would reject once HTML overhead is counted.
    messages = split_messages("x" * 20000, limit=TELEGRAM_LIMIT * 2)
    assert all(len(message) <= SAFE_LIMIT for message in messages)
    assert "".join(messages) == "x" * 20000


def test_split_long_line() -> None:
    assert _split_long_line("abcdef", 2) == ["ab", "cd", "ef"]


def test_split_pre_block_small_returns_as_is() -> None:
    assert _split_pre_block("<pre>hi</pre>", 100) == ["<pre>hi</pre>"]


def test_split_pre_block_unwrapped_falls_back_to_line_split() -> None:
    block = "x" * 300
    assert _split_pre_block(block, 100) == _split_long_line(block, 100)


def test_split_pre_block_tiny_limit_falls_back() -> None:
    block = "<pre>aaa\nbbb</pre>"
    assert _split_pre_block(block, 5) == _split_long_line(block, 5)


def test_split_pre_block_wraps_long_inner_line() -> None:
    block = "<pre>" + "a" * 300 + "</pre>"
    out = _split_pre_block(block, 50)
    assert len(out) > 1
    assert all(m.startswith("<pre>") and m.endswith("</pre>") for m in out)
