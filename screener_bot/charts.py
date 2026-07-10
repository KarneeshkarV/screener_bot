from __future__ import annotations

import threading
from io import BytesIO

import matplotlib

matplotlib.use("Agg")  # headless rendering for a server worker

import mplfinance as mpf  # noqa: E402  (must follow backend selection)
import pandas as pd  # noqa: E402
from matplotlib.backends.backend_agg import FigureCanvasAgg  # noqa: E402
from matplotlib.figure import Figure  # noqa: E402


# mplfinance drives pyplot's global state, which is not thread-safe; charts are
# rendered in a thread pool, so serialize the actual plotting.
_PLOT_LOCK = threading.Lock()


_RENAME = {
    "open": "Open",
    "high": "High",
    "low": "Low",
    "close": "Close",
    "volume": "Volume",
}

_EMA_SPANS = ((20, "#1f77b4"), (50, "#ff7f0e"), (200, "#9467bd"))


def render_price_chart(
    bars: pd.DataFrame, symbol: str, lookback: int = 180
) -> bytes | None:
    """Render a candlestick chart with EMA overlays and a volume panel.

    ``lookback`` is the number of trailing bars drawn. EMA overlays are
    computed over the full history first, so short windows still show
    properly warmed-up lines. Returns PNG bytes, or None if the bars lack
    the columns needed to draw.
    """
    df = bars.rename(columns=_RENAME)
    if not all(col in df.columns for col in ("Open", "High", "Low", "Close")):
        return None

    keep = [c for c in ("Open", "High", "Low", "Close", "Volume") if c in df.columns]
    df = df[keep].dropna(subset=["Open", "High", "Low", "Close"])
    if df.empty:
        return None

    df.index = pd.to_datetime(df.index)
    df = df.sort_index()

    full_close = df["Close"]
    emas = [
        (full_close.ewm(span=span, adjust=False).mean(), color)
        for span, color in _EMA_SPANS
        if len(full_close) >= span
    ]

    df = df.tail(lookback)
    has_volume = bool("Volume" in df.columns and df["Volume"].notna().any())
    addplots = [
        mpf.make_addplot(ema.loc[df.index], color=color, width=1.0)
        for ema, color in emas
    ]

    plot_kwargs: dict = dict(
        type="candle",
        style="yahoo",
        volume=has_volume,
        title=symbol.split(":")[-1],
        figsize=(9, 6),
        tight_layout=True,
    )
    if addplots:
        plot_kwargs["addplot"] = addplots

    buf = BytesIO()
    with _PLOT_LOCK:
        mpf.plot(
            df, savefig=dict(fname=buf, dpi=120, bbox_inches="tight"), **plot_kwargs
        )
    buf.seek(0)
    return buf.getvalue()


def render_equity_curve(
    curves: dict[str, list[tuple[str, float]]],
) -> bytes | None:
    """Render one or more realized-equity series as a PNG."""
    usable = {name: points for name, points in curves.items() if len(points) >= 2}
    if not usable:
        return None

    buf = BytesIO()
    with _PLOT_LOCK:
        fig = Figure(figsize=(9, 5))
        FigureCanvasAgg(fig)
        ax = fig.subplots()
        for name, points in usable.items():
            dates = pd.to_datetime([point[0] for point in points])
            equity = [point[1] for point in points]
            ax.plot(dates, equity, marker="o", linewidth=1.8, label=name)
        ax.set_title("Paper Trading Equity Curve")
        ax.set_xlabel("Date")
        ax.set_ylabel("Equity")
        ax.grid(alpha=0.25)
        ax.legend()
        fig.autofmt_xdate()
        fig.tight_layout()
        fig.savefig(buf, format="png", dpi=120, bbox_inches="tight")
    buf.seek(0)
    return buf.getvalue()
