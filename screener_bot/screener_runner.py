"""In-process adapters over the ``screener`` library.

These run the built-in screens directly against the installed ``screener``
package instead of shelling out to its CLI and scraping mixed stdout for CSV.
Each ``run_*`` helper returns structured rows (``list[dict[str, str]]``) whose
string values mirror what the CLI's ``--csv`` path would have emitted, so the
downstream delta-diff and formatting logic is unchanged.

All work here is blocking (network fetches, pandas) and must be called inside
``asyncio.to_thread``.
"""

from __future__ import annotations

from typing import Any

import pandas as pd

from .config import ScreenerCommandConfig


def run(command: ScreenerCommandConfig) -> list[dict[str, str]]:
    """Dispatch an in-process screen by ``command.kind`` and return its rows."""
    kind = command.kind
    if kind == "screen":
        return _run_screen(command)
    if kind == "garp":
        return _run_garp(command)
    if kind == "promoter_buys":
        return _run_promoter_buys(command)
    raise ValueError(f"unsupported in-process screener kind: {kind!r}")


def _run_screen(command: ScreenerCommandConfig) -> list[dict[str, str]]:
    from screener.screen_workflow import ScreenRequest, run_screen_workflow

    request = ScreenRequest(
        market=command.market,
        criteria_names=tuple(command.criteria) or ("ema",),
        limit=command.limit,
        order_by="setup_score",
        # CSV mode returns the shaped frame directly and skips history/reporting.
        output_csv=True,
        detail=False,
        refresh=False,
        cache_ttl=command.cache_ttl,
        report_path=None,
    )
    outcome = run_screen_workflow(request)
    return _df_to_rows(outcome.df)


def _run_garp(command: ScreenerCommandConfig) -> list[dict[str, str]]:
    from screener.cache import parse_ttl
    from screener.garp import run_garp_screen

    results = run_garp_screen(
        command.market,
        command.universe_size,
        limit=command.limit,
        workers=command.workers,
        cache_ttl=parse_ttl(command.cache_ttl, default=86400),
        refresh=False,
    )
    # ``run_garp_screen`` returns None when the base universe scan is empty.
    return _df_to_rows(results)


def _run_promoter_buys(command: ScreenerCommandConfig) -> list[dict[str, str]]:
    """Mirror ``screener.commands.insiders.run_promoter_buys`` returning rows.

    The library command prints its result instead of returning it, so we
    recompose the same pipeline from the stable public building blocks
    (universe scan + per-market enrichment + holding-increase filter) and
    return the enriched frame as rows. Kept in step with that pipeline.
    """
    from tradingview_screener import Query, col

    from screener.cache import parse_ttl
    from screener.insiders import (
        fetch_fmp_insiders,
        fetch_openscreener_promoters,
        fetch_yfinance_insiders,
        filter_promoter_increased,
    )
    from screener.scanner import (
        MARKETS,
        _dedupe_listings,
        get_scanner_data_cached,
    )

    market = command.market
    workers = command.workers
    columns = ["name", "description", "close", "change", "volume", "market_cap_basic"]
    exchanges = ("NSE", "BSE") if market == "india" else ("NASDAQ", "NYSE", "AMEX")
    min_close = 10.0 if market == "india" else 1.0
    base = [
        col("type") == "stock",
        col("close") >= min_close,
        col("volume") >= 1_000,
        col("exchange").isin(exchanges),
    ]
    if command.min_market_cap is not None:
        base.append(col("market_cap_basic") >= float(command.min_market_cap))

    query = (
        Query()
        .set_markets(MARKETS[market])
        .select(*columns)
        .where(*base)
        .order_by("volume", ascending=False)
        .limit(command.universe_size)
    )
    _total, universe = get_scanner_data_cached(
        query,
        key_parts=(
            "promoter_universe",
            market,
            [repr(f) for f in base],
            columns,
            command.universe_size,
        ),
        columns=columns,
        operation="promoter universe",
        cache_ttl=parse_ttl(command.cache_ttl, default=900),
        refresh=False,
    )
    if not universe.empty:
        universe = _dedupe_listings(universe)
    if universe.empty:
        return []

    yf_df = fetch_yfinance_insiders(
        universe, market, max_workers=workers, refresh=False
    )
    if market == "india":
        os_df = fetch_openscreener_promoters(
            universe, max_workers=workers, refresh=False
        )
        if os_df.empty:
            insiders = yf_df
        else:
            insiders = (
                os_df.merge(yf_df, on="name", how="left") if not yf_df.empty else os_df
            )
    else:
        fmp_df = fetch_fmp_insiders(
            universe, market, max_workers=workers, refresh=False
        )
        if fmp_df.empty:
            insiders = yf_df
        elif yf_df.empty:
            insiders = fmp_df
        else:
            insiders = fmp_df.merge(yf_df, on="name", how="outer")

    if insiders.empty:
        return []

    matches = filter_promoter_increased(
        insiders,
        market=market,
        min_promoter_change_pct=float(command.min_change_pct),
        min_yf_net_pct=command.min_yf_net_pct,
        require_both=bool(command.require_both),
    )
    if matches.empty:
        return []

    enriched = matches.merge(universe[columns], on="name", how="left")
    if market == "india":
        enriched = enriched.sort_values(
            ["promoter_change", "yf_net_pct_6m"], ascending=False, na_position="last"
        )
    else:
        sort_cols = [
            c
            for c in ("fmp_net_shares_6m", "yf_net_pct_6m", "yf_net_shares_6m")
            if c in enriched.columns
        ]
        enriched = enriched.sort_values(sort_cols, ascending=False, na_position="last")
    enriched = enriched.head(command.limit)
    return _df_to_rows(enriched)


def _df_to_rows(df: pd.DataFrame | None) -> list[dict[str, str]]:
    """Convert a screener result frame to CSV-like string rows.

    Missing/NaN cells become empty strings (matching ``DataFrame.to_csv``) so
    identity extraction and numeric formatting behave exactly as they did for
    the parsed-CSV subprocess path.
    """
    if df is None or df.empty:
        return []
    rows: list[dict[str, str]] = []
    for record in df.to_dict(orient="records"):
        rows.append({str(key): _stringify(value) for key, value in record.items()})
    return rows


def _stringify(value: Any) -> str:
    if value is None:
        return ""
    try:
        if pd.isna(value):
            return ""
    except (TypeError, ValueError):
        pass
    return str(value)
