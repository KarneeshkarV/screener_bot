"""One-way copy from the legacy bot paper tables into execution-trade.

The source tables are never mutated. Rolling back is therefore just changing
``paper.engine`` to ``legacy``; the old engine resumes from the exact rows it
had before the copy.
"""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime

from execution_trade.broker.paper import PaperBroker
from execution_trade.config import Config, PaperConfig
from execution_trade.journal import Journal
from execution_trade.models import Position, Product, Side
from execution_trade.paper.book import PaperBook
from execution_trade.paper.cycle import book_specs
from execution_trade.storage import Store
from execution_trade.storage.paper_state import state_store_for

MIGRATION_KEY = "legacy-paper-v1"


@dataclass
class MigrationReport:
    portfolios: int = 0
    positions: int = 0
    pending_orders: int = 0
    trades: int = 0
    fractional_shares_refunded: float = 0.0
    already_completed: bool = False


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def _source_available(store: Store) -> bool:
    return bool(store.table_columns("paper_portfolio"))


def _target_has_state(store: Store, accounts: list[str]) -> bool:
    for account in accounts:
        checks = (
            ("paper_state", "account"),
            ("paper_pending_orders", "account"),
            ("paper_position_meta", "account"),
            ("paper_trades", "account"),
            ("positions_snapshots", "account"),
        )
        for table, column in checks:
            if (
                store.table_columns(table)
                and store.execute(
                    f"SELECT 1 FROM {table} WHERE {column} = ? LIMIT 1", (account,)
                ).rows
            ):
                return True
    return False


def _clear_incomplete_target(store: Store, accounts: list[str]) -> None:
    for account in accounts:
        for table in (
            "paper_state",
            "paper_pending_orders",
            "paper_position_meta",
            "paper_trades",
            "paper_portfolio_control",
            "decisions",
            "orders",
            "positions_snapshots",
        ):
            if store.table_columns(table):
                store.execute(f"DELETE FROM {table} WHERE account = ?", (account,))


def _legacy_portfolio(store: Store, name: str) -> tuple[object, ...] | None:
    rows = store.execute(
        "SELECT id, enabled, current_cash, slippage_bps FROM paper_portfolio "
        "WHERE name = ?",
        (name,),
    ).rows
    return rows[0] if rows else None


def _legacy_positions(store: Store, portfolio_id: int) -> list[tuple[object, ...]]:
    return store.execute(
        "SELECT ticker, entry_date, entry_price, shares, peak_price, stop_price "
        "FROM paper_position WHERE portfolio_id = ? ORDER BY id",
        (portfolio_id,),
    ).rows


def _legacy_pending(store: Store, portfolio_id: int) -> list[tuple[object, ...]]:
    return store.execute(
        "SELECT id, ticker, side, reason, signal_price, signal_date "
        "FROM paper_pending_order WHERE portfolio_id = ? ORDER BY id",
        (portfolio_id,),
    ).rows


def _legacy_trades(store: Store, portfolio_id: int) -> list[tuple[object, ...]]:
    return store.execute(
        "SELECT id, ticker, entry_date, entry_price, exit_date, exit_price, "
        "shares, exit_reason FROM paper_trade WHERE portfolio_id = ? ORDER BY id",
        (portfolio_id,),
    ).rows


def _pending_key(account: str, source_id: int) -> str:
    return hashlib.sha1(f"legacy:{account}:{source_id}".encode()).hexdigest()[:8]


def migrate_legacy_paper_state(config: Config, store: Store) -> MigrationReport:
    """Copy the four legacy paper tables into execution-trade exactly once.

    Legacy open positions are fractional. The new engine places only whole-share
    orders, so migration floors each open quantity and refunds the removed
    fraction at its slipped entry cost. Closed trade history remains fractional.
    """
    if not config.paper_policy.portfolios:
        return MigrationReport()

    specs = book_specs(config)
    accounts = [spec.account for spec in specs]

    # Initialise every target schema before checking it.
    for spec in specs:
        PaperBook(store, spec.account)
        Journal(store, account=spec.account)
        state_store_for(store, spec.account, spec.state_file)
    store.execute(
        "CREATE TABLE IF NOT EXISTS bot_paper_migration ("
        "migration_key TEXT PRIMARY KEY, status TEXT NOT NULL, report TEXT, updated_at TEXT NOT NULL)"
    )
    marker = store.execute(
        "SELECT status, report FROM bot_paper_migration WHERE migration_key = ?",
        (MIGRATION_KEY,),
    ).rows
    if marker and str(marker[0][0]) == "completed":
        report = MigrationReport(**json.loads(str(marker[0][1])))
        report.already_completed = True
        return report

    if marker:
        _clear_incomplete_target(store, accounts)
    else:
        if _target_has_state(store, accounts):
            raise RuntimeError(
                "execution-trade paper state already exists without a migration marker; "
                "refusing to overwrite it"
            )
        store.execute(
            "INSERT INTO bot_paper_migration (migration_key, status, report, updated_at) "
            "VALUES (?, 'in_progress', NULL, ?)",
            (MIGRATION_KEY, _now()),
        )

    report = MigrationReport()
    if not _source_available(store):
        store.execute(
            "UPDATE bot_paper_migration SET status = 'completed', report = ?, updated_at = ? "
            "WHERE migration_key = ?",
            (json.dumps(asdict(report)), _now(), MIGRATION_KEY),
        )
        return report

    for spec in specs:
        configured = spec.portfolio
        source = _legacy_portfolio(store, configured.name)
        source_id = int(source[0]) if source is not None else None
        enabled = bool(source[1]) if source is not None else configured.enabled
        cash = float(source[2]) if source is not None else configured.capital
        slippage_bps = (
            float(source[3])
            if source is not None
            else float(configured.slippage_bps or 0.0)
        )
        book = PaperBook(store, spec.account)
        book.set_enabled(enabled)
        positions: dict[str, Position] = {}
        last_prices: dict[str, float] = {}

        if source_id is not None:
            for row in _legacy_positions(store, source_id):
                symbol = str(row[0])
                entry_date = date.fromisoformat(str(row[1]))
                raw_entry = float(row[2])
                legacy_qty = float(row[3])
                qty = math.floor(legacy_qty + 1e-9)
                entry_fill = raw_entry * (1 + slippage_bps / 10_000.0)
                removed = max(legacy_qty - qty, 0.0)
                cash += removed * entry_fill
                report.fractional_shares_refunded += removed
                if qty <= 0:
                    continue
                peak = float(row[4])
                stop = float(row[5]) if row[5] is not None else None
                position = Position(
                    symbol=symbol,
                    exchange=(
                        configured.exchange
                        or ("NSE" if configured.market == "india" else "NASDAQ")
                    ),
                    qty=qty,
                    avg_price=entry_fill,
                    last_price=peak,
                    product=Product.CNC,
                )
                positions[symbol] = position
                last_prices[symbol] = peak
                book.upsert_meta(
                    symbol,
                    entry_date,
                    raw_entry,
                    peak,
                    entry_fill_price=entry_fill,
                )
                if stop is not None:
                    book.raise_stop(symbol, stop)
                report.positions += 1

            for row in _legacy_pending(store, source_id):
                source_order_id = int(row[0])
                book.insert_pending(
                    symbol=str(row[1]),
                    side=Side(str(row[2]).upper()),
                    reason=str(row[3]),
                    signal_price=float(row[4]),
                    signal_date=date.fromisoformat(str(row[5])),
                    client_key=_pending_key(spec.account, source_order_id),
                    criteria=(str(row[3]) if str(row[2]).lower() == "buy" else None),
                )
                report.pending_orders += 1

            for row in _legacy_trades(store, source_id):
                raw_entry = float(row[3])
                raw_exit = float(row[5])
                book.record_trade(
                    broker_order_id=f"legacy:{source_id}:{int(row[0])}",
                    symbol=str(row[1]),
                    entry_date=date.fromisoformat(str(row[2])),
                    entry_price=raw_entry * (1 + slippage_bps / 10_000.0),
                    exit_date=date.fromisoformat(str(row[4])),
                    exit_price=raw_exit * (1 - slippage_bps / 10_000.0),
                    qty=float(row[6]),
                    exit_reason=str(row[7]),
                )
                report.trades += 1

        state = {
            "cash": cash,
            "positions": {
                symbol: position.model_dump(mode="json")
                for symbol, position in positions.items()
            },
            "orders": {},
            "fills": [],
            "last_prices": last_prices,
        }
        state_store_for(store, spec.account, spec.state_file).save(json.dumps(state))
        journal = Journal(store, account=spec.account)
        journal.snapshot_positions(list(positions.values()))
        journal.note(f"migrated legacy paper portfolio {configured.name}")
        report.portfolios += 1

        # Validate the payload through the actual broker before marking the
        # migration complete. A malformed book must fail while legacy is intact.
        PaperBroker(
            PaperConfig(
                starting_cash=configured.capital,
                slippage_bps=slippage_bps,
                state_file=spec.state_file,
            ),
            state_store=state_store_for(store, spec.account, spec.state_file),
        )

    store.execute(
        "UPDATE bot_paper_migration SET status = 'completed', report = ?, updated_at = ? "
        "WHERE migration_key = ?",
        (json.dumps(asdict(report)), _now(), MIGRATION_KEY),
    )
    return report
