from __future__ import annotations

import asyncio
import csv
import json
import logging
import os
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from html import escape
from io import StringIO
from pathlib import Path
from zoneinfo import ZoneInfo

from telegram.constants import ParseMode
from telegram.ext import ContextTypes

from . import screener_runner, state_store
from .config import BotConfig, ScreenerCommandConfig
from .formatting import split_messages

logger = logging.getLogger(__name__)

SNAPSHOT_KEY = "screener_snapshots"


@dataclass
class CommandResult:
    config: ScreenerCommandConfig
    returncode: int | None
    stdout: str
    stderr: str
    timed_out: bool = False
    # Structured rows from an in-process run; None means "parse stdout as CSV"
    # (the subprocess path). An in-process failure also leaves this None but is
    # distinguished by ``config.kind`` being set.
    rows: list[dict[str, str]] | None = None


class ScheduledScreenerService:
    def __init__(
        self,
        config: BotConfig,
        snapshot_path: Path | str | None = None,
    ) -> None:
        self.config = config
        self.snapshot_path = (
            Path(snapshot_path)
            if snapshot_path is not None
            else Path.home() / ".screener_bot" / "screener_snapshots.json"
        )
        # Guards against overlapping runs (scheduled job firing while a
        # previous scheduled or manual run is still going).
        self.run_lock = asyncio.Lock()
        # (symbol, market) pairs newly added on the most recent delta run, used
        # to build inline [Watch]/[Conviction] buttons on the report.
        self.last_added: list[tuple[str, str]] = []

    def chat_ids(self) -> list[int]:
        configured = self.config.scheduled_screener.chat_ids
        return configured or self.config.telegram.allowed_chat_ids

    async def run(
        self, query: str | None = None, full_list: bool = False, quiet: bool = False
    ) -> str | None:
        """Run the matching screens and return the report.

        The default report lists only new symbols. With ``quiet`` it returns
        None when no screen has a new symbol and no screen failed, so a
        scheduled run sends nothing.
        """
        self.last_added = []
        cfg = self.config.scheduled_screener
        commands = _matching_commands(cfg.commands, query)
        if not commands:
            if query:
                return (
                    f"<b>Screener</b>\n"
                    f"No screener command matched <code>{escape(query)}</code>."
                )
            return "<b>Screener</b>\nNo screener commands configured."

        results = []
        for command in commands:
            results.append(await self._run_command(command))
        if full_list:
            return self._format_report(results, show_all=True)
        # Snapshot I/O may hit Turso, so keep it off the event loop.
        snapshots = await asyncio.to_thread(self._load_snapshots)
        report, changed = self._format_delta_report(results, snapshots)
        if changed:
            await asyncio.to_thread(self._save_snapshots, snapshots)
        if report is None:
            if quiet:
                return None
            return f"{self._header()}\n\nNo new symbols since the last run."
        return report

    async def _run_command(self, command: ScreenerCommandConfig) -> CommandResult:
        if command.kind is not None:
            return await self._run_in_process(command)
        return await self._run_subprocess(command)

    async def _run_in_process(self, command: ScreenerCommandConfig) -> CommandResult:
        cfg = self.config.scheduled_screener
        try:
            rows = await asyncio.wait_for(
                asyncio.to_thread(screener_runner.run, command),
                timeout=cfg.timeout_seconds,
            )
        except asyncio.TimeoutError:
            # The worker thread has no cancellation hook, so it may keep running
            # in the background after we report the timeout — acceptable here.
            return CommandResult(
                command, None, "", "in-process screen timed out", timed_out=True
            )
        except Exception as exc:
            # Isolate one screen's failure so the rest of the run continues.
            return CommandResult(command, None, "", str(exc))
        return CommandResult(command, 0, "", "", rows=rows)

    async def _run_subprocess(self, command: ScreenerCommandConfig) -> CommandResult:
        cfg = self.config.scheduled_screener
        configured_cwd = Path(cfg.working_directory)
        cwd = configured_cwd if configured_cwd.exists() else None
        try:
            proc = await asyncio.create_subprocess_exec(
                *command.command,
                cwd=cwd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            try:
                stdout_raw, stderr_raw = await asyncio.wait_for(
                    proc.communicate(), timeout=cfg.timeout_seconds
                )
            except asyncio.TimeoutError:
                proc.kill()
                stdout_raw, stderr_raw = await proc.communicate()
                await proc.wait()  # ensure the killed process is reaped
                return CommandResult(
                    command,
                    proc.returncode,
                    stdout_raw.decode(errors="replace"),
                    stderr_raw.decode(errors="replace"),
                    timed_out=True,
                )
            return CommandResult(
                command,
                proc.returncode,
                stdout_raw.decode(errors="replace"),
                stderr_raw.decode(errors="replace"),
            )
        except Exception as exc:
            return CommandResult(command, None, "", str(exc))

    def _format_report(
        self, results: list[CommandResult], show_all: bool = False
    ) -> str:
        lines = [self._header()]
        for result in results:
            lines.append("")
            lines.append(
                f"<b>{escape(result.config.label)}</b> ({escape(_status(result))})"
            )
            rows = _result_rows(result)
            if _succeeded(result) and rows:
                lines.extend(_format_rows(result.config, rows, show_all=show_all))
            elif result.config.kind is not None:
                lines.extend(_in_process_note(result))
            else:
                lines.extend(_subprocess_body(result, show_all=show_all))
        return "\n".join(lines)

    def _format_delta_report(
        self, results: list[CommandResult], snapshots: dict[str, list[str]]
    ) -> tuple[str | None, bool]:
        """Return (report, snapshots changed); report is None if nothing to say."""
        sections: list[str] = []
        failures: list[str] = []
        changed = False

        for result in results:
            label = result.config.label
            rows = _result_rows(result)
            if _succeeded(result) and not rows:
                # Zero rows can be a quiet day or a failed upstream fetch, so
                # keep the baseline and say nothing.
                logger.info("screen %s returned no rows", label)
                continue
            if not _succeeded(result):
                # A failed run must not touch the snapshot baseline. The digest
                # names the failure on one line; the detail goes to the log.
                reason = _status(result)
                failures.append(f"{label} ({reason})")
                logger.warning(
                    "screen %s failed (%s): %s",
                    label,
                    reason,
                    _truncate(result.stderr.strip() or result.stdout.strip()),
                )
                continue

            current = sorted(
                {
                    identity
                    for row in rows
                    if (identity := _row_identity(row)) is not None
                }
            )
            previous = snapshots.get(label)
            added = (
                current if previous is None else sorted(set(current) - set(previous))
            )
            snapshots[label] = current
            changed = True
            if not added:
                continue
            sections.append(
                f"<b>{escape(label)} - {len(added)} new</b>\n{escape(', '.join(added))}"
            )
            # Record newly-added symbols (with the command's market, if
            # known) so the report can carry inline action buttons.
            market = result.config.market or ""
            self.last_added.extend((symbol, market) for symbol in added)

        if not sections and not failures:
            return None, changed
        lines = [self._header(), *(f"\n{section}" for section in sections)]
        if failures:
            lines.append("")
            lines.append(f"Failed: {escape(', '.join(failures))}")
        return "\n".join(lines), changed

    def _header(self) -> str:
        return f"<b>Screener - {escape(self._now().strftime('%d %b %H:%M'))}</b>"

    def _now(self) -> datetime:
        return datetime.now(ZoneInfo(self.config.timezone))

    def _load_snapshots(self) -> dict[str, list[str]]:
        # Prefer Turso; fall back to the local file when it is unconfigured,
        # empty, or unreadable (which also migrates existing local snapshots).
        raw = state_store.load(SNAPSHOT_KEY)
        if raw is not None:
            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                data = None
            if data is not None:
                return self._coerce_snapshots(data)
        return self._read_snapshots_file()

    def _read_snapshots_file(self) -> dict[str, list[str]]:
        try:
            with self.snapshot_path.open("r", encoding="utf-8") as fh:
                raw = json.load(fh)
        except (FileNotFoundError, json.JSONDecodeError, OSError):
            return {}
        return self._coerce_snapshots(raw)

    @staticmethod
    def _coerce_snapshots(raw: object) -> dict[str, list[str]]:
        if not isinstance(raw, dict):
            return {}
        snapshots: dict[str, list[str]] = {}
        for label, symbols in raw.items():
            if isinstance(label, str) and isinstance(symbols, list):
                snapshots[label] = [str(symbol) for symbol in symbols]
        return snapshots

    def _save_snapshots(self, snapshots: dict[str, list[str]]) -> None:
        self._write_snapshots_file(snapshots)
        # Best-effort mirror to Turso so redeploys keep the snapshot history.
        state_store.save(SNAPSHOT_KEY, json.dumps(snapshots, sort_keys=True))

    def _write_snapshots_file(self, snapshots: dict[str, list[str]]) -> None:
        # Write to a temp file and atomically replace so a crash mid-write can
        # never leave a truncated/corrupt snapshot file behind.
        tmp_path = self.snapshot_path.with_name(self.snapshot_path.name + ".tmp")
        try:
            self.snapshot_path.parent.mkdir(parents=True, exist_ok=True)
            with tmp_path.open("w", encoding="utf-8") as fh:
                json.dump(snapshots, fh, indent=2, sort_keys=True)
            os.replace(tmp_path, self.snapshot_path)
        except OSError as exc:
            logger.warning(
                "could not persist screener snapshots to %s: %s",
                self.snapshot_path,
                exc,
            )


def _truncate(value: str, limit: int = 650) -> str:
    if len(value) <= limit:
        return value
    return value[: limit - 32].rstrip() + "\n... output truncated ..."


def _matching_commands(
    commands: list[ScreenerCommandConfig], query: str | None
) -> list[ScreenerCommandConfig]:
    if not query or not query.strip():
        return commands
    terms = query.lower().split()
    return [
        command
        for command in commands
        if all(term in command.label.lower() for term in terms)
    ]


def _succeeded(result: CommandResult) -> bool:
    return result.returncode == 0 and not result.timed_out


def _status(result: CommandResult) -> str:
    if result.timed_out:
        return "timed out"
    if result.returncode == 0:
        return "ok"
    # In-process failures carry no exit code; surface a plain label instead.
    if result.config.kind is not None:
        return "error"
    return f"exit {result.returncode}"


def _result_rows(result: CommandResult) -> list[dict[str, str]]:
    if result.rows is not None:
        return result.rows
    output = result.stdout.strip()
    return _parse_csv_rows(output) if output else []


def _in_process_note(result: CommandResult) -> list[str]:
    if _succeeded(result):
        return ["<i>No rows returned (upstream data fetch may have failed).</i>"]
    note = result.stderr.strip() or ("timed out" if result.timed_out else "run failed")
    return [f"<i>{escape(_truncate(note))}</i>"]


def _subprocess_body(result: CommandResult, show_all: bool) -> list[str]:
    lines: list[str] = []
    output = result.stdout.strip()
    error = result.stderr.strip()
    if output:
        lines.extend(_format_output(result.config.label, output, show_all=show_all))
    if error:
        filtered_error = _filter_stderr(error, success=_succeeded(result))
        if filtered_error:
            lines.append(
                f"<i>stderr:</i>\n<pre>{escape(_truncate(filtered_error))}</pre>"
            )
    if not output and not error:
        lines.append("<i>No output.</i>")
    return lines


def _format_rows(
    config: ScreenerCommandConfig, rows: list[dict[str, str]], show_all: bool = False
) -> list[str]:
    """Format non-empty rows, selecting the table by ``kind`` then label."""
    limit = len(rows) if show_all else None
    kind = config.kind
    label = config.label.lower()
    if kind == "screen" or (kind is None and "ema" in label):
        return _format_ema_rows(rows, limit=limit or 12)
    if kind == "garp":
        return _format_garp_rows(rows, limit=limit or 10)
    if kind == "promoter_buys" or (
        kind is None
        and ("holding" in label or "insider" in label or "promoter" in label)
    ):
        return _format_holding_rows(rows, limit=limit or 10)
    return _format_generic_rows(rows, limit=limit or 10)


def _format_output(label: str, output: str, show_all: bool = False) -> list[str]:
    rows = _parse_csv_rows(output)
    if not rows:
        # A successful run that yields only a header (or a stray token like
        # "garp_score") means the universe came back empty — usually upstream
        # data was unreachable. Show that instead of a confusing raw dump.
        if len(output.splitlines()) <= 1 and len(output) <= 80:
            return ["<i>No rows returned (upstream data fetch may have failed).</i>"]
        return [f"<pre>{escape(_truncate(output))}</pre>"]
    limit = len(rows) if show_all else None
    if "ema" in label.lower():
        return _format_ema_rows(rows, limit=limit or 12)
    if (
        "holding" in label.lower()
        or "insider" in label.lower()
        or "promoter" in label.lower()
    ):
        return _format_holding_rows(rows, limit=limit or 10)
    return _format_generic_rows(rows, limit=limit or 10)


def _row_identity(row: dict[str, str]) -> str | None:
    for key in ("name", "ticker", "symbol"):
        value = (row.get(key) or "").strip()
        if value:
            return value
    return None


def _parse_csv_rows(output: str) -> list[dict[str, str]]:
    try:
        csv_text = _extract_csv_text(output)
        if not csv_text:
            return []
        reader = csv.DictReader(StringIO(csv_text))
        if not reader.fieldnames or len(reader.fieldnames) < 2:
            return []  # pragma: no cover - _extract_csv_text guarantees a comma
        return [{key: value for key, value in row.items()} for row in reader]
    except csv.Error:
        return []


def _extract_csv_text(output: str) -> str:
    lines = output.splitlines()
    for index, line in enumerate(lines):
        lowered = line.lower()
        if "," not in line:
            continue
        if (
            lowered.startswith("ticker,")
            or lowered.startswith("name,")
            or "promoter_change" in lowered
            or "yf_net_shares_6m" in lowered
        ):
            return "\n".join(lines[index:])
    return ""


def _format_ema_rows(rows: list[dict[str, str]], limit: int = 12) -> list[str]:
    lines = ["<pre>Symbol        Close    Chg%   Score"]
    for row in rows[:limit]:
        symbol = _clip(row.get("name") or row.get("ticker") or "-", 12)
        close = _fmt_float(row.get("close"), 2)
        change = _fmt_pct(row.get("change"))
        score = _fmt_float(row.get("setup_score"), 1)
        lines.append(f"{symbol:<12} {close:>8} {change:>7} {score:>7}")
    lines.append("</pre>")
    lines.extend(_extra_count(rows, limit))
    return lines


def _format_garp_rows(rows: list[dict[str, str]], limit: int = 10) -> list[str]:
    lines = ["<pre>Symbol         PEG   EPSg%   Score"]
    for row in rows[:limit]:
        symbol = _clip(row.get("name") or "-", 12)
        peg = _fmt_float(row.get("peg"), 2)
        eps_growth = _fmt_float(row.get("eps_growth_5y"), 1)
        score = _fmt_float(row.get("garp_score"), 1)
        lines.append(f"{symbol:<12} {peg:>5} {eps_growth:>7} {score:>7}")
    lines.append("</pre>")
    lines.extend(_extra_count(rows, limit))
    return lines


def _format_holding_rows(rows: list[dict[str, str]], limit: int = 10) -> list[str]:
    if rows and "promoter_change" in rows[0]:
        lines = ["<pre>Symbol        Prom%   ChgPP   FII%   DII%"]
        for row in rows[:limit]:
            symbol = _clip(row.get("name") or "-", 12)
            promoter = _fmt_float(row.get("promoter_pct_latest"), 2)
            change = _fmt_signed(row.get("promoter_change"), 2)
            fii = _fmt_float(row.get("fii_pct_latest"), 2)
            dii = _fmt_float(row.get("dii_pct_latest"), 2)
            lines.append(f"{symbol:<12} {promoter:>6} {change:>7} {fii:>6} {dii:>6}")
    else:
        lines = ["<pre>Symbol        Net Shrs  Net%  Buys Sells"]
        for row in rows[:limit]:
            symbol = _clip(row.get("name") or "-", 12)
            shares = _fmt_shares(row.get("yf_net_shares_6m"))
            pct = _fmt_fraction_pct(row.get("yf_net_pct_6m"))
            buys = _fmt_int(row.get("yf_buy_trans_6m"))
            sells = _fmt_int(row.get("yf_sell_trans_6m"))
            lines.append(f"{symbol:<12} {shares:>8} {pct:>6} {buys:>5} {sells:>5}")
    lines.append("</pre>")
    lines.extend(_extra_count(rows, limit))
    return lines


def _format_generic_rows(rows: list[dict[str, str]], limit: int = 10) -> list[str]:
    keys = list(rows[0].keys())[:4]
    lines = ["<pre>" + "  ".join(_clip(key, 12) for key in keys)]
    for row in rows[:limit]:
        lines.append("  ".join(_clip(row.get(key) or "-", 12) for key in keys))
    lines.append("</pre>")
    lines.extend(_extra_count(rows, limit))
    return lines


def _extra_count(rows: list[dict[str, str]], limit: int) -> list[str]:
    remaining = len(rows) - limit
    if remaining <= 0:
        return []
    return [f"<i>+{remaining} more rows</i>"]


def _clip(value: str, limit: int) -> str:
    value = str(value)
    if len(value) <= limit:
        return value
    return value[: limit - 1] + "…"


def _to_float(value: str | None) -> float | None:
    if value in {None, "", "nan", "NaN", "None"}:
        return None
    try:
        return float(value)
    except ValueError:
        return None


def _fmt_float(value: str | None, digits: int) -> str:
    number = _to_float(value)
    if number is None:
        return "-"
    return f"{number:.{digits}f}"


def _fmt_signed(value: str | None, digits: int) -> str:
    number = _to_float(value)
    if number is None:
        return "-"
    return f"{number:+.{digits}f}"


def _fmt_pct(value: str | None) -> str:
    number = _to_float(value)
    if number is None:
        return "-"
    return f"{number:+.2f}%"


def _fmt_fraction_pct(value: str | None) -> str:
    number = _to_float(value)
    if number is None:
        return "-"
    return f"{number * 100:+.2f}%"


def _fmt_int(value: str | None) -> str:
    number = _to_float(value)
    if number is None:
        return "-"
    return f"{int(number)}"


def _fmt_shares(value: str | None) -> str:
    number = _to_float(value)
    if number is None:
        return "-"
    sign = "+" if number >= 0 else "-"
    magnitude = abs(number)
    if magnitude >= 1_000_000:
        return f"{sign}{magnitude / 1_000_000:.1f}M"
    if magnitude >= 1_000:
        return f"{sign}{magnitude / 1_000:.1f}K"
    return f"{sign}{magnitude:.0f}"


_NOISE_MARKERS = (
    "Bytecode compiled",
    "Universe:",
    "Enriching",
)


def _filter_stderr(error: str, success: bool) -> str:
    lines = [line for line in error.splitlines() if line.strip()]
    # uv/runtime progress chatter is never useful in a Telegram report.
    lines = [line for line in lines if not any(m in line for m in _NOISE_MARKERS)]
    if success:
        lines = [
            line
            for line in lines
            if "HTTP Error 404" not in line and "Quote not found" not in line
        ]

    # Collapse repeated network-failure spam into a single counted line.
    network_failures = [
        line
        for line in lines
        if "Network is unreachable" in line or "failed for company page" in line
    ]
    if network_failures:
        kept = [line for line in lines if line not in network_failures]
        kept.append(
            f"{len(network_failures)} network failures (data source unreachable)"
        )
        lines = kept
    return "\n".join(lines)


async def send_screener_report(
    context: ContextTypes.DEFAULT_TYPE,
    service: ScheduledScreenerService,
    chat_ids: list[int] | None = None,
    query: str | None = None,
    full_list: bool = False,
    keyboard_factory: Callable[[ScheduledScreenerService], object] | None = None,
    quiet: bool = False,
) -> None:
    lock: asyncio.Lock | None = getattr(service, "run_lock", None)
    if lock is not None and lock.locked():
        logger.warning("screener run skipped: previous run still in progress")
        return
    if lock is None:  # stub services without a lock get a throwaway one
        lock = asyncio.Lock()
    async with lock:
        report = await service.run(query=query, full_list=full_list, quiet=quiet)
        if report is None:
            logger.info("screener run: nothing new, no report sent")
            return
        # Build any inline keyboard after the run so it reflects the delta.
        markup = keyboard_factory(service) if keyboard_factory is not None else None
        targets = chat_ids or service.chat_ids()
        for chat_id in targets:
            messages = split_messages(report)
            for index, message in enumerate(messages):
                try:
                    await context.bot.send_message(
                        chat_id=chat_id,
                        text=message,
                        parse_mode=ParseMode.HTML,
                        reply_markup=(markup if index == len(messages) - 1 else None),
                    )
                except Exception:
                    logger.exception(
                        "failed to send screener report message to chat %s", chat_id
                    )
