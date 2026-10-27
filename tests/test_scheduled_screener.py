from __future__ import annotations

import asyncio
import json
import logging
import sys
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

from screener_bot import scheduled_screener as scheduled_module
from screener_bot.config import BotConfig, ScreenerCommandConfig
from screener_bot.scheduled_screener import (
    ScheduledScreenerService,
    _clip,
    _extra_count,
    _extract_csv_text,
    _filter_stderr,
    _fmt_float,
    _fmt_fraction_pct,
    _fmt_int,
    _fmt_pct,
    _fmt_shares,
    _fmt_signed,
    _format_output,
    _format_rows,
    _matching_commands,
    _parse_csv_rows,
    _row_identity,
    _to_float,
    _truncate,
    send_screener_report,
)


def _cfg(
    *,
    commands: list[dict],
    chat_ids: list[int] | None = None,
    timeout_seconds: int = 300,
    working_directory: str = ".",
) -> BotConfig:
    scheduled: dict = {
        "commands": commands,
        "timeout_seconds": timeout_seconds,
        "working_directory": working_directory,
    }
    if chat_ids is not None:
        scheduled["chat_ids"] = chat_ids
    return BotConfig.model_validate(
        {
            "telegram": {"allowed_chat_ids": [1]},
            "portfolio": [{"symbol": "AAPL", "market": "us", "ruleset": "x"}],
            "rulesets": {"x": {}},
            "scheduled_screener": scheduled,
        }
    )


def _py(code: str) -> list[str]:
    return [sys.executable, "-c", code]


def run(coro):
    return asyncio.run(coro)


# --- pure helpers ----------------------------------------------------------


def test_truncate() -> None:
    assert _truncate("abc", 10) == "abc"
    out = _truncate("x" * 700, 650)
    assert "output truncated" in out
    assert len(out) <= 650


def test_matching_commands() -> None:
    commands = [
        ScreenerCommandConfig(label="India EMA", command=["a"]),
        ScreenerCommandConfig(label="US Holding", command=["b"]),
    ]
    assert _matching_commands(commands, None) == commands
    assert _matching_commands(commands, "   ") == commands
    assert [c.label for c in _matching_commands(commands, "india")] == ["India EMA"]
    assert [c.label for c in _matching_commands(commands, "india ema")] == ["India EMA"]
    assert _matching_commands(commands, "zzz") == []


def test_to_float_and_number_formatters() -> None:
    assert _to_float(None) is None
    assert _to_float("") is None
    assert _to_float("nan") is None
    assert _to_float("abc") is None
    assert _to_float("3.5") == 3.5

    assert _fmt_float(None, 2) == "-"
    assert _fmt_float("3.14159", 2) == "3.14"
    assert _fmt_signed(None, 2) == "-"
    assert _fmt_signed("1.5", 2) == "+1.50"
    assert _fmt_signed("-1.5", 2) == "-1.50"
    assert _fmt_pct(None) == "-"
    assert _fmt_pct("2.5") == "+2.50%"
    assert _fmt_fraction_pct(None) == "-"
    assert _fmt_fraction_pct("0.5") == "+50.00%"
    assert _fmt_int(None) == "-"
    assert _fmt_int("3.9") == "3"
    assert _fmt_shares(None) == "-"
    assert _fmt_shares("1500000") == "+1.5M"
    assert _fmt_shares("1500") == "+1.5K"
    assert _fmt_shares("-500") == "-500"


def test_clip() -> None:
    assert _clip("short", 10) == "short"
    assert _clip("abcdefghijk", 5) == "abcd…"


def test_row_identity() -> None:
    assert _row_identity({"name": "AAA"}) == "AAA"
    assert _row_identity({"ticker": "BBB"}) == "BBB"
    assert _row_identity({"symbol": "CCC"}) == "CCC"
    assert _row_identity({"other": "x"}) is None
    assert _row_identity({"name": "  "}) is None


def test_extra_count() -> None:
    rows = [{"a": "1"} for _ in range(15)]
    assert _extra_count(rows, 10) == ["<i>+5 more rows</i>"]
    assert _extra_count(rows, 20) == []


def test_extract_csv_text_and_parse() -> None:
    text = "junk line\nname,close,change\nAAA,1,2"
    assert "name,close" in _extract_csv_text(text)
    assert _parse_csv_rows(text) == [{"name": "AAA", "close": "1", "change": "2"}]
    assert _parse_csv_rows("no csv here") == []
    assert _parse_csv_rows("ticker,close\nX,5")[0]["ticker"] == "X"


def test_parse_csv_rows_handles_csv_error() -> None:
    import csv

    previous = csv.field_size_limit()
    csv.field_size_limit(1000)
    try:
        # A field larger than the limit makes csv raise mid-iteration.
        assert _parse_csv_rows("name,close\n" + "x" * 5000 + ",1") == []
    finally:
        csv.field_size_limit(previous)


def test_filter_stderr_removes_noise() -> None:
    out = _filter_stderr(
        "Universe: 100 tickers\nBytecode compiled\nReal error here", success=False
    )
    assert "Universe" not in out
    assert "Bytecode" not in out
    assert "Real error here" in out


def test_filter_stderr_success_drops_quote_errors() -> None:
    out = _filter_stderr("HTTP Error 404\nQuote not found\nkeep this", success=True)
    assert "404" not in out
    assert "Quote not found" not in out
    assert "keep this" in out


def test_filter_stderr_collapses_network_failures() -> None:
    err = "\n".join(
        ["Network is unreachable"] * 3 + ["failed for company page X", "ok line"]
    )
    out = _filter_stderr(err, success=False)
    assert "network failures" in out
    assert "ok line" in out
    assert "Network is unreachable" not in out


# --- _format_output dispatch ----------------------------------------------


def test_format_output_empty_universe() -> None:
    out = _format_output("India EMA", "garp_score")
    assert "No rows returned" in out[0]


def test_format_output_raw_dump_for_non_csv() -> None:
    out = _format_output("Misc", "line one\nline two\nline three\n" + "x" * 100)
    assert out[0].startswith("<pre>")


def test_format_output_ema_table() -> None:
    out = _format_output(
        "India EMA", "name,close,change,setup_score\nAAA,915.05,0.87,80.39"
    )
    assert out[0].startswith("<pre>Symbol")
    assert any("AAA" in line for line in out)
    assert any("+0.87%" in line for line in out)


def test_format_output_promoter_holding_table() -> None:
    csv = (
        "name,promoter_pct_latest,promoter_change,fii_pct_latest,dii_pct_latest\n"
        "IDEA,25.64,0.07,6.19,5.56"
    )
    out = _format_output("India Promoter Holding", csv)
    assert "Prom%" in out[0]
    assert any("IDEA" in line for line in out)


def test_format_output_insider_holding_table() -> None:
    csv = (
        "name,yf_net_shares_6m,yf_net_pct_6m,yf_buy_trans_6m,yf_sell_trans_6m\n"
        "AAPL,1500000,0.05,3,1"
    )
    out = _format_output("US Insider", csv)
    assert "Net Shrs" in out[0]
    assert any("AAPL" in line for line in out)


def test_format_output_generic_table() -> None:
    out = _format_output("Random Screen", "alpha,beta,gamma,delta,epsilon\n1,2,3,4,5")
    assert out[0].startswith("<pre>")
    assert any("1" in line for line in out)


# --- service: run() paths --------------------------------------------------


def test_chat_ids_prefers_configured_then_falls_back() -> None:
    assert ScheduledScreenerService(_cfg(commands=[], chat_ids=[7])).chat_ids() == [7]
    assert ScheduledScreenerService(_cfg(commands=[])).chat_ids() == [1]


def test_run_no_commands_configured() -> None:
    report = run(ScheduledScreenerService(_cfg(commands=[])).run())
    assert "No screener commands configured" in report


def test_run_no_command_matched_query() -> None:
    config = _cfg(commands=[{"label": "India EMA", "command": ["true"]}])
    report = run(ScheduledScreenerService(config).run("zzz"))
    assert "No screener command matched" in report


def test_run_command_timeout() -> None:
    config = _cfg(
        timeout_seconds=1,
        commands=[{"label": "Slow", "command": _py("import time; time.sleep(5)")}],
    )
    report = run(ScheduledScreenerService(config).run(full_list=True))
    assert "timed out" in report


def test_run_command_subprocess_error() -> None:
    config = _cfg(
        commands=[{"label": "Bad", "command": ["definitely_not_a_real_binary_xyz"]}]
    )
    report = run(ScheduledScreenerService(config).run(full_list=True))
    assert "<b>Bad</b>" in report


def test_run_command_no_output() -> None:
    config = _cfg(commands=[{"label": "Quiet", "command": _py("pass")}])
    report = run(ScheduledScreenerService(config).run(full_list=True))
    assert "No output." in report


def test_run_command_missing_working_directory(tmp_path) -> None:
    config = _cfg(
        commands=[{"label": "X", "command": _py("print('name,close\\nAAA,1')")}],
        working_directory=str(tmp_path / "does-not-exist"),
    )
    report = run(ScheduledScreenerService(config).run(full_list=True))
    assert "<b>X</b>" in report


# --- service: delta report paths -------------------------------------------


def test_delta_report_non_csv_falls_back_to_output(tmp_path) -> None:
    config = _cfg(
        commands=[
            {
                "label": "Weird",
                "command": _py("print('hello world one\\nsecond line here')"),
            }
        ]
    )
    report = run(ScheduledScreenerService(config, tmp_path / "s.json").run())
    assert "No new symbols since the last run." in report
    full = run(
        ScheduledScreenerService(config, tmp_path / "s.json").run(full_list=True)
    )
    assert "hello world one" in full


def test_delta_report_error_branch(tmp_path, caplog) -> None:
    config = _cfg(
        commands=[
            {
                "label": "Err",
                "command": _py(
                    "import sys; sys.stderr.write('boom error'); sys.exit(2)"
                ),
            }
        ]
    )
    with caplog.at_level(logging.WARNING, logger=scheduled_module.__name__):
        report = run(ScheduledScreenerService(config, tmp_path / "s.json").run())
    assert "Failed: Err (exit 2)" in report
    # The digest stays one line; the stderr detail goes to the log.
    assert "boom error" not in report
    assert "boom error" in caplog.text


def test_delta_report_no_output_branch(tmp_path) -> None:
    config = _cfg(
        commands=[{"label": "Empty", "command": _py("import sys; sys.exit(3)")}]
    )
    report = run(ScheduledScreenerService(config, tmp_path / "s.json").run())
    assert "Failed: Empty (exit 3)" in report


def test_load_snapshots_ignores_non_dict(tmp_path) -> None:
    path = tmp_path / "s.json"
    path.write_text("[1, 2, 3]")
    config = _cfg(
        commands=[
            {
                "label": "India EMA",
                "command": _py(
                    "print('name,close,change,setup_score');print('AAA,1,1,1')"
                ),
            }
        ]
    )
    report = run(ScheduledScreenerService(config, path).run())
    assert "<b>India EMA - 1 new</b>\nAAA" in report


def test_save_snapshots_oserror_is_swallowed(tmp_path) -> None:
    blocker = tmp_path / "blocker"
    blocker.write_text("not a directory")
    path = blocker / "s.json"  # parent is a file
    config = _cfg(
        commands=[
            {
                "label": "India EMA",
                "command": _py(
                    "print('name,close,change,setup_score');print('AAA,1,1,1')"
                ),
            }
        ]
    )
    report = run(ScheduledScreenerService(config, path).run())
    assert "1 new" in report  # produced despite snapshot persistence failing


def test_save_snapshots_atomic_survives_replace_failure(
    tmp_path, monkeypatch, caplog
) -> None:
    path = tmp_path / "s.json"
    path.write_text('{"India EMA": ["AAA"]}')
    service = ScheduledScreenerService(_cfg(commands=[]), path)

    def boom(src, dst):
        raise OSError("disk full")

    monkeypatch.setattr(scheduled_module.os, "replace", boom)
    with caplog.at_level(logging.WARNING):
        service._save_snapshots({"India EMA": ["BBB"]})  # must not raise

    # The previous snapshot file is untouched (no truncated/corrupt overwrite).
    assert json.loads(path.read_text()) == {"India EMA": ["AAA"]}
    warning = next(
        record
        for record in caplog.records
        if "could not persist screener snapshots" in record.getMessage()
    )
    assert str(path) in warning.getMessage()
    assert "disk full" in warning.getMessage()


# --- send_screener_report --------------------------------------------------


def test_send_screener_report_uses_service_chat_ids(tmp_path) -> None:
    config = _cfg(
        commands=[
            {
                "label": "India EMA",
                "command": _py(
                    "print('name,close,change,setup_score');print('AAA,1,1,1')"
                ),
            }
        ],
        chat_ids=[5, 6],
    )
    service = ScheduledScreenerService(config, tmp_path / "s.json")
    ctx = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))
    run(send_screener_report(ctx, service))
    chats = {call.kwargs["chat_id"] for call in ctx.bot.send_message.await_args_list}
    assert chats == {5, 6}


def test_send_screener_report_explicit_chat_ids(tmp_path) -> None:
    config = _cfg(commands=[{"label": "X", "command": _py("pass")}])
    service = ScheduledScreenerService(config, tmp_path / "s.json")
    ctx = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))
    run(send_screener_report(ctx, service, chat_ids=[42]))
    assert ctx.bot.send_message.await_args_list[0].kwargs["chat_id"] == 42


def test_send_screener_report_skips_when_run_in_progress(tmp_path, caplog) -> None:
    config = _cfg(commands=[{"label": "X", "command": _py("print('hi')")}])
    service = ScheduledScreenerService(config, tmp_path / "s.json")
    ctx = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))

    async def scenario() -> None:
        async with service.run_lock:  # a previous run is still holding the lock
            await send_screener_report(ctx, service)

    with caplog.at_level(logging.WARNING):
        run(scenario())

    ctx.bot.send_message.assert_not_awaited()
    assert any(
        "previous run still in progress" in record.getMessage()
        for record in caplog.records
    )


def test_send_screener_report_logs_send_failures(tmp_path, caplog) -> None:
    config = _cfg(commands=[{"label": "X", "command": _py("pass")}], chat_ids=[5, 6])
    service = ScheduledScreenerService(config, tmp_path / "s.json")
    send = AsyncMock(side_effect=[RuntimeError("telegram down"), None])
    ctx = SimpleNamespace(bot=SimpleNamespace(send_message=send))
    with caplog.at_level(logging.ERROR):
        run(send_screener_report(ctx, service))  # first send fails, second goes out
    assert send.await_count == 2
    assert any(
        "failed to send screener report message" in record.getMessage()
        for record in caplog.records
    )


# --- service: Turso-backed snapshots ----------------------------------------


_EMA_CSV_CMD = {
    "label": "India EMA",
    "command": _py("print('name,close,change,setup_score');print('BBB,1,1,1')"),
}


def test_delta_report_prefers_turso_snapshots(tmp_path, monkeypatch) -> None:
    # Local file has no history for the label; Turso does — so BBB is diffed
    # against the Turso snapshot instead of being reported as a first run.
    path = tmp_path / "s.json"
    path.write_text("{}")
    monkeypatch.setattr(
        scheduled_module.state_store,
        "load",
        lambda key: json.dumps({"India EMA": ["AAA"]}),
    )
    saved: dict[str, str] = {}
    monkeypatch.setattr(
        scheduled_module.state_store,
        "save",
        lambda key, value: saved.__setitem__(key, value),
    )

    config = _cfg(commands=[_EMA_CSV_CMD])
    report = run(ScheduledScreenerService(config, path).run())

    assert "<b>India EMA - 1 new</b>\nBBB" in report
    assert "AAA" not in report  # removals are not reported
    assert scheduled_module.SNAPSHOT_KEY in saved
    assert json.loads(saved[scheduled_module.SNAPSHOT_KEY]) == {"India EMA": ["BBB"]}
    # The local file mirror is refreshed too.
    assert json.loads(path.read_text()) == {"India EMA": ["BBB"]}


def test_delta_report_falls_back_to_file_when_turso_empty(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setattr(scheduled_module.state_store, "load", lambda key: None)
    monkeypatch.setattr(scheduled_module.state_store, "save", lambda key, value: None)
    path = tmp_path / "s.json"
    path.write_text(json.dumps({"India EMA": ["AAA", "BBB"]}))

    config = _cfg(commands=[_EMA_CSV_CMD])
    report = run(ScheduledScreenerService(config, path).run())

    # BBB was already present in the file snapshot, so nothing is new.
    assert "No new symbols since the last run." in report
    assert "BBB" not in report


def test_delta_report_falls_back_when_turso_blob_is_invalid_json(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setattr(scheduled_module.state_store, "load", lambda key: "not json{")
    monkeypatch.setattr(scheduled_module.state_store, "save", lambda key, value: None)
    path = tmp_path / "s.json"
    path.write_text(json.dumps({"India EMA": ["BBB"]}))

    config = _cfg(commands=[_EMA_CSV_CMD])
    report = run(ScheduledScreenerService(config, path).run())

    assert "No new symbols since the last run." in report


def test_turso_client_errors_never_crash_a_screener_run(tmp_path, monkeypatch) -> None:
    class _Broken:
        def execute(self, stmt, args=None):
            raise RuntimeError("turso down")

        def close(self) -> None:
            pass

    monkeypatch.setattr(scheduled_module.state_store, "connect", lambda: _Broken())
    path = tmp_path / "s.json"
    path.write_text(json.dumps({"India EMA": ["AAA"]}))

    config = _cfg(commands=[_EMA_CSV_CMD])
    report = run(ScheduledScreenerService(config, path).run())

    assert "<b>India EMA - 1 new</b>\nBBB" in report
    # State still persisted locally despite Turso being down.
    assert json.loads(path.read_text()) == {"India EMA": ["BBB"]}


# --- in-process (library) screens ------------------------------------------


def _screen_cmd(label: str = "India EMA", market: str = "india") -> dict:
    return {"label": label, "kind": "screen", "market": market, "criteria": ["ema"]}


def _isolate_local_only(monkeypatch) -> None:
    # Keep snapshot I/O entirely on the local file (no Turso) for these tests.
    monkeypatch.setattr(scheduled_module.state_store, "load", lambda key: None)
    monkeypatch.setattr(scheduled_module.state_store, "save", lambda key, value: None)


def test_format_rows_selects_by_kind() -> None:
    garp_cfg = ScreenerCommandConfig(label="India GARP", kind="garp", market="india")
    rows = [{"name": "AAA", "peg": "1.2", "eps_growth_5y": "18", "garp_score": "77"}]
    out = _format_rows(garp_cfg, rows)
    assert out[0].startswith("<pre>Symbol")
    assert "PEG" in out[0]
    assert any("AAA" in line for line in out)


def test_in_process_success_delta(tmp_path, monkeypatch) -> None:
    _isolate_local_only(monkeypatch)

    def fake_run(command):
        assert command.kind == "screen"
        return [
            {"name": "AAA", "close": "10", "change": "1.2", "setup_score": "80"},
            {"name": "BBB", "close": "20", "change": "0.5", "setup_score": "70"},
        ]

    monkeypatch.setattr(scheduled_module.screener_runner, "run", fake_run)
    config = _cfg(commands=[_screen_cmd()])
    service = ScheduledScreenerService(config, tmp_path / "s.json")
    report = run(service.run())

    assert "<b>India EMA - 2 new</b>\nAAA, BBB" in report
    # First in-process run seeds the snapshot baseline.
    assert json.loads((tmp_path / "s.json").read_text()) == {
        "India EMA": ["AAA", "BBB"]
    }


def test_last_added_records_added_symbols_with_market(tmp_path, monkeypatch) -> None:
    _isolate_local_only(monkeypatch)
    monkeypatch.setattr(
        scheduled_module.screener_runner,
        "run",
        lambda command: [{"name": "AAA"}, {"name": "BBB"}],
    )
    config = _cfg(commands=[_screen_cmd(market="india")])
    service = ScheduledScreenerService(config, tmp_path / "s.json")
    run(service.run())
    assert service.last_added == [("AAA", "india"), ("BBB", "india")]


def test_last_added_reset_on_full_list(tmp_path, monkeypatch) -> None:
    _isolate_local_only(monkeypatch)
    monkeypatch.setattr(
        scheduled_module.screener_runner, "run", lambda command: [{"name": "AAA"}]
    )
    config = _cfg(commands=[_screen_cmd()])
    service = ScheduledScreenerService(config, tmp_path / "s.json")
    run(service.run())
    assert service.last_added  # delta run populated it
    run(service.run(full_list=True))
    assert service.last_added == []  # full-list run carries no delta buttons


def test_send_screener_report_attaches_keyboard(tmp_path, monkeypatch) -> None:
    _isolate_local_only(monkeypatch)
    monkeypatch.setattr(
        scheduled_module.screener_runner, "run", lambda command: [{"name": "AAA"}]
    )
    config = _cfg(commands=[_screen_cmd()])
    service = ScheduledScreenerService(config, tmp_path / "s.json")
    ctx = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))
    sentinel = object()
    run(send_screener_report(ctx, service, keyboard_factory=lambda svc: sentinel))
    last = ctx.bot.send_message.await_args_list[-1].kwargs
    assert last["reply_markup"] is sentinel


def test_in_process_delta_between_runs(tmp_path, monkeypatch) -> None:
    _isolate_local_only(monkeypatch)
    path = tmp_path / "s.json"
    path.write_text(json.dumps({"India EMA": ["AAA", "BBB"]}))
    monkeypatch.setattr(
        scheduled_module.screener_runner,
        "run",
        lambda command: [{"name": "BBB"}, {"name": "CCC"}],
    )
    config = _cfg(commands=[_screen_cmd()])
    report = run(ScheduledScreenerService(config, path).run())

    assert "<b>India EMA - 1 new</b>\nCCC" in report
    assert "AAA" not in report
    assert json.loads(path.read_text()) == {"India EMA": ["BBB", "CCC"]}


def test_in_process_failure_isolated_and_preserves_baseline(
    tmp_path, monkeypatch
) -> None:
    _isolate_local_only(monkeypatch)
    path = tmp_path / "s.json"
    path.write_text(json.dumps({"India GARP": ["OLD"]}))

    def fake_run(command):
        if command.kind == "garp":
            raise RuntimeError("network down")
        return [{"name": "AAA"}]

    monkeypatch.setattr(scheduled_module.screener_runner, "run", fake_run)
    config = _cfg(
        commands=[
            _screen_cmd(),
            {"label": "India GARP", "kind": "garp", "market": "india"},
        ]
    )
    report = run(ScheduledScreenerService(config, path).run())

    assert "<b>India EMA - 1 new</b>\nAAA" in report
    assert report.endswith("\n\nFailed: India GARP (error)")
    # The good screen persisted; the failed one kept its previous baseline.
    assert json.loads(path.read_text()) == {
        "India EMA": ["AAA"],
        "India GARP": ["OLD"],
    }


def test_in_process_empty_rows_note(tmp_path, monkeypatch) -> None:
    _isolate_local_only(monkeypatch)
    monkeypatch.setattr(scheduled_module.screener_runner, "run", lambda command: [])
    config = _cfg(commands=[_screen_cmd()])
    path = tmp_path / "s.json"
    path.write_text(json.dumps({"India EMA": ["OLD"]}))
    service = ScheduledScreenerService(config, path)
    # A screen with zero matches is not a failure: a quiet run stays silent
    # and the baseline is kept.
    assert run(service.run(quiet=True)) is None
    assert json.loads(path.read_text()) == {"India EMA": ["OLD"]}
    report = run(service.run())
    assert "Failed" not in report
    full = run(
        ScheduledScreenerService(config, tmp_path / "s.json").run(full_list=True)
    )
    assert "No rows returned" in full


def test_in_process_timeout(tmp_path, monkeypatch) -> None:
    _isolate_local_only(monkeypatch)

    def slow_run(command):
        # Sleeps past the 1s soft timeout; the wait_for fires first. The thread
        # finishes shortly after so the test stays offline and self-contained.
        time.sleep(1.3)
        return []

    monkeypatch.setattr(scheduled_module.screener_runner, "run", slow_run)
    config = _cfg(timeout_seconds=1, commands=[_screen_cmd(label="Slow")])
    report = run(
        ScheduledScreenerService(config, tmp_path / "s.json").run(full_list=True)
    )
    assert "timed out" in report


def test_argv_command_still_uses_subprocess(tmp_path, monkeypatch) -> None:
    _isolate_local_only(monkeypatch)

    def boom(command):  # pragma: no cover - must never be called
        raise AssertionError("in-process runner used for an argv-only command")

    monkeypatch.setattr(scheduled_module.screener_runner, "run", boom)
    config = _cfg(
        commands=[
            {
                "label": "India EMA",
                "command": _py(
                    "print('name,close,change,setup_score');print('ZZZ,1,1,1')"
                ),
            }
        ]
    )
    report = run(ScheduledScreenerService(config, tmp_path / "s.json").run())
    assert "<b>India EMA - 1 new</b>\nZZZ" in report


def test_quiet_run_returns_none_when_nothing_is_new(tmp_path, monkeypatch) -> None:
    _isolate_local_only(monkeypatch)
    path = tmp_path / "s.json"
    path.write_text(json.dumps({"India EMA": ["AAA"]}))
    monkeypatch.setattr(
        scheduled_module.screener_runner, "run", lambda command: [{"name": "AAA"}]
    )
    service = ScheduledScreenerService(_cfg(commands=[_screen_cmd()]), path)
    assert run(service.run(quiet=True)) is None
    # A manual run still answers.
    assert "No new symbols since the last run." in run(service.run())


def test_quiet_run_still_reports_failures(tmp_path, monkeypatch) -> None:
    _isolate_local_only(monkeypatch)

    def fail(command):
        raise RuntimeError("down")

    monkeypatch.setattr(scheduled_module.screener_runner, "run", fail)
    service = ScheduledScreenerService(
        _cfg(commands=[_screen_cmd()]), tmp_path / "s.json"
    )
    report = run(service.run(quiet=True))
    assert report is not None
    assert report.startswith("<b>Screener - ")
    assert report.endswith("Failed: India EMA (error)")


def test_send_screener_report_quiet_sends_nothing(tmp_path, monkeypatch) -> None:
    _isolate_local_only(monkeypatch)
    path = tmp_path / "s.json"
    path.write_text(json.dumps({"India EMA": ["AAA"]}))
    monkeypatch.setattr(
        scheduled_module.screener_runner, "run", lambda command: [{"name": "AAA"}]
    )
    service = ScheduledScreenerService(_cfg(commands=[_screen_cmd()]), path)
    ctx = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))
    run(send_screener_report(ctx, service, chat_ids=[1], quiet=True))
    ctx.bot.send_message.assert_not_awaited()


def test_digest_layout_lists_only_screens_with_new_symbols(
    tmp_path, monkeypatch
) -> None:
    _isolate_local_only(monkeypatch)
    path = tmp_path / "s.json"
    path.write_text(json.dumps({"India EMA": ["AAA"], "US EMA": ["NVDA"]}))

    def fake_run(command):
        if command.market == "india":
            return [{"name": "AAA"}, {"name": "BBB"}, {"name": "CCC"}]
        return [{"name": "NVDA"}]

    monkeypatch.setattr(scheduled_module.screener_runner, "run", fake_run)
    config = _cfg(commands=[_screen_cmd(), _screen_cmd(label="US EMA", market="us")])
    report = run(ScheduledScreenerService(config, path).run(quiet=True))
    assert report is not None
    header, *body = report.split("\n")
    assert header.startswith("<b>Screener - ") and header.endswith("</b>")
    assert body == ["", "<b>India EMA - 2 new</b>", "BBB, CCC"]
