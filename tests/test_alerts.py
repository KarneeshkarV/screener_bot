from __future__ import annotations

import json
import logging

from screener_bot import alerts as alerts_module
from screener_bot.alerts import AlertService
from screener_bot.config import BotConfig, WatchItem
from screener_bot.technical import RuleStatus, TechnicalStatus


def _config(**alerts) -> BotConfig:
    return BotConfig.model_validate(
        {
            "telegram": {"allowed_chat_ids": [1]},
            "rulesets": {"x": {}},
            "alerts": alerts or {"enabled": True},
        }
    )


class _StubTechnical:
    def __init__(self, statuses: list[TechnicalStatus]) -> None:
        self._statuses = statuses

    def check_items(self, items) -> list[TechnicalStatus]:
        return self._statuses


def _status(
    *,
    symbol: str = "AAPL",
    market: str = "us",
    close: float = 100.0,
    entry_matched: bool | None = False,
    high: float = 200.0,
    low: float = 50.0,
    volume: float = 1000.0,
    avg_volume: float = 1000.0,
    volume_z: float | None = None,
    volume_rvol: float | None = None,
    daily_change_pct: float | None = 1.0,
) -> TechnicalStatus:
    item = WatchItem(symbol=symbol, market=market, ruleset="x")
    status = TechnicalStatus(item=item, ticker=symbol)
    status.close = close
    status.daily_change_pct = daily_change_pct
    status.entry = RuleStatus(entry_matched)
    status.exit = RuleStatus(False)
    status.high_52w = high
    status.low_52w = low
    status.last_volume = volume
    status.avg_volume_20 = avg_volume
    status.volume_z = volume_z
    status.volume_rvol = volume_rvol
    return status


_ITEMS = [WatchItem(symbol="AAPL", market="us", ruleset="x")]


def _service(statuses, path, config: BotConfig | None = None) -> AlertService:
    return AlertService(
        config or _config(), _StubTechnical(statuses), watchlist_state_path=path
    )


def _run_pair(tmp_path, before: TechnicalStatus, after: TechnicalStatus):
    """Seed a baseline with ``before``, then evaluate ``after`` against it."""
    path = tmp_path / "state.json"
    _service([before], path).evaluate_watchlist(_ITEMS)
    service = _service([after], path)
    return service, service.evaluate_watchlist(_ITEMS)


def _body(report: str) -> list[str]:
    """The aligned rows between the <pre> tags."""
    start = report.index("<pre>") + len("<pre>")
    return report[start : report.index("</pre>")].split("\n")


# --- diff semantics ---------------------------------------------------------


def test_first_run_is_silent_baseline(tmp_path) -> None:
    service = _service([_status()], tmp_path / "state.json")
    assert service.evaluate_watchlist(_ITEMS) is None
    assert (tmp_path / "state.json").exists()


def test_empty_items_returns_none(tmp_path) -> None:
    service = _service([_status()], tmp_path / "state.json")
    service.last_changed = [("X", "us")]
    assert service.evaluate_watchlist([]) is None
    assert service.last_changed == []


def test_no_change_produces_no_report(tmp_path) -> None:
    _, report = _run_pair(tmp_path, _status(), _status())
    assert report is None


def test_entry_signal_flip_is_reported(tmp_path) -> None:
    _, report = _run_pair(
        tmp_path, _status(entry_matched=False), _status(entry_matched=True)
    )
    assert report is not None
    assert _body(report) == ["AAPL  $100.00 (+1.0%)  entry signal"]


def test_entry_from_unknown_state_does_not_fire(tmp_path) -> None:
    _, report = _run_pair(
        tmp_path, _status(entry_matched=None), _status(entry_matched=True)
    )
    assert report is None


def test_cleared_condition_is_not_news(tmp_path) -> None:
    _, report = _run_pair(
        tmp_path,
        _status(entry_matched=True, close=200.0, high=200.0),
        _status(entry_matched=False, close=150.0, high=200.0),
    )
    assert report is None


def test_new_52_week_high(tmp_path) -> None:
    _, report = _run_pair(
        tmp_path, _status(close=180.0), _status(close=205.0, high=205.0)
    )
    assert report is not None
    assert _body(report) == ["AAPL  $205.00 (+1.0%)  new 52w high"]


def test_new_52_week_low(tmp_path) -> None:
    _, report = _run_pair(tmp_path, _status(close=60.0), _status(close=50.0, low=50.0))
    assert report is not None
    assert "new 52w low" in report


def test_volume_spike_fires_on_z_score_alone(tmp_path) -> None:
    _, report = _run_pair(
        tmp_path, _status(), _status(volume=2500.0, volume_z=2.5, volume_rvol=None)
    )
    assert report is not None
    # No RVOL, so the multiple comes from raw volume over the 20-day average.
    assert "volume 2.5x avg" in report


def test_volume_spike_fires_on_rvol_alone(tmp_path) -> None:
    _, report = _run_pair(tmp_path, _status(), _status(volume_z=0.5, volume_rvol=2.4))
    assert report is not None
    assert "volume 2.4x avg" in report


def test_volume_spike_without_any_ratio_says_spike(tmp_path) -> None:
    _, report = _run_pair(tmp_path, _status(), _status(volume_z=3.0, avg_volume=0.0))
    assert report is not None
    assert "volume spike" in report


def test_high_raw_volume_without_metrics_is_not_a_spike(tmp_path) -> None:
    _, report = _run_pair(tmp_path, _status(), _status(volume=9000.0))
    assert report is None


def test_volume_thresholds_come_from_config(tmp_path) -> None:
    path = tmp_path / "state.json"
    config = _config(volume_spike_multiple=5.0, volume_z_threshold=5.0)
    _service([_status()], path, config).evaluate_watchlist(_ITEMS)
    report = _service(
        [_status(volume_z=3.0, volume_rvol=3.0)], path, config
    ).evaluate_watchlist(_ITEMS)
    assert report is None


def test_closed_market_symbols_are_skipped_and_keep_baseline(tmp_path) -> None:
    path = tmp_path / "state.json"
    items = [
        WatchItem(symbol="AAPL", market="us", ruleset="x"),
        WatchItem(symbol="NSE:ROLEXRINGS", market="india", ruleset="x"),
    ]
    india = _status(symbol="NSE:ROLEXRINGS", market="india")
    _service([_status(), india], path).evaluate_watchlist(items)

    class _Recording(_StubTechnical):
        def check_items(self, items):
            self.seen = [item.symbol for item in items]
            return super().check_items(items)

    technical = _Recording([_status(symbol="NSE:ROLEXRINGS", market="india")])
    service = AlertService(_config(), technical, watchlist_state_path=path)
    # Only India is open: AAPL is not fetched and cannot alert.
    assert service.evaluate_watchlist(items, {"india"}) is None
    assert technical.seen == ["NSE:ROLEXRINGS"]
    # AAPL keeps its baseline, so its next real change still fires.
    assert "AAPL" in json.loads(path.read_text())
    report = _service([_status(entry_matched=True)], path).evaluate_watchlist(
        items[:1], {"us"}
    )
    assert report is not None and "entry signal" in report


def test_no_open_market_checks_nothing(tmp_path) -> None:
    service = _service([_status()], tmp_path / "state.json")
    assert service.evaluate_watchlist(_ITEMS, set()) is None
    assert not (tmp_path / "state.json").exists()


def test_data_gap_does_not_clear_baseline(tmp_path) -> None:
    path = tmp_path / "state.json"
    _service([_status()], path).evaluate_watchlist(_ITEMS)

    # A run with no price data must not emit a spurious alert or reset state.
    gap = TechnicalStatus(
        item=WatchItem(symbol="AAPL", market="us", ruleset="x"),
        ticker="AAPL",
        error="No price data available",
    )
    assert _service([gap], path).evaluate_watchlist(_ITEMS) is None
    assert "AAPL" in json.loads(path.read_text())

    # After data returns with a real change, alerting resumes from the baseline.
    resumed = _service([_status(entry_matched=True)], path).evaluate_watchlist(_ITEMS)
    assert resumed is not None
    assert "entry signal" in resumed


def test_data_gap_for_unseen_symbol_is_skipped(tmp_path) -> None:
    gap = TechnicalStatus(
        item=WatchItem(symbol="NEW", market="us", ruleset="x"),
        ticker="NEW",
        error="No price data available",
    )
    path = tmp_path / "state.json"
    assert _service([gap], path).evaluate_watchlist(_ITEMS) is None
    assert json.loads(path.read_text()) == {}


# --- layout ------------------------------------------------------------------


def test_report_layout_one_aligned_line_per_symbol(tmp_path) -> None:
    path = tmp_path / "state.json"
    before = [
        _status(symbol="NVDA", close=180.0),
        _status(symbol="NSE:TATAELXSI", market="india", close=6000.0, high=7000.0),
        _status(symbol="NSE:ROLEXRINGS", market="india", close=1400.0),
    ]
    after = [
        _status(symbol="NVDA", close=182.1, volume_rvol=2.4, daily_change_pct=1.2),
        _status(
            symbol="NSE:TATAELXSI",
            market="india",
            close=6410.0,
            high=6410.0,
            daily_change_pct=2.3,
        ),
        _status(
            symbol="NSE:ROLEXRINGS",
            market="india",
            close=1480.0,
            entry_matched=True,
            daily_change_pct=4.1,
        ),
    ]
    _service(before, path).evaluate_watchlist(_ITEMS)
    service = _service(after, path)
    report = service.evaluate_watchlist(_ITEMS)

    assert report is not None
    header = report.split("\n")[0]
    assert header.startswith("<b>Watchlist - ") and header.endswith("</b>")
    # Entry signal first, then 52w, then volume; columns line up.
    assert _body(report) == [
        "ROLEXRINGS  Rs 1,480.00 (+4.1%)  entry signal",
        "TATAELXSI   Rs 6,410.00 (+2.3%)  new 52w high",
        "NVDA        $182.10 (+1.2%)      volume 2.4x avg",
    ]
    assert service.last_changed == [
        ("NSE:ROLEXRINGS", "india"),
        ("NSE:TATAELXSI", "india"),
        ("NVDA", "us"),
    ]


def test_several_events_share_one_line(tmp_path) -> None:
    _, report = _run_pair(
        tmp_path,
        _status(close=180.0),
        _status(close=205.0, high=205.0, entry_matched=True, volume_rvol=3.0),
    )
    assert report is not None
    assert _body(report) == [
        "AAPL  $205.00 (+1.0%)  entry signal, new 52w high, volume 3.0x avg"
    ]


def test_missing_daily_change_omits_percentage(tmp_path) -> None:
    _, report = _run_pair(
        tmp_path,
        _status(),
        _status(entry_matched=True, daily_change_pct=None),
    )
    assert report is not None
    assert _body(report) == ["AAPL  $100.00  entry signal"]


def test_tiny_loss_does_not_print_negative_zero(tmp_path) -> None:
    _, report = _run_pair(
        tmp_path,
        _status(),
        _status(entry_matched=True, daily_change_pct=-0.01),
    )
    assert report is not None
    assert _body(report) == ["AAPL  $100.00 (+0.0%)  entry signal"]


def test_symbol_is_html_escaped(tmp_path) -> None:
    path = tmp_path / "state.json"
    item = "NSE:M&M"
    _service([_status(symbol=item, market="india")], path).evaluate_watchlist(_ITEMS)
    report = _service(
        [_status(symbol=item, market="india", entry_matched=True)], path
    ).evaluate_watchlist(_ITEMS)
    assert report is not None
    assert "M&amp;M" in report


# --- chat ids ----------------------------------------------------------------


def test_chat_ids_default_to_allowed(tmp_path) -> None:
    assert _service([], tmp_path / "s.json").chat_ids() == [1]


def test_chat_ids_prefer_alerts_config(tmp_path) -> None:
    service = _service([], tmp_path / "s.json", _config(chat_ids=[99]))
    assert service.chat_ids() == [99]


def test_alerts_config_defaults() -> None:
    config = _config()
    assert config.alerts.enabled is True
    assert config.alerts.interval_minutes == 60
    assert config.alerts.volume_spike_multiple == 2.0
    assert config.alerts.volume_z_threshold == 2.0


def test_default_state_path_is_under_home(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(alerts_module.Path, "home", lambda: tmp_path)
    service = AlertService(_config(), _StubTechnical([]))
    assert service.watchlist_state_path == (
        tmp_path / ".screener_bot" / "watchlist_alert_state.json"
    )


# --- state persistence -------------------------------------------------------


def test_load_state_ignores_non_dict_payload(tmp_path) -> None:
    path = tmp_path / "state.json"
    path.write_text("[1, 2, 3]")
    # A non-dict state file is treated as empty, so this run is a silent baseline.
    assert _service([_status()], path).evaluate_watchlist(_ITEMS) is None


def test_load_state_filters_malformed_entries(tmp_path) -> None:
    path = tmp_path / "state.json"
    path.write_text('{"AAPL": {"entry": false}, "BAD": 5}')
    report = _service([_status(entry_matched=True)], path).evaluate_watchlist(_ITEMS)
    # "BAD" is dropped; AAPL keeps its baseline and its entry flip fires.
    assert report is not None
    assert "entry signal" in report
    assert "BAD" not in json.loads(path.read_text())


def test_save_state_atomic_survives_replace_failure(
    tmp_path, monkeypatch, caplog
) -> None:
    path = tmp_path / "state.json"
    _service([_status()], path).evaluate_watchlist(_ITEMS)
    original = path.read_text()

    def boom(src, dst):
        raise OSError("disk full")

    monkeypatch.setattr(alerts_module.os, "replace", boom)
    with caplog.at_level(logging.WARNING):
        # Persistence failure must not raise.
        _service([_status(entry_matched=True)], path).evaluate_watchlist(_ITEMS)

    # The previous state file is untouched (no truncated/corrupt overwrite).
    assert path.read_text() == original
    warning = next(
        record
        for record in caplog.records
        if "could not persist alert state" in record.getMessage()
    )
    assert str(path) in warning.getMessage()
    assert "disk full" in warning.getMessage()


def test_save_state_oserror_is_swallowed(tmp_path) -> None:
    blocker = tmp_path / "blocker"
    blocker.write_text("not a directory")
    path = blocker / "state.json"  # parent is a file -> mkdir/open raise OSError
    assert _service([_status()], path).evaluate_watchlist(_ITEMS) is None


def test_load_state_prefers_turso_over_local_file(tmp_path, monkeypatch) -> None:
    path = tmp_path / "state.json"
    # The local file says entry already fired; the Turso baseline says it has not.
    path.write_text(json.dumps({"AAPL": {"entry": True}}))
    baseline = _service([], tmp_path / "other.json")._compute_flags(_status())
    monkeypatch.setattr(
        alerts_module.state_store, "load", lambda key: json.dumps({"AAPL": baseline})
    )
    saved: dict[str, str] = {}
    monkeypatch.setattr(
        alerts_module.state_store,
        "save",
        lambda key, value: saved.__setitem__(key, value),
    )

    report = _service([_status(entry_matched=True)], path).evaluate_watchlist(_ITEMS)

    # Diffed against the Turso baseline, not the stale local file.
    assert report is not None
    assert "entry signal" in report
    key = alerts_module.WATCHLIST_STATE_KEY
    assert json.loads(saved[key])["AAPL"]["entry"] is True
    # The local file mirror is refreshed too.
    assert json.loads(path.read_text())["AAPL"]["entry"] is True


def test_load_state_falls_back_to_file_when_turso_empty(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(alerts_module.state_store, "load", lambda key: None)
    monkeypatch.setattr(alerts_module.state_store, "save", lambda key, value: None)
    _, report = _run_pair(tmp_path, _status(), _status(entry_matched=True))
    assert report is not None
    assert "entry signal" in report


def test_load_state_falls_back_when_turso_blob_is_invalid_json(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setattr(alerts_module.state_store, "load", lambda key: "not json{")
    monkeypatch.setattr(alerts_module.state_store, "save", lambda key, value: None)
    _, report = _run_pair(tmp_path, _status(), _status(entry_matched=True))
    assert report is not None
    assert "entry signal" in report


def test_turso_client_errors_never_crash_an_alert_run(tmp_path, monkeypatch) -> None:
    class _Broken:
        def execute(self, stmt, args=None):
            raise RuntimeError("turso down")

        def close(self) -> None:
            pass

    monkeypatch.setattr(alerts_module.state_store, "connect", lambda: _Broken())
    _, report = _run_pair(tmp_path, _status(), _status(entry_matched=True))
    assert report is not None
    assert "entry signal" in report
