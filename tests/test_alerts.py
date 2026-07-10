from __future__ import annotations

import json
import logging

from screener_bot import alerts as alerts_module
from screener_bot.alerts import AlertService
from screener_bot.config import BotConfig, PortfolioItem
from screener_bot.technical import RuleStatus, TechnicalStatus


def _config(**alerts) -> BotConfig:
    return BotConfig.model_validate(
        {
            "telegram": {"allowed_chat_ids": [1]},
            "portfolio": [{"symbol": "AAPL", "market": "us", "ruleset": "x"}],
            "rulesets": {"x": {}},
            "alerts": alerts or {"enabled": True},
        }
    )


class _StubTechnical:
    def __init__(self, statuses: list[TechnicalStatus]) -> None:
        self._statuses = statuses

    def check_portfolio(self) -> list[TechnicalStatus]:
        return self._statuses

    def check_items(self, items) -> list[TechnicalStatus]:
        return self._statuses


def _status(
    *,
    close: float,
    exit_matched: bool,
    entry_matched: bool = True,
    high: float = 200.0,
    low: float = 50.0,
    volume: float = 1000.0,
    avg_volume: float = 1000.0,
    volume_z: float | None = None,
    volume_rvol: float | None = None,
    stop_loss: float | None = None,
) -> TechnicalStatus:
    item = PortfolioItem(symbol="AAPL", market="us", ruleset="x", stop_loss=stop_loss)
    status = TechnicalStatus(item=item, ticker="AAPL")
    status.close = close
    status.daily_change_pct = 1.0
    status.entry = RuleStatus(entry_matched)
    status.exit = RuleStatus(exit_matched)
    status.high_52w = high
    status.low_52w = low
    status.last_volume = volume
    status.avg_volume_20 = avg_volume
    status.volume_z = volume_z
    status.volume_rvol = volume_rvol
    return status


def test_first_run_is_silent_baseline(tmp_path) -> None:
    service = AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=False)]),
        state_path=tmp_path / "state.json",
    )
    assert service.evaluate() is None


def test_no_change_produces_no_report(tmp_path) -> None:
    path = tmp_path / "state.json"
    status = _status(close=100.0, exit_matched=False)
    AlertService(_config(), _StubTechnical([status]), state_path=path).evaluate()
    report = AlertService(
        _config(), _StubTechnical([status]), state_path=path
    ).evaluate()
    assert report is None


def test_exit_flip_volume_spike_and_near_high(tmp_path) -> None:
    path = tmp_path / "state.json"
    AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=False)]),
        state_path=path,
    ).evaluate()

    report = AlertService(
        _config(),
        _StubTechnical(
            [
                _status(
                    close=180.0,
                    exit_matched=True,
                    volume=3000.0,
                    volume_z=3.1,
                    volume_rvol=3.0,
                )
            ]
        ),
        state_path=path,
    ).evaluate()

    assert report is not None
    assert "Exit signal triggered" in report
    assert "Within 15% of 52-week high" in report
    assert "Volume spike" in report
    assert "3.0× 20d avg" in report
    assert "(z 3.1)" in report


def test_new_52_week_high(tmp_path) -> None:
    path = tmp_path / "state.json"
    AlertService(
        _config(),
        _StubTechnical([_status(close=180.0, exit_matched=False)]),
        state_path=path,
    ).evaluate()

    report = AlertService(
        _config(),
        _StubTechnical([_status(close=205.0, exit_matched=False, high=205.0)]),
        state_path=path,
    ).evaluate()

    assert report is not None
    assert "New 52-week high" in report


def test_data_gap_does_not_clear_baseline(tmp_path) -> None:
    path = tmp_path / "state.json"
    AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=False)]),
        state_path=path,
    ).evaluate()

    # A run with no price data must not emit a spurious "cleared" alert.
    error_status = TechnicalStatus(
        item=PortfolioItem(symbol="AAPL", market="us", ruleset="x"),
        ticker="AAPL",
        error="No price data available",
    )
    report = AlertService(
        _config(), _StubTechnical([error_status]), state_path=path
    ).evaluate()
    assert report is None

    # After data returns with a real change, alerting resumes from the baseline.
    resumed = AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=True)]),
        state_path=path,
    ).evaluate()
    assert resumed is not None
    assert "Exit signal triggered" in resumed


def test_chat_ids_default_to_allowed(tmp_path) -> None:
    service = AlertService(
        _config(), _StubTechnical([]), state_path=tmp_path / "s.json"
    )
    assert service.chat_ids() == [1]


def test_alerts_config_defaults() -> None:
    config = _config()
    assert config.alerts.enabled is True
    assert config.alerts.interval_minutes == 60
    assert config.alerts.near_high_pct == 15.0
    assert config.alerts.volume_spike_multiple == 2.0
    assert config.alerts.volume_z_threshold == 2.0


def test_volume_spike_fires_on_z_score_alone(tmp_path) -> None:
    path = tmp_path / "state.json"
    AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=False)]),
        state_path=path,
    ).evaluate()

    report = AlertService(
        _config(),
        _StubTechnical(
            [_status(close=100.0, exit_matched=False, volume_z=2.5, volume_rvol=1.4)]
        ),
        state_path=path,
    ).evaluate()

    assert report is not None
    assert "Volume spike" in report
    assert "(z 2.5)" in report


def test_volume_spike_fires_on_rvol_alone(tmp_path) -> None:
    path = tmp_path / "state.json"
    AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=False)]),
        state_path=path,
    ).evaluate()

    report = AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=False, volume_rvol=2.4)]),
        state_path=path,
    ).evaluate()

    assert report is not None
    assert "Volume spike: 2.4× 20d avg" in report


def test_high_raw_volume_without_metrics_is_not_a_spike(tmp_path) -> None:
    path = tmp_path / "state.json"
    AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=False)]),
        state_path=path,
    ).evaluate()

    # Raw volume 10x the 20d average, but no detector metrics (e.g. short
    # history) -> the z/RVOL-based flag must not fire.
    report = AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=False, volume=10_000.0)]),
        state_path=path,
    ).evaluate()

    assert report is None or "Volume spike" not in report


def test_entry_signal_flip_is_reported(tmp_path) -> None:
    path = tmp_path / "state.json"
    AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=False, entry_matched=False)]),
        state_path=path,
    ).evaluate()

    report = AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=False, entry_matched=True)]),
        state_path=path,
    ).evaluate()

    assert report is not None
    assert "Entry signal triggered" in report


def test_new_52_week_low(tmp_path) -> None:
    path = tmp_path / "state.json"
    AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=False, low=50.0)]),
        state_path=path,
    ).evaluate()

    report = AlertService(
        _config(),
        _StubTechnical([_status(close=49.0, exit_matched=False, low=49.0)]),
        state_path=path,
    ).evaluate()

    assert report is not None
    assert "New 52-week low" in report


def test_approaching_stop_loss_flag(tmp_path) -> None:
    path = tmp_path / "state.json"
    # Baseline well above the stop, then drift to within near_stop_pct (3%).
    AlertService(
        _config(),
        _StubTechnical([_status(close=120.0, exit_matched=False, stop_loss=100.0)]),
        state_path=path,
    ).evaluate()

    report = AlertService(
        _config(),
        _StubTechnical([_status(close=102.0, exit_matched=False, stop_loss=100.0)]),
        state_path=path,
    ).evaluate()

    assert report is not None
    assert "Approaching stop-loss" in report
    assert "$100.00" in report


def test_stop_loss_hit_flag(tmp_path) -> None:
    path = tmp_path / "state.json"
    AlertService(
        _config(),
        _StubTechnical([_status(close=120.0, exit_matched=False, stop_loss=100.0)]),
        state_path=path,
    ).evaluate()

    report = AlertService(
        _config(),
        _StubTechnical([_status(close=99.0, exit_matched=False, stop_loss=100.0)]),
        state_path=path,
    ).evaluate()

    assert report is not None
    assert "Stop-loss hit" in report


def test_stop_hit_prepends_siren_banner(tmp_path) -> None:
    path = tmp_path / "state.json"
    AlertService(
        _config(),
        _StubTechnical([_status(close=120.0, exit_matched=False, stop_loss=100.0)]),
        state_path=path,
    ).evaluate()
    report = AlertService(
        _config(),
        _StubTechnical([_status(close=99.0, exit_matched=False, stop_loss=100.0)]),
        state_path=path,
    ).evaluate()
    assert report is not None
    # Banner is the very first line, before the "🔔 Alerts" header.
    assert report.startswith("🚨🚨")
    assert report.index("🚨") < report.index("🔔 Alerts")


def test_near_stop_prepends_warning_banner_not_siren(tmp_path) -> None:
    path = tmp_path / "state.json"
    AlertService(
        _config(),
        _StubTechnical([_status(close=120.0, exit_matched=False, stop_loss=100.0)]),
        state_path=path,
    ).evaluate()
    report = AlertService(
        _config(),
        _StubTechnical([_status(close=102.0, exit_matched=False, stop_loss=100.0)]),
        state_path=path,
    ).evaluate()
    assert report is not None
    assert report.startswith("⚠️⚠️")
    assert "🚨" not in report  # approaching only -> no siren banner


def test_no_stop_loss_means_no_stop_flag(tmp_path) -> None:
    path = tmp_path / "state.json"
    AlertService(
        _config(),
        _StubTechnical([_status(close=120.0, exit_matched=False)]),
        state_path=path,
    ).evaluate()
    report = AlertService(
        _config(),
        _StubTechnical([_status(close=10.0, exit_matched=False)]),
        state_path=path,
    ).evaluate()
    # Price collapsed but no stop configured -> no stop-loss line (other flags only).
    assert report is None or "stop-loss" not in report.lower()


def test_chat_ids_prefer_alerts_config(tmp_path) -> None:
    config = _config(chat_ids=[99])
    service = AlertService(config, _StubTechnical([]), state_path=tmp_path / "s.json")
    assert service.chat_ids() == [99]


def test_load_state_ignores_non_dict_payload(tmp_path) -> None:
    path = tmp_path / "state.json"
    path.write_text("[1, 2, 3]")
    service = AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=False)]),
        state_path=path,
    )
    # A non-dict state file is treated as empty, so this run is a silent baseline.
    assert service.evaluate() is None


def test_load_state_filters_malformed_entries(tmp_path) -> None:
    path = tmp_path / "state.json"
    path.write_text('{"AAPL": {"entry": true}, "BAD": 5}')
    service = AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=False)]),
        state_path=path,
    )
    # "BAD" has a non-dict value and is dropped; the run completes without error.
    assert service.evaluate() is None


def test_save_state_atomic_survives_replace_failure(
    tmp_path, monkeypatch, caplog
) -> None:
    path = tmp_path / "state.json"
    AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=False)]),
        state_path=path,
    ).evaluate()
    original = path.read_text()

    def boom(src, dst):
        raise OSError("disk full")

    monkeypatch.setattr(alerts_module.os, "replace", boom)
    service = AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=True)]),
        state_path=path,
    )
    with caplog.at_level(logging.WARNING):
        service.evaluate()  # persistence failure must not raise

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
    service = AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=False)]),
        state_path=path,
    )
    assert service.evaluate() is None  # persistence failure must not raise


def test_load_state_prefers_turso_over_local_file(tmp_path, monkeypatch) -> None:
    path = tmp_path / "state.json"
    # Local file says exit is already triggered; Turso baseline says it is not.
    path.write_text(json.dumps({"AAPL": {"exit": True, "entry": True}}))
    baseline = AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=False)]),
        state_path=tmp_path / "other.json",
    )._compute_flags(_status(close=100.0, exit_matched=False))
    monkeypatch.setattr(
        alerts_module.state_store,
        "load",
        lambda key: json.dumps({"AAPL": baseline}),
    )
    saved: dict[str, str] = {}
    monkeypatch.setattr(
        alerts_module.state_store,
        "save",
        lambda key, value: saved.__setitem__(key, value),
    )

    report = AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=True)]),
        state_path=path,
    ).evaluate()

    # Diffed against the Turso baseline, not the stale local file.
    assert report is not None
    assert "Exit signal triggered" in report
    assert alerts_module.STATE_KEY in saved
    assert json.loads(saved[alerts_module.STATE_KEY])["AAPL"]["exit"] is True
    # The local file mirror is refreshed too.
    assert json.loads(path.read_text())["AAPL"]["exit"] is True


def test_load_state_falls_back_to_file_when_turso_empty(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(alerts_module.state_store, "load", lambda key: None)
    monkeypatch.setattr(alerts_module.state_store, "save", lambda key, value: None)
    path = tmp_path / "state.json"
    AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=False)]),
        state_path=path,
    ).evaluate()
    report = AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=True)]),
        state_path=path,
    ).evaluate()
    assert report is not None
    assert "Exit signal triggered" in report


def test_load_state_falls_back_when_turso_blob_is_invalid_json(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setattr(alerts_module.state_store, "load", lambda key: "not json{")
    monkeypatch.setattr(alerts_module.state_store, "save", lambda key, value: None)
    path = tmp_path / "state.json"
    AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=False)]),
        state_path=path,
    ).evaluate()
    report = AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=True)]),
        state_path=path,
    ).evaluate()
    assert report is not None
    assert "Exit signal triggered" in report


# --- watchlist alerts -------------------------------------------------------


_WATCH_ITEMS = [PortfolioItem(symbol="AAPL", market="us", ruleset="x")]


def _watchlist_service(statuses, tmp_path, name="wl_state.json"):
    return AlertService(
        _config(),
        _StubTechnical(statuses),
        state_path=tmp_path / "portfolio_state.json",
        watchlist_state_path=tmp_path / name,
    )


def test_watchlist_first_run_is_silent_baseline(tmp_path) -> None:
    service = _watchlist_service([_status(close=100.0, exit_matched=False)], tmp_path)
    assert service.evaluate_watchlist(_WATCH_ITEMS) is None


def test_watchlist_empty_items_returns_none(tmp_path) -> None:
    service = _watchlist_service([], tmp_path)
    assert service.evaluate_watchlist([]) is None
    assert service.last_changed == []


def test_watchlist_reports_entry_high_and_volume_only(tmp_path) -> None:
    path = tmp_path / "wl.json"
    _watchlist_service(
        [_status(close=100.0, exit_matched=True, entry_matched=False)],
        tmp_path,
        "wl.json",
    ).evaluate_watchlist(_WATCH_ITEMS)

    report = _watchlist_service(
        [
            _status(
                close=205.0,
                exit_matched=False,  # exit flip must NOT be reported
                entry_matched=True,
                high=205.0,
                volume_rvol=3.0,
            )
        ],
        tmp_path,
        "wl.json",
    ).evaluate_watchlist(_WATCH_ITEMS)

    assert report is not None
    assert "Watchlist" in report
    assert "Entry signal triggered" in report
    assert "New 52-week high" in report
    assert "Volume spike" in report
    # Exit signal is portfolio-only, never in the watchlist subset.
    assert "Exit signal" not in report
    assert path.exists()


def test_watchlist_ignores_stop_alerts(tmp_path) -> None:
    # Even with a stop configured, watchlist diffs never emit stop lines.
    item = PortfolioItem(symbol="AAPL", market="us", ruleset="x", stop_loss=100.0)
    base = TechnicalStatus(item=item, ticker="AAPL")
    base.close = 120.0
    base.entry = RuleStatus(True)
    base.exit = RuleStatus(False)
    base.high_52w = 200.0
    base.low_52w = 50.0
    _watchlist_service([base], tmp_path, "wl.json").evaluate_watchlist(_WATCH_ITEMS)

    hit = TechnicalStatus(item=item, ticker="AAPL")
    hit.close = 99.0
    hit.entry = RuleStatus(True)
    hit.exit = RuleStatus(False)
    hit.high_52w = 200.0
    hit.low_52w = 50.0
    report = _watchlist_service([hit], tmp_path, "wl.json").evaluate_watchlist(
        _WATCH_ITEMS
    )
    assert report is None or "stop-loss" not in report.lower()


def test_watchlist_gap_preserves_baseline(tmp_path) -> None:
    _watchlist_service(
        [_status(close=100.0, exit_matched=False, entry_matched=False)],
        tmp_path,
        "wl.json",
    ).evaluate_watchlist(_WATCH_ITEMS)

    error_status = TechnicalStatus(
        item=PortfolioItem(symbol="AAPL", market="us", ruleset="x"),
        ticker="AAPL",
        error="No price data available",
    )
    gap = _watchlist_service([error_status], tmp_path, "wl.json").evaluate_watchlist(
        _WATCH_ITEMS
    )
    assert gap is None

    resumed = _watchlist_service(
        [_status(close=100.0, exit_matched=False, entry_matched=True)],
        tmp_path,
        "wl.json",
    ).evaluate_watchlist(_WATCH_ITEMS)
    assert resumed is not None
    assert "Entry signal triggered" in resumed


def test_watchlist_uses_separate_state_key(tmp_path, monkeypatch) -> None:
    saved: dict[str, str] = {}
    monkeypatch.setattr(alerts_module.state_store, "load", lambda key: None)
    monkeypatch.setattr(
        alerts_module.state_store,
        "save",
        lambda key, value: saved.__setitem__(key, value),
    )
    _watchlist_service(
        [_status(close=100.0, exit_matched=False)], tmp_path, "wl.json"
    ).evaluate_watchlist(_WATCH_ITEMS)
    assert alerts_module.WATCHLIST_STATE_KEY in saved
    assert alerts_module.STATE_KEY not in saved


def test_watchlist_does_not_pollute_portfolio_state(tmp_path) -> None:
    # A watchlist run writes only its own file, never the portfolio state file.
    portfolio_path = tmp_path / "portfolio_state.json"
    service = AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=False)]),
        state_path=portfolio_path,
        watchlist_state_path=tmp_path / "wl.json",
    )
    service.evaluate_watchlist(_WATCH_ITEMS)
    assert not portfolio_path.exists()
    assert (tmp_path / "wl.json").exists()


def test_last_changed_tracks_changed_symbols(tmp_path) -> None:
    path = tmp_path / "state.json"
    AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=False)]),
        state_path=path,
    ).evaluate()
    service = AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=True)]),
        state_path=path,
    )
    service.evaluate()
    assert service.last_changed == [("AAPL", "us")]


def test_turso_client_errors_never_crash_an_alert_run(tmp_path, monkeypatch) -> None:
    class _Broken:
        def execute(self, stmt, args=None):
            raise RuntimeError("turso down")

        def close(self) -> None:
            pass

    monkeypatch.setattr(alerts_module.state_store, "connect", lambda: _Broken())
    path = tmp_path / "state.json"
    AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=False)]),
        state_path=path,
    ).evaluate()
    report = AlertService(
        _config(),
        _StubTechnical([_status(close=100.0, exit_matched=True)]),
        state_path=path,
    ).evaluate()
    assert report is not None
    assert "Exit signal triggered" in report
