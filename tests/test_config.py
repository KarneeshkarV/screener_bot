from __future__ import annotations

from pathlib import Path

import pytest

from screener_bot import config as config_module
from screener_bot.config import (
    AlertsConfig,
    BotConfig,
    EnvSettings,
    PaperPortfolioConfig,
    PortfolioItem,
    ScheduledScreenerConfig,
    ScreenerCommandConfig,
    TelegramConfig,
    load_config,
    load_paper_trading_config,
    load_settings,
)


class _FakeRows:
    def __init__(self, rows):
        self.rows = rows


class _FakeClient:
    def __init__(self, portfolio_rows):
        self._portfolio_rows = portfolio_rows
        self.closed = False

    def execute(self, stmt: str, args=None):
        if "SELECT symbol" in stmt:
            return _FakeRows(self._portfolio_rows)
        if "SELECT COUNT" in stmt:
            return _FakeRows([(len(self._portfolio_rows),)])
        return _FakeRows([])

    def close(self) -> None:
        self.closed = True


def test_load_config_pulls_portfolio_from_turso(monkeypatch) -> None:
    rows = [
        ("AAPL", "us", 267.18, None, "swing_momentum"),
        ("NSE:ATHERENERG", "india", 906.78, 850.0, "swing_momentum"),
    ]
    fake = _FakeClient(rows)
    monkeypatch.setattr(config_module.portfolio_store, "connect", lambda: fake)
    monkeypatch.setenv("TELEGRAM_ALLOWED_CHAT_IDS", "5526359855, 12345")

    config = load_config()
    assert {item.symbol for item in config.portfolio} == {"AAPL", "NSE:ATHERENERG"}
    assert {item.market for item in config.portfolio} == {"india", "us"}
    stops = {item.symbol: item.stop_loss for item in config.portfolio}
    assert stops == {"AAPL": None, "NSE:ATHERENERG": 850.0}
    assert config.telegram.allowed_chat_ids == [5526359855, 12345]
    assert config.scheduled_screener.enabled is True
    assert config.scheduled_screener.times == ["16:00", "02:30"]
    assert len(config.scheduled_screener.commands) == 6
    assert fake.closed is True


def test_load_config_raises_when_turso_unconfigured(monkeypatch) -> None:
    monkeypatch.setattr(config_module.portfolio_store, "connect", lambda: None)
    with pytest.raises(RuntimeError, match="Turso is not configured"):
        load_config()


def test_rejects_missing_symbol() -> None:
    raw = {
        "telegram": {"allowed_chat_ids": [1]},
        "portfolio": [{"market": "india", "ruleset": "x"}],
        "rulesets": {"x": {}},
    }
    with pytest.raises(Exception):
        BotConfig.model_validate(raw)


def test_rejects_missing_market() -> None:
    raw = {
        "telegram": {"allowed_chat_ids": [1]},
        "portfolio": [{"symbol": "NSE:RELIANCE", "ruleset": "x"}],
        "rulesets": {"x": {}},
    }
    with pytest.raises(Exception):
        BotConfig.model_validate(raw)


def test_portfolio_item_strips_and_rejects_empty() -> None:
    item = PortfolioItem(symbol=" AAPL ", market="us", ruleset=" x ")
    assert item.symbol == "AAPL"
    assert item.ruleset == "x"
    with pytest.raises(Exception):
        PortfolioItem(symbol="   ", market="us", ruleset="x")


def test_rejects_empty_portfolio() -> None:
    with pytest.raises(Exception):
        BotConfig.model_validate(
            {"telegram": {"allowed_chat_ids": [1]}, "portfolio": [], "rulesets": {}}
        )


def test_scheduled_times_validation() -> None:
    for bad in (["9am"], ["25:00"], ["10:99"]):
        with pytest.raises(Exception):
            ScheduledScreenerConfig(times=bad)
    assert ScheduledScreenerConfig(times=["09:30", "23:59"]).times == ["09:30", "23:59"]


def test_scheduled_timeout_must_be_positive() -> None:
    with pytest.raises(Exception):
        ScheduledScreenerConfig(timeout_seconds=0)


def test_screener_command_validation() -> None:
    with pytest.raises(Exception):
        ScreenerCommandConfig(label="  ", command=["x"])
    with pytest.raises(Exception):
        ScreenerCommandConfig(label="x", command=[])
    ok = ScreenerCommandConfig(label="India EMA", command=["echo", "hi"])
    assert ok.label == "India EMA"


def test_alerts_validation() -> None:
    with pytest.raises(Exception):
        AlertsConfig(interval_minutes=0)
    with pytest.raises(Exception):
        AlertsConfig(near_high_pct=0)
    with pytest.raises(Exception):
        AlertsConfig(near_high_pct=100)
    with pytest.raises(Exception):
        AlertsConfig(volume_spike_multiple=0)
    ok = AlertsConfig(
        interval_minutes=30, near_high_pct=10.0, volume_spike_multiple=1.5
    )
    assert ok.interval_minutes == 30


def test_env_settings_parses_chat_ids(monkeypatch) -> None:
    monkeypatch.setenv("TELEGRAM_ALLOWED_CHAT_IDS", "1, 2 , 3")
    settings = EnvSettings()
    assert settings.chat_ids() == [1, 2, 3]


def test_admin_chat_id_optional(monkeypatch) -> None:
    assert TelegramConfig(allowed_chat_ids=[1]).admin_chat_id is None
    assert TelegramConfig(allowed_chat_ids=[1], admin_chat_id=7).admin_chat_id == 7
    monkeypatch.setenv("TELEGRAM_ADMIN_CHAT_ID", "99")
    assert EnvSettings().telegram_admin_chat_id == 99


def test_load_settings_returns_env_settings() -> None:
    assert isinstance(load_settings(), EnvSettings)


def _patch_turso(monkeypatch) -> None:
    rows = [("AAPL", "us", 267.18, None, "swing_momentum")]
    monkeypatch.setattr(
        config_module.portfolio_store, "connect", lambda: _FakeClient(rows)
    )


def test_load_config_without_yaml_uses_defaults(monkeypatch, tmp_path) -> None:
    _patch_turso(monkeypatch)
    config = load_config(yaml_path=tmp_path / "missing.yaml")
    assert config.timezone == "Asia/Kolkata"
    assert config.scheduled_screener == config_module.DEFAULT_SCHEDULED_SCREENER
    assert config.alerts == config_module.DEFAULT_ALERTS
    assert config.paper == config_module.DEFAULT_PAPER
    assert config.rulesets == config_module.DEFAULT_RULESETS
    assert config.technical_snapshot == config_module.DEFAULT_TECHNICAL_SNAPSHOT


def test_yaml_overrides_scalar_and_nested_values(monkeypatch, tmp_path) -> None:
    _patch_turso(monkeypatch)
    yaml_path = tmp_path / "bot.yaml"
    yaml_path.write_text(
        """
timezone: America/New_York
scheduled_screener:
  enabled: false
  times: ["09:00"]
  working_directory: /opt/screener
  chat_ids: [42]
  timeout_seconds: 120
  commands:
    - label: Only One
      command: ["echo", "hi"]
alerts:
  interval_minutes: 15
  near_high_pct: 10
technical_snapshot:
  expressions:
    - label: Custom
      expression: "rsi(close, 7)"
""",
        encoding="utf-8",
    )
    config = load_config(yaml_path=yaml_path)
    assert config.timezone == "America/New_York"
    assert config.scheduled_screener.enabled is False
    assert config.scheduled_screener.times == ["09:00"]
    assert config.scheduled_screener.working_directory == "/opt/screener"
    assert config.scheduled_screener.chat_ids == [42]
    assert config.scheduled_screener.timeout_seconds == 120
    assert [c.label for c in config.scheduled_screener.commands] == ["Only One"]
    assert config.alerts.interval_minutes == 15
    assert config.alerts.near_high_pct == 10.0
    assert [e.label for e in config.technical_snapshot.expressions] == ["Custom"]


def test_yaml_partial_section_keeps_default_for_omitted_keys(
    monkeypatch, tmp_path
) -> None:
    _patch_turso(monkeypatch)
    yaml_path = tmp_path / "bot.yaml"
    yaml_path.write_text("alerts:\n  near_high_pct: 5\n", encoding="utf-8")
    config = load_config(yaml_path=yaml_path)
    assert config.alerts.near_high_pct == 5.0
    # Everything not mentioned keeps its default.
    assert config.alerts.interval_minutes == 60
    assert config.alerts.volume_spike_multiple == 2.0
    assert config.scheduled_screener == config_module.DEFAULT_SCHEDULED_SCREENER
    assert config.timezone == "Asia/Kolkata"


def test_yaml_can_disable_paper_regime_gate(monkeypatch, tmp_path) -> None:
    _patch_turso(monkeypatch)
    yaml_path = tmp_path / "bot.yaml"
    yaml_path.write_text(
        "paper:\n  regime_gate: false\n  blocked_regimes: [bear, pullback]\n",
        encoding="utf-8",
    )
    config = load_config(yaml_path=yaml_path)
    assert config.paper.regime_gate is False
    assert config.paper.blocked_regimes == ["bear", "pullback"]


def test_yaml_can_select_execution_trade_paper_engine(monkeypatch, tmp_path) -> None:
    _patch_turso(monkeypatch)
    yaml_path = tmp_path / "bot.yaml"
    yaml_path.write_text(
        "paper:\n  engine: execution_trade\n",
        encoding="utf-8",
    )
    config = load_config(yaml_path=yaml_path)
    assert config.paper.engine == "execution_trade"
    # Paper-only override leaves other sections at defaults.
    assert config.paper.regime_gate is True
    assert config.paper.blocked_regimes == ["bear"]
    assert config.timezone == "Asia/Kolkata"
    assert config.alerts == config_module.DEFAULT_ALERTS
    assert config.scheduled_screener == config_module.DEFAULT_SCHEDULED_SCREENER
    assert config.resilience == config_module.DEFAULT_RESILIENCE


def test_paper_portfolio_charges_bps_defaults_to_zero() -> None:
    pf = PaperPortfolioConfig()
    assert pf.charges_bps == 0.0
    assert pf.slippage_bps == 10


def test_paper_portfolio_charges_bps_loads_from_yaml(tmp_path) -> None:
    yaml_path = tmp_path / "paper_trading.yaml"
    yaml_path.write_text(
        """
portfolios:
  india-momentum:
    market: india
    strategy: rs_breakout
    slippage_bps: 10
    charges_bps: 12
  us-aggressive:
    market: us
    strategy: rs_breakout
    slippage_bps: 5
    charges_bps: 1
""",
        encoding="utf-8",
    )
    cfg = load_paper_trading_config(yaml_path=yaml_path)
    assert cfg.portfolios["india-momentum"].charges_bps == 12.0
    assert cfg.portfolios["us-aggressive"].charges_bps == 1.0
    # Omitted charges_bps keeps the model default.
    bare = tmp_path / "bare.yaml"
    bare.write_text(
        "portfolios:\n  x:\n    market: india\n    strategy: rs_breakout\n",
        encoding="utf-8",
    )
    assert load_paper_trading_config(yaml_path=bare).portfolios["x"].charges_bps == 0.0


def test_yaml_overrides_resilience_partially(monkeypatch, tmp_path) -> None:
    _patch_turso(monkeypatch)
    yaml_path = tmp_path / "bot.yaml"
    yaml_path.write_text(
        "resilience:\n  retry_attempts: 5\n  cooldown_seconds: 120\n",
        encoding="utf-8",
    )
    config = load_config(yaml_path=yaml_path)
    assert config.resilience.retry_attempts == 5
    assert config.resilience.cooldown_seconds == 120.0
    # Omitted keys keep their defaults.
    assert config.resilience.failure_threshold == 5
    assert config.resilience.retry_base_delay == 0.5


def test_yaml_rulesets_merge_with_defaults(monkeypatch, tmp_path) -> None:
    _patch_turso(monkeypatch)
    yaml_path = tmp_path / "bot.yaml"
    yaml_path.write_text(
        """
rulesets:
  custom:
    entry:
      all:
        - expression: "rsi(close, 14) > 60"
""",
        encoding="utf-8",
    )
    config = load_config(yaml_path=yaml_path)
    assert set(config.rulesets) == {"swing_momentum", "custom"}
    assert config.rulesets["custom"].entry.all[0].expression == "rsi(close, 14) > 60"
    assert (
        config.rulesets["swing_momentum"]
        == config_module.DEFAULT_RULESETS["swing_momentum"]
    )


def test_yaml_ruleset_can_replace_default(monkeypatch, tmp_path) -> None:
    _patch_turso(monkeypatch)
    yaml_path = tmp_path / "bot.yaml"
    yaml_path.write_text(
        """
rulesets:
  swing_momentum:
    exit:
      any:
        - expression: "rsi(close, 14) < 30"
""",
        encoding="utf-8",
    )
    config = load_config(yaml_path=yaml_path)
    ruleset = config.rulesets["swing_momentum"]
    assert ruleset.exit.any[0].expression == "rsi(close, 14) < 30"
    assert ruleset.entry.all is None


def test_yaml_ignores_portfolio_and_telegram_sections(monkeypatch, tmp_path) -> None:
    _patch_turso(monkeypatch)
    monkeypatch.setenv("TELEGRAM_ALLOWED_CHAT_IDS", "111")
    yaml_path = tmp_path / "bot.yaml"
    yaml_path.write_text(
        """
telegram:
  allowed_chat_ids: [999]
portfolio:
  - symbol: TSLA
    market: us
    ruleset: swing_momentum
""",
        encoding="utf-8",
    )
    config = load_config(yaml_path=yaml_path)
    assert config.telegram.allowed_chat_ids == [111]
    assert [item.symbol for item in config.portfolio] == ["AAPL"]


def test_yaml_invalid_values_fail_fast(monkeypatch, tmp_path) -> None:
    _patch_turso(monkeypatch)
    yaml_path = tmp_path / "bot.yaml"
    yaml_path.write_text("alerts:\n  interval_minutes: 0\n", encoding="utf-8")
    with pytest.raises(Exception, match="interval_minutes"):
        load_config(yaml_path=yaml_path)


def test_yaml_bad_times_fail_fast(monkeypatch, tmp_path) -> None:
    _patch_turso(monkeypatch)
    yaml_path = tmp_path / "bot.yaml"
    yaml_path.write_text("scheduled_screener:\n  times: ['9am']\n", encoding="utf-8")
    with pytest.raises(Exception, match="HH:MM"):
        load_config(yaml_path=yaml_path)


def test_yaml_non_mapping_top_level_fails_fast(monkeypatch, tmp_path) -> None:
    _patch_turso(monkeypatch)
    yaml_path = tmp_path / "bot.yaml"
    yaml_path.write_text("- just\n- a\n- list\n", encoding="utf-8")
    with pytest.raises(ValueError, match="mapping"):
        load_config(yaml_path=yaml_path)


def test_yaml_non_mapping_section_fails_fast(monkeypatch, tmp_path) -> None:
    _patch_turso(monkeypatch)
    yaml_path = tmp_path / "bot.yaml"
    yaml_path.write_text("alerts: [1, 2]\n", encoding="utf-8")
    with pytest.raises(ValueError, match="mapping"):
        load_config(yaml_path=yaml_path)


def test_yaml_non_mapping_rulesets_fails_fast(monkeypatch, tmp_path) -> None:
    _patch_turso(monkeypatch)
    yaml_path = tmp_path / "bot.yaml"
    yaml_path.write_text("rulesets: nope\n", encoding="utf-8")
    with pytest.raises(ValueError, match="rulesets"):
        load_config(yaml_path=yaml_path)


def test_yaml_empty_file_keeps_defaults(monkeypatch, tmp_path) -> None:
    _patch_turso(monkeypatch)
    yaml_path = tmp_path / "bot.yaml"
    yaml_path.write_text("", encoding="utf-8")
    config = load_config(yaml_path=yaml_path)
    assert config.alerts == config_module.DEFAULT_ALERTS


def test_checked_in_example_matches_defaults() -> None:
    import yaml as yaml_module

    example = Path(__file__).resolve().parents[1] / "config" / "bot.yaml.example"
    raw = yaml_module.safe_load(example.read_text(encoding="utf-8"))
    assert raw["timezone"] == config_module.DEFAULT_TIMEZONE
    scheduled = ScheduledScreenerConfig.model_validate(raw["scheduled_screener"])
    assert scheduled == config_module.DEFAULT_SCHEDULED_SCREENER
    alerts = AlertsConfig.model_validate(raw["alerts"])
    assert alerts == config_module.DEFAULT_ALERTS
    paper = config_module.PaperConfig.model_validate(raw["paper"])
    assert paper == config_module.DEFAULT_PAPER
    resilience = config_module.ResilienceConfig.model_validate(raw["resilience"])
    assert resilience == config_module.DEFAULT_RESILIENCE
    rulesets = {
        name: config_module.Ruleset.model_validate(spec)
        for name, spec in raw["rulesets"].items()
    }
    assert rulesets == config_module.DEFAULT_RULESETS
    snapshot = config_module.TechnicalSnapshotConfig.model_validate(
        raw["technical_snapshot"]
    )
    assert snapshot == config_module.DEFAULT_TECHNICAL_SNAPSHOT


def test_scheduled_screener_default_working_directory_is_cwd() -> None:
    assert ScheduledScreenerConfig().working_directory == "."
