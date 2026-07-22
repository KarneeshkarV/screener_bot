from __future__ import annotations

from typing import Any, Literal, TypeVar

from pathlib import Path

import yaml
from dotenv import load_dotenv
from pydantic import BaseModel, Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from . import portfolio_store


Market = Literal["india", "us"]

# In-process screen kinds run directly against the ``screener`` library instead
# of shelling out to the CLI. ``None`` keeps the legacy subprocess+CSV path.
ScreenerKind = Literal["screen", "garp", "promoter_buys"]


class TelegramConfig(BaseModel):
    allowed_chat_ids: list[int] = Field(default_factory=list)
    # Optional chat that receives short error notes when a scheduled job fails.
    admin_chat_id: int | None = None


class PortfolioItem(BaseModel):
    symbol: str
    market: Market
    avg_price: float | None = None
    stop_loss: float | None = None
    ruleset: str

    @field_validator("symbol", "ruleset")
    @classmethod
    def non_empty(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("must not be empty")
        return value


class RuleExpression(BaseModel):
    expression: str


class RuleGroup(BaseModel):
    all: list[RuleExpression] | None = None
    any: list[RuleExpression] | None = None


class Ruleset(BaseModel):
    entry: RuleGroup = Field(default_factory=RuleGroup)
    exit: RuleGroup = Field(default_factory=RuleGroup)


class SnapshotExpression(BaseModel):
    label: str
    expression: str


class TechnicalSnapshotConfig(BaseModel):
    expressions: list[SnapshotExpression] = Field(default_factory=list)


class ScreenerCommandConfig(BaseModel):
    label: str
    # When ``kind`` is set the screen runs in-process via the screener library
    # and ``command`` is ignored; otherwise ``command`` is executed as a
    # subprocess and its CSV stdout parsed (legacy fallback path).
    command: list[str] = Field(default_factory=list)
    kind: ScreenerKind | None = None
    market: Market | None = None
    # ``screen`` criteria (e.g. ["ema"]); ignored by other kinds.
    criteria: list[str] = Field(default_factory=list)
    limit: int = 30
    # ``garp``/``promoter_buys`` universe size fetched before enrichment.
    universe_size: int = 200
    workers: int = 8
    cache_ttl: str = "15m"
    # ``promoter_buys`` tuning.
    min_change_pct: float = 0.0
    min_yf_net_pct: float | None = None
    require_both: bool = False
    min_market_cap: float | None = None

    @field_validator("label")
    @classmethod
    def label_not_empty(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("must not be empty")
        return value

    @field_validator("limit", "universe_size", "workers")
    @classmethod
    def positive_counts(cls, value: int) -> int:
        if value <= 0:
            raise ValueError("must be positive")
        return value

    @model_validator(mode="after")
    def _validate_spec(self) -> ScreenerCommandConfig:
        if self.kind is None:
            if not self.command:
                raise ValueError(
                    "command must contain at least one argument when kind is unset"
                )
        elif self.market is None:
            raise ValueError("market is required when kind is set")
        return self


class ScheduledScreenerConfig(BaseModel):
    enabled: bool = False
    times: list[str] = Field(default_factory=list)
    working_directory: str = "."
    chat_ids: list[int] = Field(default_factory=list)
    timeout_seconds: int = 300
    commands: list[ScreenerCommandConfig] = Field(default_factory=list)

    @field_validator("times")
    @classmethod
    def valid_times(cls, value: list[str]) -> list[str]:
        for item in value:
            parts = item.split(":")
            if len(parts) != 2:
                raise ValueError("times must use HH:MM format")
            hour, minute = (int(part) for part in parts)
            if not 0 <= hour <= 23 or not 0 <= minute <= 59:
                raise ValueError("times must use HH:MM format")
        return value

    @field_validator("timeout_seconds")
    @classmethod
    def positive_timeout(cls, value: int) -> int:
        if value <= 0:
            raise ValueError("must be positive")
        return value


class AlertsConfig(BaseModel):
    enabled: bool = True
    interval_minutes: int = 60
    near_high_pct: float = 15.0
    near_stop_pct: float = 3.0
    volume_spike_multiple: float = 2.0
    volume_z_threshold: float = 2.0
    chat_ids: list[int] = Field(default_factory=list)

    @field_validator("interval_minutes")
    @classmethod
    def positive_interval(cls, value: int) -> int:
        if value <= 0:
            raise ValueError("must be positive")
        return value

    @field_validator("near_high_pct", "near_stop_pct")
    @classmethod
    def valid_near_pct(cls, value: float) -> float:
        if not 0 < value < 100:
            raise ValueError("must be between 0 and 100")
        return value

    @field_validator("volume_spike_multiple", "volume_z_threshold")
    @classmethod
    def positive_multiple(cls, value: float) -> float:
        if value <= 0:
            raise ValueError("must be positive")
        return value


class PaperPortfolioConfig(BaseModel):
    """Configuration for a single named paper portfolio."""

    enabled: bool = True
    market: Market = "india"
    strategy: str = "rs_breakout"
    initial_capital: float = 1_000_000
    slots: int = 5
    stop_loss_pct: float | None = None
    take_profit_pct: float | None = None
    trailing_stop_pct: float | None = None
    slippage_bps: float = 10
    # Per-side transaction charges in bps (brokerage/STT/exchange/stamp), applied on top of slippage.
    charges_bps: float = 0.0
    tickers: str | None = None

    @field_validator("strategy")
    @classmethod
    def strategy_not_empty(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("must not be empty")
        return value

    @field_validator("slots")
    @classmethod
    def positive_slots(cls, value: int) -> int:
        if value <= 0:
            raise ValueError("must be positive")
        return value


class PaperTradingConfig(BaseModel):
    """Top-level paper trading configuration."""

    portfolios: dict[str, PaperPortfolioConfig] = Field(default_factory=dict)


class ResilienceConfig(BaseModel):
    """Retry + circuit-breaker knobs for the yfinance price fetch path.

    Transient failures retry with exponential backoff; once ``failure_threshold``
    consecutive failures trip the breaker, fetches fail fast (returning a data
    gap, never a signal) until ``cooldown_seconds`` elapses.
    """

    retry_attempts: int = Field(default=3, ge=1)
    retry_base_delay: float = Field(default=0.5, ge=0.0)
    retry_max_delay: float = Field(default=8.0, ge=0.0)
    failure_threshold: int = Field(default=5, ge=1)
    cooldown_seconds: float = Field(default=60.0, ge=0.0)


class PaperConfig(BaseModel):
    """Runtime controls for paper-trading entry decisions."""

    engine: Literal["legacy", "execution_trade"] = "legacy"
    regime_gate: bool = True
    blocked_regimes: list[str] = Field(default_factory=lambda: ["bear"])

    @field_validator("blocked_regimes")
    @classmethod
    def valid_regimes(cls, value: list[str]) -> list[str]:
        allowed = {"bull", "pullback", "bear", "unknown"}
        normalized = [item.strip().lower() for item in value]
        if any(item not in allowed for item in normalized):
            raise ValueError("blocked_regimes must contain valid trend regimes")
        return normalized


class BotConfig(BaseModel):
    timezone: str = "Asia/Kolkata"
    telegram: TelegramConfig
    portfolio: list[PortfolioItem]
    rulesets: dict[str, Ruleset]
    technical_snapshot: TechnicalSnapshotConfig = Field(
        default_factory=TechnicalSnapshotConfig
    )
    scheduled_screener: ScheduledScreenerConfig = Field(
        default_factory=ScheduledScreenerConfig
    )
    alerts: AlertsConfig = Field(default_factory=AlertsConfig)
    paper: PaperConfig = Field(default_factory=PaperConfig)
    paper_trading: PaperTradingConfig = Field(default_factory=PaperTradingConfig)
    resilience: ResilienceConfig = Field(default_factory=ResilienceConfig)

    @field_validator("portfolio")
    @classmethod
    def portfolio_not_empty(cls, value: list[PortfolioItem]) -> list[PortfolioItem]:
        if not value:
            raise ValueError("portfolio must contain at least one item")
        return value


class EnvSettings(BaseSettings):
    telegram_bot_token: str | None = None
    telegram_allowed_chat_ids: str = ""
    telegram_admin_chat_id: int | None = None
    turso_database_url: str | None = None
    turso_auth_token: str | None = None
    log_level: str = "INFO"

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    def chat_ids(self) -> list[int]:
        return [
            int(part)
            for part in (
                chunk.strip() for chunk in self.telegram_allowed_chat_ids.split(",")
            )
            if part
        ]


DEFAULT_TIMEZONE = "Asia/Kolkata"

DEFAULT_SCHEDULED_SCREENER = ScheduledScreenerConfig(
    enabled=True,
    times=["16:00", "02:30"],
    working_directory=".",
    timeout_seconds=300,
    commands=[
        ScreenerCommandConfig(
            label="India EMA",
            kind="screen",
            market="india",
            criteria=["ema"],
            limit=30,
        ),
        ScreenerCommandConfig(
            label="US EMA",
            kind="screen",
            market="us",
            criteria=["ema"],
            limit=30,
        ),
        ScreenerCommandConfig(
            label="India GARP",
            kind="garp",
            market="india",
            limit=30,
            universe_size=200,
            workers=8,
        ),
        ScreenerCommandConfig(
            label="US GARP",
            kind="garp",
            market="us",
            limit=30,
            universe_size=200,
            workers=8,
        ),
        ScreenerCommandConfig(
            label="India Promoter Holding Change",
            kind="promoter_buys",
            market="india",
            limit=30,
            universe_size=200,
            workers=10,
            min_change_pct=0.0,
        ),
        ScreenerCommandConfig(
            label="US Insider Holding Change",
            kind="promoter_buys",
            market="us",
            limit=30,
            universe_size=200,
            workers=10,
        ),
    ],
)

DEFAULT_ALERTS = AlertsConfig(
    enabled=True,
    interval_minutes=60,
    near_high_pct=15.0,
    near_stop_pct=3.0,
    volume_spike_multiple=2.0,
    volume_z_threshold=2.0,
)

DEFAULT_PAPER = PaperConfig()

DEFAULT_RESILIENCE = ResilienceConfig()

DEFAULT_RULESETS: dict[str, Ruleset] = {
    "swing_momentum": Ruleset(
        entry=RuleGroup(
            all=[
                RuleExpression(expression="rsi(close, 14) > 55"),
                RuleExpression(expression="close > ema(close, 20)"),
            ]
        ),
        exit=RuleGroup(
            any=[
                RuleExpression(expression="rsi(close, 14) < 45"),
                RuleExpression(expression="close < ema(close, 20)"),
            ]
        ),
    ),
}

DEFAULT_TECHNICAL_SNAPSHOT = TechnicalSnapshotConfig(
    expressions=[
        SnapshotExpression(label="RSI 14", expression="rsi(close, 14)"),
        SnapshotExpression(label="Above EMA20", expression="close > ema(close, 20)"),
        SnapshotExpression(label="Above EMA50", expression="close > ema(close, 50)"),
    ]
)


def _fetch_portfolio_items() -> list[PortfolioItem]:
    client = portfolio_store.connect()
    if client is None:
        raise RuntimeError(
            "Turso is not configured. Set TURSO_DATABASE_URL and TURSO_AUTH_TOKEN."
        )
    try:
        rows = portfolio_store.fetch_portfolio(client)
    finally:
        client.close()
    return [PortfolioItem.model_validate(row) for row in rows]


def load_paper_trading_config(
    yaml_path: Path = Path("config/paper_trading.yaml"),
) -> PaperTradingConfig:
    """Load paper trading portfolio definitions from YAML."""
    if not yaml_path.exists():
        return PaperTradingConfig()
    raw = yaml.safe_load(yaml_path.read_text(encoding="utf-8")) or {}
    portfolios_raw = raw.get("portfolios") or {}
    portfolios = {
        name: PaperPortfolioConfig.model_validate(cfg)
        for name, cfg in portfolios_raw.items()
    }
    return PaperTradingConfig(portfolios=portfolios)


_ModelT = TypeVar("_ModelT", bound=BaseModel)


def _load_bot_yaml(yaml_path: Path) -> dict[str, Any]:
    """Read optional YAML overrides; absence yields no overrides.

    A malformed file (non-mapping top level, invalid YAML) raises so startup
    fails fast rather than silently running with the wrong configuration.
    """
    if not yaml_path.exists():
        return {}
    raw = yaml.safe_load(yaml_path.read_text(encoding="utf-8")) or {}
    if not isinstance(raw, dict):
        raise ValueError(f"{yaml_path} must contain a mapping at the top level")
    return raw


def _merge_model(default: _ModelT, override: object) -> _ModelT:
    """Overlay YAML values onto a default model; omitted keys keep defaults."""
    if not override:
        return default
    if not isinstance(override, dict):
        raise ValueError(f"expected a mapping, got {type(override).__name__}")
    data = default.model_dump()
    data.update(override)
    return type(default).model_validate(data)


def _merge_rulesets(override: object) -> dict[str, Ruleset]:
    merged = dict(DEFAULT_RULESETS)
    if not override:
        return merged
    if not isinstance(override, dict):
        raise ValueError(f"rulesets must be a mapping, got {type(override).__name__}")
    for name, raw in override.items():
        merged[str(name)] = Ruleset.model_validate(raw)
    return merged


def load_config(
    settings: EnvSettings | None = None,
    yaml_path: Path = Path("config/bot.yaml"),
) -> BotConfig:
    load_dotenv()
    settings = settings or load_settings()
    portfolio = _fetch_portfolio_items()
    paper_trading = load_paper_trading_config()
    overrides = _load_bot_yaml(yaml_path)
    return BotConfig(
        timezone=overrides.get("timezone") or DEFAULT_TIMEZONE,
        telegram=TelegramConfig(
            allowed_chat_ids=settings.chat_ids(),
            admin_chat_id=settings.telegram_admin_chat_id,
        ),
        portfolio=portfolio,
        rulesets=_merge_rulesets(overrides.get("rulesets")),
        technical_snapshot=_merge_model(
            DEFAULT_TECHNICAL_SNAPSHOT, overrides.get("technical_snapshot")
        ),
        scheduled_screener=_merge_model(
            DEFAULT_SCHEDULED_SCREENER, overrides.get("scheduled_screener")
        ),
        alerts=_merge_model(DEFAULT_ALERTS, overrides.get("alerts")),
        paper=_merge_model(DEFAULT_PAPER, overrides.get("paper")),
        paper_trading=paper_trading,
        resilience=_merge_model(DEFAULT_RESILIENCE, overrides.get("resilience")),
    )


def load_settings() -> EnvSettings:
    load_dotenv()
    return EnvSettings()
