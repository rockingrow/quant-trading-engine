"""Process configuration, read once from the environment / ``.env``.

Every service imports :data:`settings`. Nested blocks use their own env
prefixes (``QTE_NATS__URL``, ``ALGO_BROKER__TOKEN``, …) so a section can be
overridden wholesale in compose without touching the rest.
"""

from __future__ import annotations

import logging
import re
from functools import cache, lru_cache
from pathlib import Path
from typing import Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from dotenv import load_dotenv
from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import URL

from qte_shared.market_data_plan import MarketDataPlan, SymbolFeed
from qte_shared.state_scope import ExecutionMode, StateScope
from qte_shared.symbols import build_specs
from qte_shared.timeframes import normalize_timeframe


def _find_repo_root() -> Path:
    """Walk up from this file until the workspace root is found.

    Counting parent directories (``parents[2]``) works right up until a package
    moves — and then it does not fail, it silently resolves ``.env``,
    ``__strategies__/`` and ``data/`` one level off and the engine looks for
    everything in the wrong place. So the root is *identified* rather than
    counted: it is the ancestor whose ``pyproject.toml`` carries the
    ``[tool.qte]`` marker table, which exists for no other purpose.

    Falls back to the package's grandparent for an installed (non-editable)
    copy, where there is no manifest above it and these defaults are expected
    to be overridden by environment variables anyway.
    """
    here = Path(__file__).resolve()
    for candidate in here.parents:
        manifest = candidate / "pyproject.toml"
        if manifest.is_file() and "[tool.qte]" in manifest.read_text(encoding="utf-8"):
            return candidate
    return here.parents[2]


REPO_ROOT = _find_repo_root()

# Load the workspace ``.env`` into ``os.environ`` once, at import. Every nested
# ``BaseSettings`` block reads from the process environment, so this is what
# makes ``QTE_NATS__URL=…`` in ``.env`` take effect for ``NatsSettings`` and its
# siblings — pydantic-settings only wires ``env_file`` into the class that
# declares it, not into ``Field(default_factory=NatsSettings)`` children.
# ``override=False`` keeps shell exports winning, so a targeted
# ``QTE_POSTGRES__DSN=… make db-upgrade`` still overrides the file.
load_dotenv(REPO_ROOT / ".env", override=False)

#: The version stamped into every backtest report's ``schema_version``. A
#: constant rather than a ``Settings`` field on purpose: it describes the shape
#: this code writes, so an environment variable must not be able to change it.
#: Bump the major part when a consumer that understood the old shape would
#: misread the new one.
#:
#: 1.0 — ``market.rows`` carries epoch-second integers in ``t`` where 1.x
#: carried ISO strings, and the rows are now the run's own bars rather than a
#: fixed-count downsampling of them. A reader that fed ``t`` to a date parser
#: would get a number it cannot parse, which is what a major bump is for.
#:
#: Three sets of keys have been added since, and neither bumped this constant,
#: because all are purely additive — every 1.0 key is still there with the
#: same meaning, so a reader written against 1.0 is still correct:
#:
#: * the ``costs`` block also states ``profile``, ``profile_file`` and
#:   ``sources``: which cost profile priced the fills, and which layer supplied
#:   each number (:mod:`qte_backtest.costs`);
#: * every trade states the ``risk_percent`` it was sized at, and the ``run``
#:   block says whether the pair sized per entry (``dynamic_risk``) and under
#:   which ceiling (``max_risk_percent``). ``run.risk_percent`` keeps its
#:   meaning as the pair's base risk;
#: * the ``run`` block states the ``risk_level`` every entry was traded at, or
#:   ``null`` for the pair's default.
#:
#: So a consumer must read this as a floor, not an inventory: a key it does not
#: know may be present, and a key it needs may be absent on an older report.
#: Test against the constant rather than a literal, so a bump stays a one-line
#: change here.
REPORT_SCHEMA_VERSION = "1.0"


class NatsSettings(BaseSettings):
    """QTE's own internal event bus (candles, ticks, engine control).

    ``url`` is the host-side address (the published port on ``localhost``);
    the compose containers override it with the ``nats`` service name. Remote
    clients — the MT5 ingester — reach the same server through this host's
    address, or through the tailnet when ``TAILSCALE_ENABLED`` is on.

    ``token`` has no usable default. Because the port is reachable from
    another machine either way, ``NatsBus.connect`` refuses to dial without
    one — see ``qte_shared.bus.nats_bus``.
    """

    model_config = SettingsConfigDict(env_prefix="QTE_NATS__", extra="ignore")

    url: str = "nats://localhost:4222"
    #: Blank: ``token`` is the one every client of the bus shares. ``qte``: the
    #: server runs one login per role (``config/nats-roles.conf``) and ``token``
    #: is this login's password.
    user: str = ""
    token: str = ""
    subject_prefix: str = "QTE"
    connect_timeout: float = 5.0
    max_reconnect_attempts: int = -1
    reconnect_time_wait: float = 2.0
    #: How long ``NatsBus.close`` lets nats-py drain subscriptions before it
    #: gives up and closes the socket. nats-py defaults to 30s, which turns a
    #: subscription that will not drain — a pull consumer with a fetch in
    #: flight — into half a minute of hang on every reconnect.
    drain_timeout: float = 5.0


class BrokerSettings(BaseSettings):
    """How signals reach ``algo-trading-broker``.

    ``transport="nats"`` publishes the webhook envelope straight onto the
    broker's JetStream ``SIGNALS.<strategy>`` subject — the same buffer its own
    HTTP endpoint writes to, minus the HTTP hop. ``transport="http"`` POSTs to
    ``/secret/webhook`` instead, which is the path that also verifies ``token``.

    ``nats_url`` defaults to empty meaning "reuse the internal QTE NATS URL",
    which is the right answer when QTE and the broker share one NATS cluster.
    """

    model_config = SettingsConfigDict(env_prefix="ALGO_BROKER__", extra="ignore")

    transport: Literal["nats", "http"] = "nats"
    nats_url: str = ""
    #: Blank: ``nats_token`` is the token every client of the broker shares.
    #: Set (to ``engine``, when the broker runs one login per role):
    #: ``nats_token`` is that login's password.
    nats_user: str = ""
    nats_token: str = ""
    http_url: str = "http://localhost:8080"
    token: str = ""
    stream: str = "SIGNALS"
    subject_prefix: str = "SIGNALS"
    #: Namespace for the end-to-end drill — see
    #: :mod:`qte_strategy_engine.demo_signal`. The broker subscribes to it on
    #: core NATS and answers with a Telegram notification only; nothing
    #: published here can reach a trading worker.
    demo_subject_prefix: str = "SIGNALS_DEMO"
    #: Namespace for position charts — see
    #: :mod:`qte_strategy_engine.chart_notify`. Core NATS, outside the
    #: ``SIGNALS`` stream: an image commands nothing, and the broker attaches
    #: it to the cycle's broadcast message.
    chart_subject_prefix: str = "CHARTS"
    publish_timeout: float = 5.0
    # Shadow mode is the safety catch from phase 6: the runner does everything
    # it would do live — build the signal, log it, audit it — but stops short of
    # handing it to the broker.
    shadow_mode: bool = True
    #: Deployment safety override; persisted or broadcast controls cannot disable it.
    force_shadow_mode: bool = False


class AccountSettings(BaseSettings):
    """The account every driver sizes against, and what trading it costs.

    One capital figure for the whole engine rather than one per driver. A
    backtest that starts from a different balance than the runner sizes against
    is measuring a strategy nobody is going to trade, and the divergence is
    invisible in the report — both runs look internally consistent.

    ``risk_percent`` is only the *fallback*: what a pair risks is normally
    stated per (symbol, strategy) in ``config/strategies_mapping.toml``, and
    that value wins. This one covers the pair that declares none.

    ``commission_per_unit``, ``spread`` and ``slippage`` are backtest costs —
    live, the broker charges and fills its own — but they belong to the
    account rather than to a run, which is why they sit here and only default
    the CLI flags. ``spread``/``slippage`` are per-symbol in reality (0.30 on
    gold, ~2.0 on BTCUSDT), so the three of them are the *last* layer: state
    them per symbol in :attr:`costs_file` instead, where a profile also says
    which account type they describe.
    """

    model_config = SettingsConfigDict(env_prefix="QTE_ACCOUNT__", extra="ignore")

    #: Starting balance. Position size is a share of *this*, not of the equity
    #: as it moves — see :mod:`qte_shared.strategies.sizing`.
    capital: float = 1000.0
    #: Percent of :attr:`capital` put at risk on one entry when the mapping
    #: table names no ``risk_percent`` for the pair.
    risk_percent: float = 1.0
    #: Hard ceiling on the ``risk_percent`` any one entry is sized at, on every
    #: pair. ``0`` means no account ceiling, and is the default. A pair that
    #: sizes per entry (``dynamic_risk``) also has a ceiling of its own; the
    #: lower of the two wins — see :mod:`qte_shared.strategies.sizing`.
    max_risk_percent: float = Field(default=0.0, ge=0, allow_inf_nan=False)
    #: Charged per unit on entry and on every partial exit, each side.
    commission_per_unit: float = 0.0
    #: Full bid/ask distance in price units; each side of a fill pays half.
    spread: float = 0.0
    #: Added on top of half the spread, on both entry and exit fills.
    slippage: float = 0.0
    #: Per-symbol cost profiles the backtest prices fills at — see
    #: :mod:`qte_backtest.costs`. Git-ignored, with a tracked template beside
    #: it. No file means the three numbers above price every symbol, which is
    #: only ever right for a one-symbol engine.
    costs_file: Path = REPO_ROOT / "config" / "costs.toml"
    #: The profile a run that passes no ``--cost-profile`` is priced at. Empty
    #: takes ``default_profile`` from the file itself.
    cost_profile: str = ""
    #: Units per contract/lot. Scales both P&L and commission.
    contract_size: float = 1.0
    #: Hard ceiling on a sized entry. ``0`` means uncapped.
    max_quantity: float = 0.0
    #: Decimals a sized quantity is rounded to before it reaches the wire.
    quantity_precision: int = 4
    #: How many positions the broker account holds at once, counted across
    #: every strategy and symbol together. ``0`` means uncapped, and is the
    #: default: an engine that has not been told its account's limit must not
    #: invent one. Above zero, the runner refuses an entry that would exceed it
    #: — see :meth:`qte_strategy_engine.runner.StrategyRunner.emit`.
    #:
    #: **This is the engine's copy of a number it cannot read.** The limit is
    #: enforced downstream, by the worker that places the orders, and the
    #: engine has no channel to the account: an entry refused there is simply
    #: never placed, nothing comes back, and the engine goes on managing a
    #: cycle the account does not hold. Set this to whatever the account
    #: actually enforces, and change the two together.
    max_open_positions: int = Field(default=0, ge=0)


class RedisSettings(BaseSettings):
    """Hot state: last tick, in-flight candles, per-strategy position state."""

    model_config = SettingsConfigDict(env_prefix="QTE_REDIS__", extra="ignore")

    url: str = "redis://localhost:6379/0"
    key_prefix: str = "qte"
    candle_history: int = 500
    ttl_seconds: int = 0
    # A pooled connection the container network dropped is indistinguishable
    # from an idle one until something reads from it. Without a keepalive and a
    # periodic PING the next command blocks for the whole read deadline before
    # the client gives up and reconnects, which surfaces as a TimeoutError on a
    # server answering in under a millisecond.
    # The deadline is a last resort, not the detector: the keepalive above and
    # the health check below are what notice a dead connection. So it has to
    # clear the slowest legitimate command — the multi-key Lua in
    # :mod:`qte_shared.cache.redis_state`, staging or merging against a history
    # of ``candle_history`` entries while the server is rewriting its AOF —
    # because a deadline that cuts one of those turns a slow write into a lost
    # one, and ingestion has no retry loop to cover it.
    socket_timeout: float = 15.0
    socket_connect_timeout: float = 5.0
    health_check_interval: float = 30.0
    # RESP3 buys this codebase nothing — no client-side caching, no pub/sub push
    # handler — and redis-py 8 pairs it with maintenance notifications, a Redis
    # Enterprise feature the OSS server rejects with "unknown subcommand
    # MAINT_NOTIFICATIONS". Staying on RESP2 keeps the simpler parser.
    resp_protocol: int = 2


class PostgresSettings(BaseSettings):
    """Audit trail. Plain PostgreSQL, JSONB rows, never on the hot path."""

    model_config = SettingsConfigDict(env_prefix="QTE_POSTGRES__", extra="ignore")

    dsn: str = Field(default="postgresql+asyncpg://qte:qte@localhost:5432/qte_audit", repr=False)
    #: Compose supplies components when DSN is empty; URL.create escapes credentials.
    hostname: str = "localhost"
    port_number: int = Field(default=5432, ge=1, le=65535)
    username: str = "qte"
    password: str = Field(default="qte", repr=False)
    database: str = "qte_audit"
    pool_size: int = 5
    max_overflow: int = 5
    echo: bool = False
    enabled: bool = True

    @model_validator(mode="after")
    def _resolve_database_url(self) -> PostgresSettings:
        if not self.dsn:
            self.dsn = URL.create(
                "postgresql+asyncpg",
                username=self.username,
                password=self.password,
                host=self.hostname,
                port=self.port_number,
                database=self.database,
            ).render_as_string(hide_password=False)
        return self


class MarketStreamSettings(BaseSettings):
    """Feed configuration shared by ingestion and its consumers."""

    model_config = SettingsConfigDict(env_prefix="QTE_INGESTION__", extra="ignore")

    #: Markets for symbols absent from the plan; planned markets retain precedence.
    market_overrides: dict[str, str] = Field(default_factory=dict)
    #: Required when any runner strategy consumes ticks. Configure both services alike.
    publish_ticks: bool = False


class MarketDataSettings(BaseSettings):
    """Which market data vendor the process uses, and where its plan is.

    Only the *choice* lives here. A vendor's own endpoints sit with its
    provider (:mod:`qte_shared.providers.tiingo`) and its key comes from one
    generic ``QTE_DATA_PROVIDER_API_KEY``, so adding a second vendor never
    edits this file — see :mod:`qte_shared.interfaces.market_data`.
    """

    model_config = SettingsConfigDict(env_prefix="QTE_MARKET_DATA__", extra="ignore")

    #: One provider, or several separated by commas (``mt5,binance``). Each one
    #: feeds the symbols its own plan lists; see :attr:`providers`.
    provider: str = "tiingo"
    #: What the provider is asked to feed: symbols, timeframes and its own
    #: knobs (:mod:`qte_shared.market_data_plan`). Empty means the conventional path
    #: for whichever provider is on, so switching vendor switches plan with it.
    #: Only valid with a single provider: one file cannot be every vendor's plan.
    config_file: Path | None = None

    @model_validator(mode="after")
    def _one_plan_file_needs_one_provider(self) -> MarketDataSettings:
        providers = self.providers
        if self.config_file is not None and len(providers) > 1:
            raise ValueError(
                "QTE_MARKET_DATA__CONFIG_FILE names one plan, but QTE_MARKET_DATA__PROVIDER "
                f"lists {len(providers)} providers; each reads "
                "config/data_providers/<provider>.toml instead"
            )
        return self

    @property
    def providers(self) -> tuple[str, ...]:
        """The configured providers, normalised, deduplicated, in the order given.

        A name may not contain ``-``: :attr:`provider_key` joins the names with
        it, and the key has to split back into exactly the same list.
        """
        names = tuple(
            dict.fromkeys(name.strip().lower() for name in self.provider.split(",") if name.strip())
        )
        if not names:
            raise ValueError("QTE_MARKET_DATA__PROVIDER names no provider")
        for name in names:
            if not _PROVIDER_NAME.fullmatch(name):
                raise ValueError(
                    f"Market data provider name {name!r} must be lowercase letters, digits "
                    "or underscores; separate several providers with commas"
                )
        return names

    @property
    def provider_key(self) -> str:
        """The providers as one state-identity component: sorted, joined by ``-``.

        Sorted so that ``mt5,binance`` and ``binance,mt5`` select the same state.
        A single provider is its own key, which keeps existing state in place.
        """
        return "-".join(sorted(self.providers))

    def plan_file_for(self, provider_name: str) -> Path:
        """The plan *provider_name* reads. Named after it, unless overridden."""
        return self.config_file or REPO_ROOT / "config" / "data_providers" / f"{provider_name}.toml"

    @property
    def plan_files(self) -> dict[str, Path]:
        """Each configured provider's plan file."""
        return {name: self.plan_file_for(name) for name in self.providers}


#: What a single provider name may be. No ``-``: see
#: :attr:`MarketDataSettings.providers`.
_PROVIDER_NAME = re.compile(r"[a-z0-9_]+")


#: Resolved once, before :class:`Settings` is built: :class:`EngineSettings`
#: takes its defaults from the plan, so the plan has to be readable first.
market_data_settings = MarketDataSettings()


@cache
def provider_market_data_plan(provider_name: str) -> MarketDataPlan:
    """One provider's own plan, parsed once per process — its ``[provider]`` table included."""
    return MarketDataPlan.load(market_data_settings.plan_file_for(provider_name))


@lru_cache(maxsize=1)
def market_data_plan() -> MarketDataPlan:
    """Every configured provider's plan, merged, parsed once per process.

    Cached because it is read on every settings construction and its file does
    not change under a running service; a test that writes a plan calls
    ``market_data_plan.cache_clear()`` and ``provider_market_data_plan.cache_clear()``.
    """
    return MarketDataPlan.merge(
        {name: provider_market_data_plan(name) for name in market_data_settings.providers}
    )


class EngineSettings(BaseSettings):
    """What the running engine trades and how much history it keeps warm.

    ``symbols`` and ``timeframes`` are the market-data plan's, not this block's:
    ``config/data_providers/<provider>.toml`` states them per symbol, and these read whatever
    it says. The environment variables still exist and still win — a
    ``default_factory`` only runs when the variable is unset — so a one-off
    ``QTE_ENGINE__SYMBOLS='["EURUSD"]' make backtest`` overrides the file
    without editing it. With no plan on disk the defaults below apply, which is
    what a simulator dev stack runs on.

    ``signal_timeframe`` is *not* in the plan — it is one value for the whole
    engine, not a per-symbol one. It has to be a bar some symbol is resampled
    to, or the runner subscribes to a candle subject that never fires; the
    validator below refuses that outright rather than let it start quiet.

    ``weekend_flat_timezone`` is in this block and not in ``QTE_RUNNER__`` for
    the same reason: the live runner and the backtest replay both have to read a
    strategy's declared weekend window in the same zone, or a backtest stops
    predicting what the runner trades.
    """

    model_config = SettingsConfigDict(env_prefix="QTE_ENGINE__", extra="ignore")

    symbols: list[str] = Field(
        default_factory=lambda: market_data_plan().symbols if market_data_plan() else ["XAUUSD"]
    )
    timeframes: list[str] = Field(
        default_factory=lambda: market_data_plan().timeframes if market_data_plan() else ["M15"]
    )
    signal_timeframe: str = "M15"
    warmup_candles: int = 300
    strategies_dir: Path = REPO_ROOT / "__strategies__"
    #: Symbol → strategies table. Git-ignored, with a tracked template beside
    #: it; see :mod:`qte_shared.strategies.mapping`. Absent means every
    #: strategy keeps the symbols it declares on itself.
    mapping_file: Path = REPO_ROOT / "config" / "strategies_mapping.toml"
    #: Root of the history tree. Nothing is written here directly: each
    #: source owns a subdirectory (``tiingo/`` for a provider download,
    #: ``mt5/`` for a CSV import) so a file's path names its origin.
    parquet_dir: Path = REPO_ROOT / "data" / "parquet"
    reports_dir: Path = REPO_ROOT / "data" / "reports"
    #: Where the dated audit write-ups live. Nothing writes here by itself —
    #: an audit is written by hand — but a strategy's concept document links
    #: the newest one that names it; see :mod:`qte_backtest.doc_reference`.
    audits_dir: Path = REPO_ROOT / "data" / "audits"
    #: The zone a strategy's declared weekend-flat window is read in — see
    #: :mod:`qte_shared.strategies.strategy_settings`. An IANA name; ``UTC``
    #: takes the declared times literally, which is what the mounted strategies
    #: state them in. The strategy owns *when* its market shuts, the operator
    #: owns *whose clock* that is.
    weekend_flat_timezone: str = "UTC"

    @property
    def market_zone(self) -> ZoneInfo:
        """:attr:`weekend_flat_timezone` as a tzinfo, validated on construction."""
        return ZoneInfo(self.weekend_flat_timezone)

    def resolve_subscriptions(
        self, market_plan: MarketDataPlan, market_overrides: dict[str, str]
    ) -> list[SymbolFeed]:
        """Apply explicit symbol/timeframe overrides without flattening plan defaults."""
        symbols = (
            self.symbols
            if "symbols" in self.model_fields_set or not market_plan
            else market_plan.symbols
        )
        timeframes = tuple(dict.fromkeys(normalize_timeframe(label) for label in self.timeframes))
        markets = {symbol.upper(): market for symbol, market in market_overrides.items()}
        markets.update(
            {symbol_feed.symbol: symbol_feed.market for symbol_feed in market_plan.feeds}
        )
        providers = get_settings().market_data.providers
        subscriptions = []
        for symbol in dict.fromkeys(symbol.upper() for symbol in symbols):
            planned_feed = market_plan.feed_for(symbol)
            resolved_frames = (
                planned_feed.timeframes
                if planned_feed is not None and "timeframes" not in self.model_fields_set
                else timeframes
            )
            if not resolved_frames:
                raise ValueError(f"No resampled timeframes configured for {symbol}")
            specification = build_specs([symbol], markets)[0]
            subscriptions.append(
                SymbolFeed(
                    symbol=symbol,
                    market=specification.market,
                    timeframes=resolved_frames,
                    provider=_feeding_provider(symbol, planned_feed, providers),
                )
            )
        return subscriptions

    @model_validator(mode="after")
    def _signal_timeframe_is_resampled(self) -> EngineSettings:
        """The signal bar must be one the feed actually produces.

        ``QTE_ENGINE__SIGNAL_TIMEFRAME`` naming a bar no symbol is resampled to
        is not a runtime error anywhere — the runner just subscribes to
        ``QTE.candle.closed.<symbol>.<bar>`` and waits forever. Catch it here,
        where both values are resolved, instead.
        """
        try:
            signal = normalize_timeframe(self.signal_timeframe)
            resampled = {normalize_timeframe(label) for label in self.timeframes}
        except ValueError as exc:
            raise ValueError(f"QTE_ENGINE__ timeframe is not a valid label: {exc}") from exc
        if self.symbols and signal not in resampled:
            raise ValueError(
                f"QTE_ENGINE__SIGNAL_TIMEFRAME={self.signal_timeframe!r} is not one of the "
                f"resampled timeframes {sorted(resampled)} — nothing would ever close for it"
            )
        return self

    @model_validator(mode="after")
    def _weekend_flat_timezone_exists(self) -> EngineSettings:
        """Refuse an unknown zone name here, not on the first Friday.

        Left unchecked, a typo would raise inside the runner's candle handler
        every bar once a strategy declaring a weekend window was mounted — or,
        worse, be caught by the handler's own guard and simply never flatten.
        """
        try:
            ZoneInfo(self.weekend_flat_timezone)
        except (ZoneInfoNotFoundError, ValueError) as exc:
            raise ValueError(
                f"QTE_ENGINE__WEEKEND_FLAT_TIMEZONE={self.weekend_flat_timezone!r} is not an "
                f"IANA timezone name ({exc}) — 'UTC' or, for example, 'Europe/Nicosia'"
            ) from exc
        return self


class TelegramSettings(BaseSettings):
    """Telegram notifications (prefix ``QTE_TELEGRAM__``).

    Three independent uses, one bot: the position-lifecycle message the runner
    edits per trade cycle, the forwarded ERROR logs, and the service start/stop
    announcements both long-running services send.

    Mirrors the chat-id handling of ``algo-trading-broker``'s
    ``notification_service``: each audience is a comma-separated list, so one
    audience can fan out to several groups, and an entry of the form
    ``<chat id>_<topic id>`` addresses a topic inside a supergroup.

    An audience with no chat id is simply not delivered to — that is the
    documented way to run broadcast-only or private-only. Both empty (or no
    token) makes the whole notifier a no-op, which is what a deployment that
    does not want Telegram leaves in place.
    """

    model_config = SettingsConfigDict(env_prefix="QTE_TELEGRAM__", extra="ignore")

    enabled: bool = True
    bot_token: str = ""
    #: The public audience: price, levels and the action timeline, nothing else.
    broadcast_chat_ids: str = ""
    #: The private audience: the above plus strategy, cycle id and delivery state.
    private_chat_ids: str = ""
    #: Seconds a single Bot API call may take. Notifications are off the trade
    #: path, but an unbounded wait would still pin the worker task forever.
    http_timeout: float = Field(default=5.0, gt=0)
    #: Lifecycle events held while the worker is sending. A full queue drops the
    #: newest event with a warning rather than slowing the runner down: the
    #: broker's own audit trail, not Telegram, is the record of what was sent.
    queue_capacity: int = Field(default=500, gt=0)
    #: Include the entry's indicator/input dump in the private message.
    include_signal_raw: bool = False
    #: Add to the private message what the forecast models said about the symbol
    #: at the entry. Needs the ``qte-forecast`` service; without it there is
    #: simply nothing to add.
    attach_forecasts: bool = False
    #: Forward every ERROR+ log record to Telegram, the way
    #: ``TELEGRAM_LOG_ERRORS_ENABLED`` does in ``algo-trading-broker``. Off by
    #: default: a chat full of stack traces is a decision, not a side effect of
    #: turning notifications on.
    log_errors_enabled: bool = False
    #: Seconds an identical error is suppressed for. A reconnect loop logging
    #: the same line every second becomes one message a minute. ``0`` forwards
    #: every record, including the storm.
    log_dedup_window: float = Field(default=60.0, ge=0)
    #: Where errors go. Empty falls back to :attr:`private_chat_ids` — never to
    #: the broadcast audience, since an error carries internal state that has
    #: no business in a signal channel.
    log_chat_ids: str = ""
    #: A separate bot for errors, so a ban or an outage on one channel does not
    #: take the other with it. Empty falls back to :attr:`bot_token`.
    log_bot_token: str = ""
    #: Announce each service coming up and going down — what `make start` and
    #: `make stop` produce in the chat. On by default: a stack that is up or
    #: down is the one thing an operator wants without having to ask, and it
    #: is two messages per service per deploy, not a stream.
    service_status_enabled: bool = True
    #: Zone the timestamps in a message are *displayed* in. Display only: it
    #: decides nothing about trading, which is why it is not the engine's
    #: ``QTE_ENGINE__WEEKEND_FLAT_TIMEZONE`` — a reader wanting Vietnam time in
    #: the chat must not move a strategy's weekend window with it.
    timezone: str = "UTC"

    @property
    def display_zone(self) -> ZoneInfo:
        """:attr:`timezone` as a tzinfo, or UTC when the name is unknown.

        A typo must not stop the runner: the trade is already placed by the
        time a message is rendered, so an unreadable zone degrades to UTC with
        a warning rather than raising on the notification path.
        """
        try:
            return ZoneInfo(self.timezone)
        except (ZoneInfoNotFoundError, ValueError):
            logging.getLogger(__name__).warning(
                "Unknown QTE_TELEGRAM__TIMEZONE=%r; showing UTC", self.timezone
            )
            return ZoneInfo("UTC")


class ChartSettings(BaseSettings):
    """The position chart drawn at each entry and redrawn at the close.

    See :mod:`qte_strategy_engine.chart_notify`. The chart is a picture of a
    trade that has already been sent, so every switch here is about where the
    picture goes, never about the signal: with all of them off the runner
    trades exactly the same.

    * ``enabled`` — draw at all. Off, nothing is queued and nothing is read.
    * ``export_png`` — keep a copy of every image in ``png_dir`` (git-ignored),
      which is what lets an operator look at a chart without opening Telegram.
    * ``publish_to_broker`` — hand the image to ``algo-trading-broker`` on
      ``CHARTS.<strategy>`` so its own broadcast messages get it too. Only
      a signal the broker actually took (``sent`` or ``sent_pending``) has a broker
      message to reply to, so a shadow-mode cycle is never published.
    * ``reply_retry_seconds`` — how long a chart waits for the message it
      replies to. The text goes out on its own queue and may land after the
      image is ready; the chart retries until it can reply, then gives up.
    """

    model_config = SettingsConfigDict(env_prefix="QTE_CHART__", extra="ignore")

    enabled: bool = True
    export_png: bool = True
    png_dir: Path = REPO_ROOT / "data" / "chart_png"
    publish_to_broker: bool = True
    #: Draw the forecasts alive on the symbol faintly behind the candles. What leaves
    #: for a public chat carries only the models ``/broadcast`` makes public.
    show_forecasts: bool = True
    reply_retry_seconds: float = Field(default=600.0, gt=0)
    queue_capacity: int = Field(default=200, gt=0)
    #: How long Redis keeps entry levels and photo ids. The signal audit can
    #: recover expired levels, but a missing photo id requires a fresh reply.
    cycle_ttl_seconds: int = Field(default=45 * 24 * 3600, gt=0)
    #: Image resolution. 110 dpi on the 12 x 6.6 inch figure is ~1300 px wide,
    #: which Telegram shows without recompressing it into mush.
    dpi: int = Field(default=110, ge=60, le=300)


class StateSettings(BaseSettings):
    """Execution mode is explicit and independent of the hot delivery pause."""

    model_config = SettingsConfigDict(env_prefix="QTE_STATE__", extra="ignore")
    execution_mode: ExecutionMode = Field(default="shadow", validation_alias="QTE_STATE__MODE")
    #: The provider component compose names its project and volumes with — the
    #: providers sorted and joined by ``-``, since a comma is not valid there.
    #: The Makefile derives it; when set, it must agree with the provider list.
    provider_key: str | None = Field(default=None, validation_alias="QTE_STATE__PROVIDER_KEY")


class Settings(BaseSettings):
    """Root settings object — import :data:`settings`, not this class."""

    model_config = SettingsConfigDict(
        env_file=(REPO_ROOT / ".env"),
        env_file_encoding="utf-8",
        env_prefix="QTE_",
        extra="ignore",
    )

    env: Literal["dev", "staging", "prod"] = "dev"
    log_level: str = "INFO"
    state_config: StateSettings = Field(default_factory=StateSettings)

    nats: NatsSettings = Field(default_factory=NatsSettings)
    account: AccountSettings = Field(default_factory=AccountSettings)
    broker: BrokerSettings = Field(default_factory=BrokerSettings)
    redis: RedisSettings = Field(default_factory=RedisSettings)
    postgres: PostgresSettings = Field(default_factory=PostgresSettings)
    market_data: MarketDataSettings = Field(default_factory=MarketDataSettings)
    market_stream: MarketStreamSettings = Field(default_factory=MarketStreamSettings)
    engine: EngineSettings = Field(default_factory=EngineSettings)
    telegram: TelegramSettings = Field(default_factory=TelegramSettings)
    chart: ChartSettings = Field(default_factory=ChartSettings)

    @property
    def state_scope(self) -> StateScope:
        provider_key = self.market_data.provider_key
        declared_key = (self.state_config.provider_key or "").strip().lower()
        if declared_key and declared_key != provider_key:
            raise ValueError(
                f"QTE_STATE__PROVIDER_KEY={declared_key!r} does not match "
                f"QTE_MARKET_DATA__PROVIDER={self.market_data.provider!r}, whose key is "
                f"{provider_key!r}; compose would mount another provider set's volumes"
            )
        return StateScope(self.env, self.state_config.execution_mode, provider_key)

    @property
    def broker_nats_url(self) -> str:
        """Where to publish signals — the broker's own NATS, or ours if shared."""
        return self.broker.nats_url or self.nats.url

    @property
    def broker_nats_token(self) -> str:
        """The broker's credential, or ours where both sides share one token.

        Never ours once either side logs in by name: borrowed, it would be sent
        to the broker's server as the wrong login's password. Blank instead,
        which ``NatsBus.connect`` refuses, naming the variable to set.
        """
        if self.nats.user or self.broker.nats_user:
            return self.broker.nats_token
        return self.broker.nats_token or self.nats.token


def _feeding_provider(
    symbol: str, planned_feed: SymbolFeed | None, providers: tuple[str, ...]
) -> str:
    """The provider that feeds *symbol*: its plan's, or the only one configured."""
    if planned_feed is not None and planned_feed.provider:
        return planned_feed.provider
    if len(providers) == 1:
        return providers[0]
    raise ValueError(
        f"{symbol} is on no provider's plan, and {len(providers)} providers are configured "
        f"({', '.join(providers)}); list it in the plan of the one that should feed it"
    )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
