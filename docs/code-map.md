# Code map

Which file owns a concept, a command, an environment variable or a message. Look a topic
up instead of reading the page:

```bash
rg -i "pagination|warm-?up" docs/code-map.md
```

A change that adds, moves or removes a module updates its row here. Each row stands on its
own line and names what a reader would search for: the setting, the command, the symbol.

*Why* something is built this way is in [architecture.md](architecture.md), one section per
decision: `rg -n '^## ' docs/architecture.md`.

## Contracts and shared library

| Task or concept | Primary location |
| --- | --- |
| Wire models, enums, candles, ticks, `SignalIntent` | `src/qte_shared/models.py` |
| Strategy contract and its eight methods | `src/qte_shared/strategies/strategy_base.py` |
| Importing a plugin file by path, for strategies and forecasts alike | `src/qte_shared/plugin_import.py` |
| Intent to broker payload | `src/qte_shared/strategies/signal_factory.py` |
| Signal records without the broker credential, and where delivery adds it | `src/qte_shared/strategies/signal_serialization.py` |
| Position sizing and account risk | `src/qte_shared/strategies/sizing.py` |
| The same entry at risk levels 1 to 5 | `src/qte_shared/strategies/risk_levels.py` |
| Indicators (pure, arrays in and out) | `src/qte_shared/indicators.py` |
| Timeframes, candle buckets, symbol markets | `src/qte_shared/{timeframes,symbols}.py` |
| Settings and `QTE_*` environment variables | `src/qte_shared/config.py`, each service's `settings.py`, `.env.example` |
| Console logging, and each service's daily log file (`QTE_LOG_DIR`, `logs/<date>-<service>.log`) | `src/qte_shared/logging_setup.py`, `configure_logging(service=…)` in each service's `main.py` |
| NATS subjects and publishing | `src/qte_shared/bus/{subjects,nats_bus}.py` |
| Replacing a NATS client that closed for good (`recover=True`) | `src/qte_shared/bus/connection_keeper.py`, `_reopen` in `src/qte_shared/bus/nats_bus.py`, `tests/test_nats_recovery.py` |
| NATS logins and rights per role on QTE's own server (a new ingester subject goes here too) | `config/nats-roles.conf`, `docker-compose.yml` (service `nats`), `docs/mt5-ingester.md` "One login per role" |
| Redis state and the candle outbox | `src/qte_shared/cache/redis_state.py` |
| Postgres models and repositories | `src/qte_shared/db/`, each engine's `db/`, `migrations/versions/` |
| State isolation: one Redis, Postgres and NATS scope per environment, execution mode and provider; what each service refuses to reuse | `src/qte_shared/{state_scope,instance,dev_only}.py`, `src/qte_ingestion/state_guard.py`, `docs/state-isolation.md`, `tests/test_{state_isolation,state_guard,runner_instance}.py` |
| Every glyph shown to a reader, named once (the same table `algo-trading-broker` keeps) | `src/qte_shared/emoji_constants.py` |

## Strategies: discovery, mount, mapping

| Task or concept | Primary location |
| --- | --- |
| Strategy discovery and manifests: the `load_all` / `load_settings` / `load_disabled` hooks, `SKIPPED_REPOSITORIES` | `src/qte_shared/strategies/plugin_loader.py` |
| What `make strategy-mount` recorded, per strategy | `src/qte_shared/strategies/mount_manifest.py`, `__strategies__/strategies.toml` |
| The build stamp each strategy folder carries at its root (written by that repo's build, read by `/strategies`; examples in the two templates) | `__strategies__/<folder>/BUNDLE_VERSION.json`, `docs/strategies.md` "Which build is deployed" |
| Per-strategy settings a repo declares; the weekend flat; the mapping's `warmup` override | `src/qte_shared/strategies/strategy_settings.py`, each repo's `settings.py` |
| Symbol to strategy mapping | `src/qte_shared/strategies/mapping.py`, `config/strategies_mapping.example.toml` |
| Strategy deploy audit | `src/qte_strategy_audit/{auditor,contract,mount}.py` |

## Market data and ingestion

| Task or concept | Primary location |
| --- | --- |
| What the vendor feeds: symbols, markets, timeframes, vendor knobs | `src/qte_shared/market_data_plan.py`, `config/data_providers/{tiingo,mt5}.example.toml` |
| Market data interface and vendors | `src/qte_shared/interfaces/market_data.py`, `providers/` (`registry.py`, `tiingo/`, `mt5/`, `simulator/`) |
| Closed MT5 bars from `algo-trading-ingester` over NATS | `src/qte_shared/providers/mt5/` (`feed.py`, `protocol.py`), `config/data_providers/mt5.example.toml` |
| The indicator window asked of the ingester (request/reply): on its `online` announcement, retry, gap top-up | `src/qte_shared/providers/mt5/history.py`, `src/qte_ingestion/{backfill,vendor_history,warmup_batches}.py`, `tests/test_mt5_history.py` |
| Live feed, resampling, Redis and NATS | `src/qte_ingestion/{service,resampler}.py` |
| Publishing the staged closes (candle outbox drain); what ingestion's collaborators share | `src/qte_ingestion/{candle_outbox,context}.py`, `tests/test_candle_outbox.py` |
| A bar ingestion saw only part of, completed from vendor history | `src/qte_ingestion/repair.py`, `tests/test_partial_repair.py` |
| Vendor history kept on disk so a dev restart spends no request | `src/qte_shared/history_cache.py` |
| Dev-only WebSocket simulator | `src/qte_simulator/` (refuses to run unless `QTE_ENV=dev`) |

## Live runner and delivery

| Task or concept | Primary location |
| --- | --- |
| Live loop, broker delivery, control CLI | `src/qte_strategy_engine/{runner,broker_sink,preflight,control}.py` |
| A bar or a tick to a strategy's intents; the slots built from the mapping | `src/qte_strategy_engine/{decision,slot_builder}.py` |
| The ownership claim and the shadow switch | `src/qte_strategy_engine/ownership.py`, `tests/test_unreadable_ownership.py` |
| The weekend flat, on a bar and between bars | `src/qte_strategy_engine/weekend_sweep.py`, `tests/test_weekend_flat.py` |
| The runner's collaborators: the signal outbox, restore/stale/orphan, warm-up and catch-up, the control plane; what they share | `src/qte_strategy_engine/{delivery,recovery,history_sync,control_plane,runner_context,slot}.py`, `tests/test_runner_collaborators.py` |
| Open positions across a restart: settling Redis against Postgres, the periodic book check (`QTE_RUNNER__BOOK_CHECK_INTERVAL`), what the strategy is told (`open_positions`, `recent_exits`) | `src/qte_strategy_engine/recovery.py`, `src/qte_strategy_engine/db/repository.py`, `src/qte_shared/strategies/strategy_base.py`, `tests/test_book_restore.py` |
| The broker's resting stop/target fills, inferred from closed bars and booked without sending (`bracket_filled`, `QTE_RUNNER__BRACKET_WATCH`) | `src/qte_shared/strategies/brackets.py`, `src/qte_strategy_engine/bracket_watch.py`, `tests/test_{brackets,bracket_watch}.py` |
| Cycles the book closed while a worker on a wider risk level may hold them (`wider_levels_filled`) | `src/qte_strategy_engine/wider_levels.py`, `tests/test_wider_levels.py` |
| Outbox statuses and the transitions `mark_delivery` allows | `src/qte_strategy_engine/delivery_status.py`, `tests/test_delivery_status.py` |
| `make status` / `qte-control status`: read-only probes of Redis, Postgres, NATS, runner, ingestion, forecast service, MT5 ingester, broker | `src/qte_strategy_engine/connectivity.py`, `tests/test_connectivity.py` |
| `make demo-signal` / `qte-control demo-signal`: one open cycle per mounted strategy on the broker's demo subject (Telegram only, never a worker) | `src/qte_strategy_engine/demo_signal.py`, `tests/test_demo_signal.py` |
| Control plane the bot and `qte-control` both call (NATS request/reply) | `src/qte_shared/bus/control_router.py`, `src/qte_strategy_engine/control_plane.py`, `src/qte_ingestion/operator_control.py`, `Subjects.{engine,ingestion}_control` |
| Pausing decisions per symbol/strategy (`/prevent`, `/allow`) | `src/qte_shared/bar_gate.py`, `src/qte_strategy_engine/admission.py` |
| Stopping new positions while open ones run on (`/entries`, `/weekend`) | `src/qte_shared/entry_gate.py`, `src/qte_strategy_engine/admission.py`, `_switch_entries` in `src/qte_bot/handlers.py`, `tests/test_entry_gate.py` |
| Optional Tailscale node: tailnet forwards, signals to the broker over the tailnet | `docker-compose.yml` (`tailscale`, `broker-nats-relay`), `config/tailscale/{serve.json,policy.hujson}`, `TAILSCALE_ENABLED` in the `Makefile` |

## Telegram: bot, notifications, charts

| Task or concept | Primary location |
| --- | --- |
| Operator's Telegram bot: commands, access, tables | `src/qte_bot/`, `QTE_BOT__*` |
| The bot's one pagination pattern: screen-sized pages, Prev/Next, for every listing, and `ChoiceMenu` for one picked from with buttons | `src/qte_bot/pagination.py`, `tests/test_bot_pagination.py` |
| `/demo`, `/mapping`, `/provider`: the drill run from the chat, and the two configuration files read back | `fire_demo`/`show_mapping`/`show_providers` in `src/qte_bot/handlers.py`, `tests/test_bot_demo.py`, `tests/test_bot_config.py` |
| `/models`: the forecast mount scanned on disk, each folder's `BUNDLE_VERSION.json` and recorded models, one box per folder | `scan_mounted_forecasts` in `src/qte_bot/mounts.py`, `presenters.forecast_bundles`, `tests/test_bot_models.py` |
| `/strategies`: the mount scanned on disk, each folder's `BUNDLE_VERSION.json` and published strategies, one box per folder | `src/qte_bot/mounts.py`, `presenters.strategy_bundles`, `tests/test_bot_strategies.py` |
| Where each bot answer comes from: NATS, Redis, Postgres or disk | `src/qte_bot/engine_client.py` |
| Telegram position-lifecycle message: one per cycle, edited in place | `src/qte_strategy_engine/telegram_notify.py` |
| Telegram Bot API calls, chat/topic ids, ERROR forwarding, service UP/DOWN | `src/qte_shared/notifications/`, `TelegramSettings` in `src/qte_shared/config.py`, `QTE_TELEGRAM__*` in `.env.example` |
| The entry and exit chart of a position; the fake one `make demo-chart` posts | `src/qte_strategy_engine/{position_chart,chart_notify,demo_chart}.py`, `tests/test_position_chart.py` |
| The `@Rockingrow` mark under every chart, position and forecast alike | `src/qte_shared/chart_watermark.py`, `tests/test_chart_watermark.py` |
| How a chart writes a price (two decimals, two digits below one), the tags, and the axis at both edges: one rule for both charts | `src/qte_shared/price_column.py`, `tests/test_price_column.py` |

## Forecasts

| Task or concept | Primary location |
| --- | --- |
| Forecast models: the contract, the result other services read | `src/qte_shared/forecasts/`, `examples/__forecasts__/`, `docs/forecasts.md` |
| The forecast service: discovery in `__forecasts__/`, schedules, parameters, `config/forecast.toml`, the live loop and its control plane | `src/qte_forecast/`, `config/forecast.example.toml`, `tests/test_forecast_{contract,service}.py` |
| What `make forecast-mount` recorded per model, the audit behind it, and the loader leaving out what failed | `src/qte_shared/forecasts/mount_manifest.py`, `src/qte_forecast/{audit,mount,forecast_loader}.py`, `__forecasts__/forecasts.toml`, `tests/test_forecast_mount.py` |
| The `qte-forecast` container: the `forecast` profile, its blanked credentials, `QTE_FORECAST__ENABLED`, `make forecast-*`, `deploy/forecast-requirements.txt` | `docker-compose.yml`, `Dockerfile` (`PLUGIN_REQUIREMENTS`), `Makefile`, `tests/test_compose_configuration.py` |
| What became of a forecast: the target a model states, grading at each close, the edited message, the two tables | `src/qte_shared/forecasts/{report,outcome}.py`, `src/qte_shared/db/forecasts.py`, `src/qte_forecast/review.py`, `tests/test_forecast_{outcome,review}.py` |
| Forecasts drawn faintly on a position chart, and which of them the public picture may show | `src/qte_shared/forecasts/overlay.py`, `_overlays` in `src/qte_strategy_engine/chart_notify.py`, `tests/test_forecast_overlay.py` |
| `/forecast`, and the forecasts shown in a trade's private message (`QTE_TELEGRAM__ATTACH_FORECASTS`) | `run_forecast` in `src/qte_bot/handlers.py`, `src/qte_strategy_engine/entry_forecasts.py`, `tests/test_bot_forecast.py` |
| A forecast as chat rows, for all three posters | `src/qte_shared/forecasts/rendering.py` |
| A forecast's picture: what a model may ask for, and how it is drawn | `src/qte_shared/forecasts/chart.py`, `src/qte_forecast/chart_image.py`, `tests/test_forecast_chart.py` |

## Backtesting

| Task or concept | Primary location |
| --- | --- |
| Backtest replay, fills, metrics, reports | `src/qte_backtest/{replay,execution,metrics,report,diagnostics}.py` |
| What a replay charges a fill, per symbol and per account type (`--cost-profile`) | `src/qte_backtest/costs.py`, `config/costs.example.toml` |
| Parquet history: download to `data/parquet/<source>/`, read one file | `src/qte_backtest/{downloader,data_store}.py` |
| Backtest HTML dashboard: panels, strength scorecard and bootstrap, the guide text under every section | `src/qte_backtest/visualize/{view,strength,guide}.py`, `src/qte_backtest/visualize/assets/`, `tests/test_visualize{,_strength}.py` |
| The auto-generated `Latest artefacts` block at the bottom of each `docs/concepts/<strategy>.md` — rewritten by every reporting run | `src/qte_backtest/doc_reference.py`, `make doc-reference` |
