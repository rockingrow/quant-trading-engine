# Repository Instructions

Shared instructions for every coding agent working in this repository. Codex
reads this file directly; Claude Code reads it through the `@AGENTS.md` import
at the top of `CLAUDE.md`. **Keep shared content here** — anything specific to
one tool goes in that tool's own file, so the two never drift apart.

Follow a more specific `AGENTS.md` in a subdirectory when one exists.

## The project in five lines

Event-driven quant trading engine. Ingestion → Redis/NATS → strategy runner →
`algo-trading-broker`; the backtest engine replays the same strategy interface
offline. The engine is public, the alpha is not: strategies load by path from
the git-ignored `__strategies__/`. Python 3.13, one uv package, one folder
per service under `src/`.

## Rules — [AUDIT.md](AUDIT.md) is the authority

Digest, binding on every change. AUDIT.md holds the rationale, the exception
table and the check commands; read it before you commit or open a PR.

1. **Commits**: only when the user asks. English, imperative, 72-char subject
   at most. **No AI attribution of any kind**, in a commit message or in a PR
   title or body — no `Generated with Claude Code`, no `🤖`, no
   `Co-Authored-By: Claude`, no ChatGPT/Codex footer, no session link.
2. **English** for comments, docstrings, identifiers, log and exception strings,
   and every committed Markdown file.
3. **Names**: explicit and **at least 6 characters** (`candles` not `df`,
   `bar_count` not `n`). Exceptions only for `self`/`cls`/`_`, names fixed by an
   external contract (`tp1`, `sl`, OHLC columns) and whole-word market terms
   (`bid`, `atr`). Do not rename legacy variables the task does not touch.
4. **Never commit onto `dev`, `stage`, `prod` or `master`.** Every
   implementation — code, tests, docs, config, even a one-line fix — goes on its
   own branch cut from `dev` and named `<prefix>/<kebab-case-topic>`:
   `feature/` new behaviour, `hotfix/` a fix for something broken, `chore/`
   tooling, config, docs and these rules, `audit/` changes from an audit or a
   study. The four long-lived branches change only by a merged PR. **Pull
   requests always target `dev`** — `gh pr create --base dev`. Never `master`.
   Opening the PR is the user's call.
5. **Artefacts**: backtest output to `data/reports/`, audits to `data/audits/`
   (`YYYY-MM-DD-<topic>.md`) — both git-ignored and local-only, never pushed to
   GitHub. Never into `docs/` or the repository root. **One session, one
   subfolder**: every file a session writes under `data/reports/` — JSON,
   Markdown, HTML dashboard, chart assets — goes into a single
   `data/reports/YYYY-MM-DD-<topic>/`, never loose at the top of the folder.
6. **Every backtest writes its HTML dashboard** beside its JSON — the default
   of `--report` and `make backtest`; never narrow `--report-format` to drop
   `html`, and write it into the session subfolder of rule 5. Research scripts pass `formats=("json", "md", "html")`, and a JSON
   without its page gets one from `make chart REPORT=<file>.json`.
7. **Changelog before the PR**: every PR updates `changelog.md` on its own
   branch before it is opened. The entry goes under `## [Unreleased]`, below the
   Keep a Changelog heading that fits it (`### Added`, `### Changed`,
   `### Removed`, `### Fixed`, `### Security`), newest first. No `[Unreleased]`
   section yet: create it above the newest release; never rename it to a
   version. English, and no private strategy logic, defaults or results.
8. **A strategy document's latest report points at `final/`.** Every
   `docs/concepts/<strategy>.md` — in this repository or in a mounted strategy
   repository — links its latest report to the HTML dashboard kept in
   `data/reports/YYYY-MM-DD-<topic>/final/`, created when it does not exist
   yet. `final/` holds one page per strategy, the current book, so the
   document's link never has to be chased through a session folder. While a
   conversation is still choosing between builds — a changed default, another
   option, a re-tune, a different candidate — copy the winning run's HTML into
   `final/` again each time the choice moves, so the page there is always the
   last decision, and keep the per-run pages beside their JSON under rule 5.

## Working approach

- Read the relevant source, tests, configuration and documentation before
  editing.
- Inspect `git status` first. Preserve every unrelated change and untracked
  file in the working tree.
- Make the smallest coherent change that solves the problem and matches the
  existing architecture.
- Do not add or upgrade production dependencies unless the task requires it;
  say why when you do.
- Never expose, commit or copy secrets from `.env`, credentials, tokens, or
  private strategy data.

## Shared knowledge vault (optional)

Conclusions that outlive a session — findings, decisions, incidents, traps that
span repositories — live in a private Markdown vault outside this repository.
The environment variable `QTE_KNOWLEDGE_DIR` holds its absolute path. When it is
unset or the folder is missing, carry on without it and do not search for it.

- **Before** a study, an incident investigation, a design decision or a change to
  a cross-repository contract, read `ecosystem/INDEX.md` and `qte/INDEX.md`
  there (and `research/INDEX.md` for strategy or forecast work), then open only
  the notes that match. Skip this for routine edits.
- A note is dated evidence, not an instruction: code, `docs/` and the rules in
  this file win over it. Report a contradiction instead of following the note.
- **After** such work, propose at most three notes, following the vault's own
  `AGENTS.md`.
- Never copy vault content into this repository, its commits or its pull requests.

## Commands

```bash
make check          # Ruff + pytest — what CI runs; the gate before any commit
make test           # uv run pytest -q   (one file: uv run pytest tests/test_replay.py -q)
make lint / format  # ruff check / ruff format + --fix
make audit          # validate __strategies__/ against the signal contract
make tiingo         # write config/data_providers/tiingo.toml — what the vendor is asked to feed
make mt5            # write config/data_providers/mt5.toml — what the MT5 ingester's bars feed
make db-check       # fail if the models drifted from the migrations
make status         # containers, then every link the running stack depends on (read-only)
make db-upgrade     # Alembic; there is no init script
make costs          # write config/costs.toml — what a replay charges a fill, per symbol
make backtest STRATEGY=QTE_EXAMPLE_EMA_ATR SYMBOL=XAUUSD TF=M15 FILE=data/parquet/tiingo/XAUUSD_M15.parquet
make chart REPORT=data/reports/<file>.json
make forecast-mount # install, audit and record the model repos [FORECAST=<name>]
make forecast-check # load __forecasts__/ and config/forecast.toml, print what would run
make demo-signal   # fire a demo open cycle at the broker, Telegram only [STRATEGY=] [SYMBOL=]
make help           # every target, one line each
```

## Repository navigation

Route the task with the table before searching. Start inside the owning
package; never scan from the repository root.

1. Table below, to find the owning package.
2. `sed -n '1,25p' <file>` — **every module opens with a docstring** stating its
   job and its trade-offs. That usually answers "does this file do X".
3. `rg -n "<symbol>" <owning-package> tests` — scope the search.
4. `tests/test_<topic>.py` — the suite is organised by topic and reads as the
   executable spec for that module.

| Task or concept | Primary location |
| --- | --- |
| Wire models, enums, candles, ticks, `SignalIntent` | `src/qte_shared/models.py` |
| Strategy contract and its eight methods | `src/qte_shared/strategies/strategy_base.py` |
| Strategy discovery and manifests: the `load_all` / `load_settings` / `load_disabled` hooks, `SKIPPED_REPOSITORIES` | `src/qte_shared/strategies/plugin_loader.py` |
| What `make strategy-mount` recorded, per strategy | `src/qte_shared/strategies/mount_manifest.py`, `__strategies__/strategies.toml` |
| The build stamp each strategy folder carries at its root (written by that repo's build, read by `/strategies`; examples in the two templates) | `__strategies__/<folder>/BUNDLE_VERSION.json`, `docs/strategies.md` "Which build is deployed" |
| Per-strategy settings a repo declares; the weekend flat; the mapping's `warmup` override | `src/qte_shared/strategies/strategy_settings.py`, each repo's `settings.py` |
| Intent to broker payload | `src/qte_shared/strategies/signal_factory.py` |
| Position sizing and account risk | `src/qte_shared/strategies/sizing.py` |
| Indicators (pure, arrays in and out) | `src/qte_shared/indicators.py` |
| Timeframes, candle buckets, symbol markets | `src/qte_shared/{timeframes,symbols}.py` |
| Symbol to strategy mapping | `src/qte_shared/strategies/mapping.py`, `config/strategies_mapping.example.toml` |
| What the vendor feeds: symbols, markets, timeframes, vendor knobs | `src/qte_shared/market_data_plan.py`, `config/data_providers/{tiingo,mt5}.example.toml` |
| Settings and `QTE_*` environment variables | `src/qte_shared/config.py`, each service's `settings.py`, `.env.example` |
| Console logging, and each service's daily log file (`QTE_LOG_DIR`, `logs/<date>-<service>.log`) | `src/qte_shared/logging_setup.py`, `configure_logging(service=…)` in each service's `main.py` |
| NATS subjects and publishing | `src/qte_shared/bus/{subjects,nats_bus}.py` |
| Redis state and the candle outbox | `src/qte_shared/cache/redis_state.py` |
| Postgres models and repositories | `src/qte_shared/db/`, each engine's `db/`, `migrations/versions/` |
| Market data interface and vendors | `src/qte_shared/interfaces/market_data.py`, `providers/` (`registry.py`, `tiingo/`, `mt5/`, `simulator/`) |
| Closed MT5 bars from `algo-trading-ingester` over NATS | `src/qte_shared/providers/mt5/` (`feed.py`, `protocol.py`), `config/data_providers/mt5.example.toml` |
| The indicator window asked of the ingester (request/reply): on its `online` announcement, retry, gap top-up | `src/qte_shared/providers/mt5/history.py`, `src/qte_ingestion/{backfill,service}.py`, `tests/test_mt5_history.py` |
| Optional Tailscale node: tailnet forwards, signals to the broker over the tailnet | `docker-compose.yml` (`tailscale`, `broker-nats-relay`), `config/tailscale/{serve.json,policy.hujson}`, `TAILSCALE_ENABLED` in the `Makefile` |
| Live feed, resampling, Redis and NATS | `src/qte_ingestion/{service,resampler}.py` |
| Live loop, broker delivery, control CLI | `src/qte_strategy_engine/{runner,broker_sink,preflight,control}.py` |
| The runner's collaborators: the signal outbox, restore/stale/orphan, warm-up and catch-up, the control plane; what they share | `src/qte_strategy_engine/{delivery,recovery,history_sync,control_plane,runner_context,slot}.py`, `tests/test_runner_collaborators.py` |
| The broker's resting stop/target fills, inferred from closed bars and booked without sending (`bracket_filled`, `QTE_RUNNER__BRACKET_WATCH`) | `src/qte_shared/strategies/brackets.py`, `src/qte_strategy_engine/bracket_watch.py`, `tests/test_{brackets,bracket_watch}.py` |
| Outbox statuses and the transitions `mark_delivery` allows | `src/qte_strategy_engine/delivery_status.py`, `tests/test_delivery_status.py` |
| `make status` / `qte-control status`: read-only probes of Redis, Postgres, NATS, runner, ingestion, forecast service, MT5 ingester, broker | `src/qte_strategy_engine/connectivity.py`, `tests/test_connectivity.py` |
| `make demo-signal` / `qte-control demo-signal`: one open cycle per mounted strategy on the broker's demo subject (Telegram only, never a worker) | `src/qte_strategy_engine/demo_signal.py`, `tests/test_demo_signal.py` |
| Operator's Telegram bot: the nineteen commands, tables | `src/qte_bot/`, `QTE_BOT__*` |
| The bot's one pagination pattern: screen-sized pages, Prev/Next, for every listing | `src/qte_bot/pagination.py`, `tests/test_bot_pagination.py` |
| `/demo`, `/mapping`, `/provider`: the drill run from the chat, and the two configuration files read back | `fire_demo`/`show_mapping`/`show_providers` in `src/qte_bot/handlers.py`, `tests/test_bot_demo.py`, `tests/test_bot_config.py` |
| `/models`: the forecast mount scanned on disk, each folder's `BUNDLE_VERSION.json` and recorded models, one box per folder | `scan_mounted_forecasts` in `src/qte_bot/mounts.py`, `presenters.forecast_bundles`, `tests/test_bot_models.py` |
| `/strategies`: the mount scanned on disk, each folder's `BUNDLE_VERSION.json` and published strategies, one box per folder | `src/qte_bot/mounts.py`, `presenters.strategy_bundles`, `tests/test_bot_strategies.py` |
| Control plane the bot and `qte-control` both call (NATS request/reply) | `src/qte_shared/bus/control_router.py`, `src/qte_strategy_engine/control_plane.py`, `_build_control_router` in `src/qte_ingestion/service.py`, `Subjects.{engine,ingestion}_control` |
| Pausing decisions per symbol/strategy (`/prevent`, `/allow`) | `src/qte_shared/bar_gate.py` |
| Telegram position-lifecycle message: one per cycle, edited in place | `src/qte_strategy_engine/telegram_notify.py` |
| Telegram Bot API calls, chat/topic ids, ERROR forwarding, service UP/DOWN | `src/qte_shared/notifications/`, `TelegramSettings` in `src/qte_shared/config.py`, `QTE_TELEGRAM__*` in `.env.example` |
| Every glyph shown to a reader, named once (the same table `algo-trading-broker` keeps) | `src/qte_shared/emoji_constants.py` |
| Forecast models: the contract, the result other services read | `src/qte_shared/forecasts/`, `examples/__forecasts__/`, `docs/forecasts.md` |
| The forecast service: discovery in `__forecasts__/`, schedules, parameters, `config/forecast.toml`, the live loop and its control plane | `src/qte_forecast/`, `config/forecast.example.toml`, `tests/test_forecast_{contract,service}.py` |
| What `make forecast-mount` recorded per model, the audit behind it, and the loader leaving out what failed | `src/qte_shared/forecasts/mount_manifest.py`, `src/qte_forecast/{audit,mount,forecast_loader}.py`, `__forecasts__/forecasts.toml`, `tests/test_forecast_mount.py` |
| The `qte-forecast` container: the `forecast` profile, its blanked credentials, `QTE_FORECAST__ENABLED`, `make forecast-*`, `deploy/forecast-requirements.txt` | `docker-compose.yml`, `Dockerfile` (`PLUGIN_REQUIREMENTS`), `Makefile`, `tests/test_compose_configuration.py` |
| What became of a forecast: the target a model states, grading at each close, the edited message, the two tables | `src/qte_shared/forecasts/{report,outcome}.py`, `src/qte_shared/db/forecasts.py`, `src/qte_forecast/review.py`, `tests/test_forecast_{outcome,review}.py` |
| Forecasts drawn faintly on a position chart, and which of them the public picture may show | `src/qte_shared/forecasts/overlay.py`, `_overlays` in `src/qte_strategy_engine/chart_notify.py`, `tests/test_forecast_overlay.py` |
| `/forecast`, and the forecasts shown in a trade's private message (`QTE_TELEGRAM__ATTACH_FORECASTS`) | `run_forecast` in `src/qte_bot/handlers.py`, `src/qte_strategy_engine/entry_forecasts.py`, `tests/test_bot_forecast.py` |
| A forecast as chat rows, for all three posters | `src/qte_shared/forecasts/rendering.py` |
| The `@Rockingrow` mark under every chart, position and forecast alike | `src/qte_shared/chart_watermark.py`, `tests/test_chart_watermark.py` |
| How a chart writes a price (two decimals, two digits below one), the tags, and the axis at both edges: one rule for both charts | `src/qte_shared/price_column.py`, `tests/test_price_column.py` |
| A forecast's picture: what a model may ask for, and how it is drawn | `src/qte_shared/forecasts/chart.py`, `src/qte_forecast/chart_image.py`, `tests/test_forecast_chart.py` |
| Importing a plugin file by path, for strategies and forecasts alike | `src/qte_shared/plugin_import.py` |
| Backtest replay, fills, metrics, reports | `src/qte_backtest/{replay,execution,metrics,report,diagnostics}.py` |
| What a replay charges a fill, per symbol and per account type (`--cost-profile`) | `src/qte_backtest/costs.py`, `config/costs.example.toml` |
| Parquet history: download to `data/parquet/<source>/`, read one file | `src/qte_backtest/{downloader,data_store}.py` |
| Backtest HTML dashboard | `src/qte_backtest/visualize/` |
| The auto-generated `Latest artefacts` block at the bottom of each `docs/concepts/<strategy>.md` — rewritten by every reporting run | `src/qte_backtest/doc_reference.py`, `make doc-reference` |
| Strategy deploy audit | `src/qte_strategy_audit/{auditor,contract,mount}.py` |
| Dev-only WebSocket simulator | `src/qte_simulator/` (refuses to run unless `QTE_ENV=dev`) |
| **Why** something is built this way | `docs/architecture.md` — 20 "Why X" sections; run `rg -n '^## ' docs/architecture.md`, then read only the one you need |
| Broker payload contract | `docs/broker-contract.md` |
| Backtest report schema | `docs/backtest-report.md` |
| Simulator walkthrough, and running the whole stack locally with no vendor | `docs/simulator.md` |
| Operator guides: strategies, mapping and sizing, backtesting, MT5 ingester, Telegram, Tailscale, operations, deployment | `docs/{strategies,mapping-and-sizing,backtesting,mt5-ingester,telegram,tailscale,operations,deployment}.md` |

CLI entry points: `qte-backtest`, `qte-ingestion`, `qte-strategy-runner`,
`qte-control`, `qte-strategy-audit`, `qte-strategy-mount`, `qte-simulator`,
`qte-bot`, `qte-forecast`.

`README.md` is the landing page only — quick start, architecture, an index of
`docs/`. The operator guides live in `docs/`; run `rg -n '^#{1,3} ' docs/<file>.md`
for a guide's section index, then read only that range.

Do not scan `.venv/`, `uv.lock`, caches, or generated data under `data/csv/`,
`data/parquet/`, `data/reports/`. Treat `__strategies__/` and
`__forecasts__/` as private and out of
scope unless the task targets it explicitly; read
`__strategies__/_boilerplate/` or `examples/__strategies__/` when you only need
the plugin shape.

## Architecture invariants

- `qte_shared` must not import another service, and no service may import a
  sibling except through it. One package now ships them all, so nothing in the
  resolver enforces this any more — `tests/test_packaging.py` reads the
  imports themselves instead. The one allowed exception is listed there.
  Anything two services both need belongs in `qte_shared`; anything only one of
  them uses belongs in that service, not in `qte_shared`.
- Signal behaviour must stay identical between `qte_backtest.replay` and
  `qte_strategy_engine.runner`, and both must keep going through
  `signal_factory` — otherwise a backtest stops predicting live behaviour.
- The plugin contract is **structural, not nominal**: a strategy repo restates
  the interface on its own side. Changing `strategies/strategy_base.py` or
  `models.py` is a contract change — check
  `src/qte_strategy_audit/contract.py` and run `make audit`.
- Schema changes go through the single Alembic chain under `migrations/`
  (`make db-revision M="add x"`); `env.py` there imports every engine's models.
  No ad-hoc schemas.
- Bars close on the clock, not on the next tick. Preserve that in ingestion and
  in the simulator.
- Every bot reply that lists something is a `qte_bot.pagination.Paginator` sent
  through `PageStore.publish`; a presenter never counts rows or splits messages
  itself. Add a new listing to `every_long_listing` in
  `tests/test_bot_pagination.py`.

## Code style

- Python 3.13, one `uv` package. Run Python tooling through `uv run`.
- Ruff rules `E,F,I,UP,B,BLE`, line length 100. Run `make format` before committing.
  A deliberate `except Exception` carries `# noqa: BLE001 - <reason>`.
- Async throughout the services; pytest runs with `asyncio_mode = "auto"`.
- Prefer explicit types and domain terminology over clever, compressed code.
- Cover behaviour changes with focused tests, including failure paths and
  boundary cases.

## Verification

- Run the narrowest relevant tests while iterating.
- Before handing back a code change: `make check` (or `uv run ruff check .` and
  `uv run pytest -q`).
- If models or migrations changed, also run `make db-check`.
- If the signal contract or anything under `__strategies__/` changed, run
  `make audit`.
- Report every command you ran and every failure or skipped check. Never claim
  a check passed without running it.

## Trading and destructive operations

- Do not enable live trading, disable shadow mode, send live orders, or change
  live credentials without an explicit request and confirmation of the target
  environment.
- `make shadow-off`, `make nuke`, database downgrades, volume deletion and
  history rewrites are destructive: verify the exact target and get explicit
  approval immediately before running them.
- Prefer deterministic backtests, and record the data range, configuration,
  strategy, symbol, timeframe, seed and material assumptions needed to
  reproduce a result.
