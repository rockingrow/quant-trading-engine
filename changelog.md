# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- Full strategy-triggered early exits now report `R_SL` with the trigger reason at any profit or loss. Resting bracket fills, partial targets and flatten directives retain their actions.

### Added

- Broker signals carry the optional strategy exit reason on closes across HTTP and NATS.

## [1.1.1] - 2026-12-28

### Added

- **The README opens with a picture of the ecosystem**: the services around QTE and what
  passes between them (`docs/assets/ecosystem-landscape.png`).
- **Every entry carries the same trade at risk levels 1 to 5.** The pair's
  `risk_percent` stays the default and fills the same fields as before; the new
  `position.risk_levels` holds price, quantity, SL and TP for each level, nearer to
  the entry below the default and wider above it. A worker takes one when its owner
  picked it with `/risk` in the broker's bot or in its own `.env`. QTE's Telegram
  message lists all of them. `risk_level_exponent` in the mapping sets how far the
  bracket moves (0.5 by default), `QTE_ACCOUNT__MAX_RISK_PERCENT` caps every level,
  and `qte-backtest run --risk-level N` replays one. When the default bracket is hit,
  a worker on a wider level may still hold the trade: the weekend flat and `/flat`
  close it there too, while the strategy sends no further exit for it. That holds for
  a pair since dropped from the mapping as well. `/flat` in the bot counts these
  trades separately. A run with `--risk-level` does not become the "Latest artefacts"
  of the strategy's concept document. Update the workers and the
  broker first. A worker with `USE_CUSTOM_RISK_PERCENTAGE=true` and a whole
  `RISK_PERCENTAGE` from 1 to 5 takes that level's SL and TP as soon as this runs.
- **The sample messages are the ones the broker and the ingester keep.** The files
  under `examples/algo-trading-broker/` and `examples/nats/` now match theirs
  exactly, chart and drill messages included, and a test fails when QTE sends a
  field no sample shows. No message changed.
- **QTE's own NATS can run one login per role** (`QTE_NATS__USER=qte`, blank by
  default). The ingester then logs in as `ingester` with
  `QTE_NATS__INGESTER_TOKEN` and may only publish bars and answer history
  requests: a password leaked from its machine no longer sends the engine a
  `FLAT`, switches shadow mode, reads other clients' messages or deletes a stream.
  It can still publish false bars. In this mode QTE creates the ingester's stream,
  `ALGO_BROKER__NATS_TOKEN` is no longer borrowed from `QTE_NATS__TOKEN` (nor
  once `ALGO_BROKER__NATS_USER` is set), and NATS does not start on a missing,
  reused or unusable password. Needs the ingester version that knows `NATS_USER`;
  the switching steps and the way back are in `docs/mt5-ingester.md`. Blank
  changes nothing.
- **New positions can be stopped while the open ones run on.** `/entries` lists
  every strategy and stops or resumes one; `/weekend` switches weekend mode, which
  stops them all, crypto included, until it is switched off. Exits still leave as
  usual, unlike under `/prevent`. Both offer to send a `FLAT` for what is open.
  Restart the runner and the bot together: an older runner ignores the block.
- **`/forecast` is picked with buttons**: all models or one, then all symbols or
  one. The typed form still works. A bare `/forecast` no longer prints every
  model's parameters; choosing the model does.

- **The engine can log in to the broker's NATS by name**
  (`ALGO_BROKER__NATS_USER`, blank by default). A broker that runs one login per
  role expects `engine` here, with its `NATS_ENGINE_TOKEN` as
  `ALGO_BROKER__NATS_TOKEN`; that login can hand in signals and charts but not
  command workers. Blank keeps the shared token, so deploy this version first and
  set the variable when the broker switches. QTE's own NATS is unchanged.
- **Every section and tab of the backtest dashboard explains its own numbers.** A
  footer says what each figure measures, whether higher or lower is better, and
  what a high and a low value mean. One button folds all of them.
- **The dashboard scores how strong a strategy is.** A new "Strategy strength"
  section holds 24 figures, among them daily Sharpe and Sortino, Calmar, Ulcer
  index, SQN, expected shortfall and probabilistic Sharpe. 21 of them carry a
  verdict and its threshold. Its Robustness tab redraws the trades at random to show the
  drawdown bad luck could bring, and follows expectancy through the run. There is
  also a year-by-month return grid, and results by weekday and entry hour. The
  JSON is unchanged: `qte-backtest chart <file>.json` adds all of it to an old
  report. See `docs/backtest-report.md`.
- **Coding agents can read an optional knowledge vault kept outside this
  repository.** `AGENTS.md` now says when to consult it and that code, `docs/`
  and the repository's own rules win over it. Its path comes from the
  `QTE_KNOWLEDGE_DIR` environment variable of the person running the agent; when
  that is unset nothing changes. No service reads the variable, so it does not
  belong in `.env` and an operator has nothing to do.
- **A forecast is kept and followed until the market has answered it.** Every
  scheduled forecast is stored in Postgres, graded at each close of its timeframe
  and marked with how each of its lines ended: reached, invalidated or expired,
  after how many bars, and how far price went both ways. The rule is the one the
  model states in the new optional `target` of a line, so an outcome is the label
  its training would have given it; `features` keeps what the model read. See
  `docs/forecasts.md`.
- **The message of a forecast shows what happened.** Once a level has its answer
  the picture is replaced, in the private chats and the public channels, by one
  that runs on past the forecast with the outcome marked, and the text shrinks to
  a row for each level. Nothing new is posted.
- **A position chart shows the forecasts alive on its symbol**, faintly behind the
  candles and only as far as they were known at its last bar. The broker and the
  broadcast chats get a picture with only the models `/broadcast` makes public.
  `QTE_CHART__SHOW_FORECASTS=false` switches it off.

### Changed

- **The ecosystem picture in the README is redrawn.** Every service has a torch logo in its own
  colour, QTE and the broker are the largest, and MT5 and Binance are two separate paths into
  the ingester and out of the worker (`docs/assets/ecosystem-landscape.png`).
- **The docs say that no worker is needed.** QTE and the broker are a complete
  signal service whose signals are read on Telegram, so a signal that no worker
  takes is a normal outcome. Nothing in the engine changed.
- **The strategy runner and the ingestion service are split by responsibility.**
  Slot building, the decision path, the gates, the weekend flat and ownership now
  have their own modules in `qte_strategy_engine`, and the candle outbox, vendor
  history, warm-up batches and operator control in `qte_ingestion`. No behaviour
  or log message changed; lines from the moved code carry their new logger name.
- **The instructions for coding agents cost about half as many tokens.**
  `AGENTS.md` and `CLAUDE.md` are loaded on every request, so they now hold only
  what an agent would otherwise get wrong, with one list of the actions that need
  the user's word. The table of which file owns what moved to the new
  `docs/code-map.md`, which is searched when it is needed. No rule in `AUDIT.md`
  changed, and an operator has nothing to do.
- **The forecast container now holds the engine's Postgres login** and waits for
  the migrations. Run `make db-upgrade`, then rebuild every service together: a
  runner or a bot from before this version refuses a result that has a `target`.

### Removed

- **The unused `orjson` dependency is gone.** No code imported it, and releases up
  to 3.13.0, the newest, have four open security advisories without a fix.
  Rebuild the images to drop it from them.

### Fixed

- **A lost acknowledgement no longer blocks a pair until somebody acts.** One timed-out
  send left its row `unknown` and the strategy unasked, so an open position got no
  further exit from QTE. The outbox now sends the stored signal again, unchanged: an
  entry for `QTE_RUNNER__DELIVERY_RETRY_MAX_AGE` (now 60 seconds, was 0) and never past
  `QTE_RUNNER__ENTRY_MAX_AGE`, a close for the new `QTE_RUNNER__CLOSE_RETRY_MAX_AGE`
  (one hour). `algo-trading-broker` recognises the copy by its content and opens no
  second trade. Past the window the pair stays blocked, as before. **Check `.env`**: a
  `DELIVERY_RETRY_MAX_AGE=0` copied from the old example still turns it off for
  entries; set both to `0` if the consumer is not `algo-trading-broker`.
- **One failed Redis read no longer stops the runner.** An ownership claim that could
  not be read was treated as one that was lost. The runner now holds every decision and
  delivery until it can be read, for at most `QTE_RUNNER__OWNERSHIP_READ_GRACE` (60
  seconds), then goes on where it stood with the stored shadow switch. A claim that
  another runner holds still stops it at once.
- **A NATS connection the server closed with an error is opened again.** The client
  gives up for good on errors such as a refused login or a connection limit, and the
  runner, ingestion, the forecast service and the bot then ran on without NATS; on the
  broker connection every signal failed. Each now opens a new connection and restores
  its subscriptions. See `docs/operations.md`.
- **A NATS that stays away no longer repeats the same error on every attempt.** With
  `QTE_TELEGRAM__LOG_ERRORS_ENABLED` on, each service sent it to Telegram about once a
  minute. It is now an `ERROR` once and then every five minutes, a `WARNING` in between.
- **A NATS connection attempt that fails closes its socket.** Against a server that
  accepts connections and does not answer, each attempt left one open for a while.
- **Starting the stack no longer rewrites `uv.lock`.** The lockfile still recorded
  1.0.1 after the 1.1.0 version bump, so `uv run` relocked it in every checkout.
  `make check` now runs `make lock-check` first and fails on a stale lockfile.

- **`/entries` can block a strategy while the runner is down, whatever the mount
  record holds.** The bot offered only the strategies the last
  `make strategy-mount` had recorded, so without that record a button was refused
  as out of date and the block was not stored. It now offers the mapped ones too.
- **A position opened before a restart can be managed again by its strategy.**
  After a restart the runner told a strategy only the ids of its open cycles, so
  one that keeps its own record of a trade no longer closed on its own conditions;
  the broker's stop and target were all that was left. `StrategyContext` now
  carries `open_positions` (levels and sizes, on every decision, live and in a
  backtest) and `recent_exits` (what ended inside the window, on the first live
  decision). Both are additive: a strategy that ignores them behaves as before,
  and one that keeps its own record has to read them to benefit.
- **A restart no longer loses a position that only one store kept.** The runner
  read Postgres only when Redis was completely empty, so a cache that had lost one
  of several cycles went unnoticed. It now reads both, settles every difference and
  writes the result back. It refuses to start when Postgres cannot be read.
- **Redis and Postgres are kept equal to the running book.** A new check compares
  them every `QTE_RUNNER__BOOK_CHECK_INTERVAL` seconds (300; 0 turns it off) and
  rewrites the one where a write had failed.
- **A backtest reports the stop a first target moved.** The strategy and the signal
  factory were still holding the original one.
- **The dashboard no longer understates max drawdown.** The percentage under the
  headline figure was taken of the highest equity of the whole run instead of the
  peak the fall started from, so an early drawdown shrank with every later profit.
  It now matches `metrics.max_drawdown_pct`. Re-render a kept page to correct it.
- **Smaller dashboard faults**: the equity area no longer slopes to zero after the
  last trade, a direction without winners no longer shows a loss as its largest
  profit, charts no longer block scrolling on a phone, and printing includes every
  tab and the whole trade list.
- **An entry too old for the broker is no longer recorded as sent.** The broker
  refuses a `LONG`/`SHORT` stamped more than 60 seconds from its clock and does
  not tell the producer, while the runner could still send one decided up to 120
  seconds after its bar closed, on a delayed tick, or from an outbox row recovered
  later. It then managed a position no account held. An entry older than the new
  `QTE_RUNNER__ENTRY_MAX_AGE` (45 seconds by default, `0` off) is now recorded as
  `failed` with its age and opens no cycle, on both transports and in the paper
  book. Closes go out at any age, and backtests are unchanged. If you changed the
  broker's `SIGNAL_MAX_AGE_SECONDS`, keep this below it. See
  `docs/broker-contract.md`.
- **A quiet market no longer drops the MT5 ingester feed under older nats-py.**
  Versions 2.15 and 2.16 end some idle fetches with Python's own `TimeoutError`,
  which the feed took for a lost connection and reconnected, logging a drop with
  no reason. The locked 2.17.0 no longer does this; the feed now accepts either.

## [1.1.0] - 2026-12-22

### Changed

- **Prices on a chart are written to two decimals, or two digits for a price
  below one.** A price of one or more is `3681.73`; a price below one keeps its
  first two digits past the leading zeros, so `0.00001234` is `0.000012` and a
  coin priced in millionths stays readable. One rule, `format_price` in
  `qte_shared.price_column`, now writes every price drawn on a position or a
  forecast picture: the tags, the axis ticks, a level's name, an exit. It used
  to be three to five decimals chosen from the size of the price. Two levels a
  few percent apart can now read alike, so a level is a tag of its own whatever
  it is written as. The text under a position picture is unchanged.
- **A forecast chart now carries the price column a position chart has, at
  both edges.** The axis prices are written down the left edge and again down
  the right, on both pictures, and over the right-hand ones sit the same
  coloured tags: the drawn window's highest and lowest price in grey, the last
  close in black, then every level the model named — a zone's near edge, a flat
  line, and the price each arrow points to — in the colour it was drawn in. A
  tick a tag stands over goes blank on the right alone, and levels a few points
  apart are spread to a row each. The column is one piece of shared code in
  `qte_shared.price_column`, which both pictures call, so the two cannot drift
  into looking like two products. See `docs/forecasts.md`.
- **Position and forecast charts reach back over far more of the cached
  history.** A position chart now shows the six hundred bars before the entry on
  every timeframe, counted in bars rather than in wall-clock hours, so a weekend
  costs it nothing; it used to show between one and thirty days depending on the
  timeframe. A forecast chart reaches up to six hundred candles instead of three
  hundred, and an old zone now pulls the window back just as far as an old
  pattern does. Past three hundred candles both pictures are drawn wider rather
  than with thinner candles, until they reach the size Telegram scales a photo
  down to, so the extra history costs pixels and not legibility. A forecast
  chart also takes forty zones instead of ten, which is what lets a model draw
  the whole book of levels it is holding open. See `docs/telegram.md` and
  `docs/forecasts.md`.

### Added

- **Post chosen forecasts to public Telegram channels, steered from the operator bot.**
  Three new commands: `/broadcast on | off` is the master switch,
  `/broadcast_models add | remove MODEL | all` chooses which models are posted,
  and `/broadcast_channels add | remove CHAT_ID` sets where. It starts off with no
  model and no channel, so nothing changes until an operator opts in; a model is
  posted only while the switch is on, it is on the list and a channel is set. The
  setting is kept in Redis and read before each scheduled message, so a change
  applies to the next one without a restart. A channel gets the same text and
  picture as the private chats, never a manual `/forecast`, and a message the
  private chats receive again is not posted to the channels twice. See
  `docs/forecasts.md`.
- **Choose forecast symbols independently of ingestion.** The optional
  top-level `symbols` in `config/forecast.toml` accepts a list or a table of
  on/off switches. It covers schedules and `/forecast`. Per-model lists can
  narrow it. An empty selection pauses forecasts while the control service
  stays available. Omit the key to keep provider-based selection. Run
  `make forecast-check` to inspect subscriptions, then `make forecast-restart`
  to apply them. Series outside the local feed still need closed candles.
- **A forecast service, `qte-forecast`, that runs private models the way the
  runner runs strategies.** Repositories are mounted in the git-ignored
  `__forecasts__/` and publish models through `manifest.py`'s `load_all()`. A
  model runs on every close of its timeframe, or once a day or once a week, on
  the first close at or after a configured time. It may have several schedules,
  each for timeframes of its own, such as H1 every day and H4 every week.
  `config/forecast.toml` overrides its symbols, timeframes, schedule and parameters. Results go to
  the private Telegram chats: what a model finds on a close is one message, and a
  daily or weekly run is one message for all its symbols and timeframes. The latest of
  each series is kept in Redis. A stated probability must carry its
  baseline. The service sends no orders and has no tables. See
  `docs/forecasts.md`.
- **Its container, off until `QTE_FORECAST__ENABLED=true`.** It has its own
  memory and CPU limits, a read-only mount, its models' dependencies in its own
  image, and none of the broker, bot, vendor or database credentials. Nothing
  depends on it. `make forecast-config`, `forecast-mount`, `forecast-check` and
  `forecast-restart` manage it, and `make status` reports it as a warning at
  worst. A model repository deploys like a strategy repository:
  `make forecast-mount FORECAST=<name>` installs one repository's dependencies
  (every one when `FORECAST` is unset), and `make restart` rebuilds and recreates
  the forecast container along with ingestion and the runner while the service
  is on. `make forecast-mount` also audits what it mounts, as `make strategy-mount`
  does: it records one verdict per model in `__forecasts__/forecasts.toml`,
  `make forecast-requirements` freezes only repositories with a passing model, and
  the service leaves out a model that failed. `make forecast-audit FORECAST=<name>`
  prints the verdict alone. A repository whose `manifest.py` will not import is
  recorded as `"manifest.py" = false` rather than as an empty table, so it is
  not mistaken for one that publishes nothing and is not imported on every
  start; `make forecast-check` lists what the record left out as `Left out:`.
- **`/models` in the operator bot** lists each mounted forecast model repository
  as a box: the build its `BUNDLE_VERSION.json` records and the models it
  publishes, each marked as passing or failing its audit. It reads the disk, as
  `/strategies` does, so the bot container mounts `__forecasts__/` read-only.
- **`/forecast MODEL SYMBOL` in the operator bot** runs a model on request, with
  its parameters written as `name=value`; `all` stands for every model or every
  symbol, and bare, it lists the models and what each one takes.
- **Forecasts come with one picture per symbol.** A model may describe a chart
  in its report: turning points, levels, price zones, and up to two arrows to
  where price could go next, each with its chance and its baseline. The service
  draws the charts of every model on that symbol in one picture, a column per
  model from the longest timeframe down, and sends it with the scheduled message
  and in answer to `/forecast`. It carries the same watermark as a position
  chart. The forecast image installs the `charts` extra for it.
- **`QTE_TELEGRAM__ATTACH_FORECASTS`** (off by default) adds to a position's
  private message the forecasts in force on its symbol when it was opened.

### Changed

- **The forecast service says what it ran, and the libraries stop flooding the
  log.** Each scheduled run logs its model, series, line count, candle count and
  duration at INFO, and each message logs its delivery status, so a model that
  ran and found nothing is told apart from one that never ran. `matplotlib` and
  `httpcore` are held at WARNING even under `QTE_LOG_LEVEL=DEBUG`; they wrote about
  250 and ten lines per chart and request into files that are never pruned.

### Fixed

- Scheduled forecasts now check each Telegram delivery, isolate rejected album
  photos and record incomplete sends without replaying confirmed parts.
- The forecast service handles Windows shutdown signals and ignores unclosed,
  future and expired bars. Manual replies identify the feed and flag stale data.
- **The test suite runs again with `redis` 8.2.** `fakeredis` 2.38 could not
  build its fake client on top of `redis` 8.2.0 and raised an `AttributeError`,
  so every test that uses a fake Redis failed. The development dependency is
  now `fakeredis` 2.41 or newer. Nothing a service installs has changed.

## [1.0.1] - 2026-12-18

### Added

- **A single-target trade has its own exit: action `TP` and entry field `tp`.**
  A strategy with one full-position target sets `tp=` on its entry instead of
  `tp1`/`tp2` and, if it closes there itself, answers from a new optional
  `tp()` method (asked after `tp1`, before `tp2`). The factory adds no partial
  share or break-even move to such an entry and refuses one that names `tp`
  together with `tp1` or `tp2`. `TP` is terminal: it closes whatever is left,
  as `TP2` does. The bracket watch and the replay book a fill of the target as
  `TP` (exit reason `TP`, diagnostic `TP_NEVER_REACHED`); Telegram, the position
  chart and the dashboard draw it. `signals`, `open_positions` and
  `backtest_trades` gain a `tp` column (migration `f7c4e2a9b318`). The legacy
  spelling — `tp2` with `tp1 = None`, closed as `TP2` — is still accepted. The
  broker and the worker must know `TP` before a strategy sends it.

### Changed

- **Exit charts show the last action beside the trade side.** The icon,
  action and exit path are green for a positive price gain, including a
  stop moved into profit. They are red for a loss or break-even.

- **Every list the Telegram bot shows is paged to one phone screen.** A bare
  `/flat` (and `/prevent`, `/allow`, `/warmup`, `/flush`, `/demo`) printed every
  symbol and strategy into one message that grew with the mount, and the other
  listings each split their own way or not at all. All of them now go through
  `qte_bot.pagination.Paginator`: pages sized to an iPhone 14 Pro, counted in
  the lines the phone draws, turned in place with Prev/Next. Turning a page
  never repeats the command; after a bot restart the button says the list has
  expired. `/closed` shows 8 rows a page instead of 10, and `/strategies` lists
  every published strategy instead of counting those past the fortieth. What
  `/flat`, `/demo` or `/warmup` refused or failed is now listed first and
  counted under every page, so it cannot wait unseen behind Next.

### Fixed

- **Broker close charts use the recorded exit.** A live chart worker can
  redraw the broker's picture on `CHART_REDRAW` when the inferred exit
  differs. Inferred closes recheck unresolved cached delivery outcomes
  and accept the live `sent_pending` checkpoint.
- **Inferred stop and target closes now replace the entry chart.** The
  runner sends the exit picture to the broker for a delivered entry even
  when its own chats are disabled. It can recover entry levels from the
  signal audit after cache expiry. Linux startup also prepares the chart
  directory for the runner's local PNG copies.

- **The broker contract no longer says the broker rests `tp1`.** The worker
  rests the stop and one target (`tp`, else `tp2`); `tp1` runs only on a `TP1`
  signal, which QTE does not send for a fill its bracket watch infers. The
  document now says so, and names the gap that leaves on two-target cycles.
- **A short's resting stop and targets are judged on the bar's own ask.** MT5
  bars are bid prices and a short's bracket orders are buys, filled at the ask;
  the runner made up for it with a flat margin of 3 basis points, about 15
  points on US30 against a spread of ~1.3, so a target the broker had filled
  stayed open in QTE's book. Every MT5 bar already carries its smallest spread,
  in points: QTE now keeps it on the candle in price units (`Candle.spread`,
  optional; each symbol's point in the MT5 plan's new `[provider].points`), also
  through the history a backfill asks for, and the bracket watch books a short's
  target when `low + spread` reaches it and its stop when `high + spread` does.
  Longs are unchanged. A bar without a spread (stored before, or a symbol with
  no point) keeps the margin rule, now with per-symbol distances sized to what
  each account quotes (US30 4.0, USTEC 2.5, US500 1.0, XAUUSD 1.0); the bps
  default stays for anything else. A configured point the prices are not
  multiples of is reported and its spread dropped.
- **A cycle the broker's stop or target closed now leaves QTE's book.** QTE takes
  no execution feedback and a strategy sends nothing when its own bracket
  fills, so a cycle left the live book only when QTE itself sent a close: every
  one a resting SL, TP1 or TP2 filled stayed open in the runner, Redis,
  `open_positions`, `/history` and Telegram for good, while the replay dropped
  it. The runner now applies each closed bar to every open cycle's bracket with
  the fill simulator's own rule — live, caught up, kept as history, and on start
  over the bars Redis holds since a restored cycle's entry — and books the fill
  without sending anything: the cycle closes or shrinks, an `engine_events` row
  `bracket_filled` is written, Telegram marks the close as inferred, and
  `/history` lists it by its fill. `QTE_RUNNER__BRACKET_WATCH=off` disables it.
  The cycle record gains an optional `bracket_checked_through`; no migration.
  One departure from the simulator: a short's target is a buy filled at the ask
  while the bars are bid, so it is booked only once the bid clears it by a spread
  margin (`QTE_RUNNER__BRACKET_SHORT_MARGIN_BPS`, 3 by default, or a price
  distance per symbol in `QTE_RUNNER__BRACKET_SHORT_MARGINS`). A target reached
  inside the margin is logged and left open.
- **A strategy's exit can no longer re-close what its bracket already took.**
  The signal factory now refuses, in the replay and live alike, a close that
  names a cycle no longer open — it went out with the strategy's own unscaled
  size for a position the broker had already closed — and a second `TP1` on a
  cycle whose `TP1` already filled, which closed another share of a position
  the broker had already reduced. Both are dropped with a warning, as every
  refused intent is.
- **A redeploy no longer strands the ingestion ownership claim and refuses every
  container that follows.** `data-ingestion` carried no `stop_grace_period`, so
  Docker killed it ten seconds into a shutdown that cancels the flush and
  history tasks, closes every history source, stops the feeds and announces the
  stop to Telegram before it releases its Redis claim — the release never ran.
  The claim is deliberately permanent, so it survived the teardown in Redis and
  then refused every new container with `Ingestion ownership is already held in
  this Redis namespace`, a crash loop that only an operator's `make owner-clear`
  could end. It now has the same 60s period the runner has, and `make down`
  pre-stops every claim holder on that timeout rather than the runner alone —
  addressed by project name, `down` cannot read `stop_grace_period` out of the
  compose file, so a longer period there was a promise nothing kept.
- **`make start-prod` now sees a stale ownership claim instead of deploying into
  the crash loop.** `owner-preflight` reads the claim from Redis and pings NATS
  for a process answering for it, but it ran before `docker compose up` — on the
  `make stop` → `make start-prod` redeploy both were down, so it printed
  `ownership not checked` for every claim and exited 0, and the guardrail never
  fired in the one flow that produces the problem. It now brings `redis-cache`
  and `nats` up first and waits for them. It still never blocks on a dependency
  it could not reach, and still reports nothing it could not verify.

## [1.0.0] - 2026-12-06

### Added

- **A position chart under each cycle's Telegram message.** At the entry the
  runner draws the bars leading up to it (M5 one day, M15 three days, H1 one
  week, H4 two weeks, D1 one month, or what Redis holds) with the entry, stop
  and targets as dashed levels and a price column carrying every level and the
  window's extremes; at the close (`TP2`, `SL`, `R_SL`, `FLAT`) it redraws the
  trade with a dashed entry-to-exit path, green for a target and red for a
  stop, and replaces the entry picture in place (`editMessageMedia`). An entry
  that has left Redis starts the path from the chart's corner. The image is
  replied in QTE's own chats, published to the broker on core NATS
  `CHARTS.<strategy>` (accepted cycles only), which attaches it to its public
  and private broadcast message as a photo, and written to `data/chart_png/`. Drawing runs on its own worker and
  in a thread, never on the signal path, and a picture ready before its
  message waits and retries. New `charts` extra (mplfinance, installed in the
  strategy-runner image), `QTE_CHART__*` settings, and `make demo-chart`, which
  fakes a position over synthetic bars and sends both charts everywhere.

### Fixed

- **A cycle id with a letter past `F` no longer loses the trade in silence.**
  `signal_uxid` was validated against `[0-9A-Z]{16}`, wider than the
  `[0-9A-F]{16}` the broker accepts. Ids QTE mints itself are a slice of a UUID4
  and were never affected, but a strategy minting its own could produce one the
  broker refuses — and on the NATS transport that refusal is invisible here:
  JetStream acks the publish, so the outbox records `sent` and the cycle is
  opened, while the broker terminates the envelope as an invalid payload and no
  worker ever receives the trade. Every close of that cycle then goes the same
  way. The pattern is now hex, the error message says so, and
  `tests/test_broker_contract.py` pins the character set against the broker's
  own validator. A strategy that mints a non-hex id now has its intent dropped
  with a logged reason instead.
- **A signal carries the close of the bar it was decided on, not its open.**
  A bar is keyed by its open time, so every bar-driven signal went out already
  one whole timeframe old. The broker replays recent signals to a worker that
  reconnects and the worker drops anything older than its retry window — 60
  seconds by default — measured on this field, so a missed M15 signal (900
  seconds old at birth) could never be caught up: the one safety net under the
  broker's at-most-once fan-out to workers never fired. Both drivers now stamp
  the bar's close, so a backtest still predicts the payload the broker receives,
  and the `make demo-signal` drill stamps it too. `StrategyContext.now` is
  deliberately unchanged — it stays the bar's open time, which is what the frame
  is indexed on and what the weekend-flat gate is calibrated against in both
  drivers, so no strategy changes behaviour and no backtest result moves. The
  tick path already carried the tick's own time and is untouched.
  Two consequences worth knowing. A stored position's `opened_at`/`updated_at`
  are seeded from this field, so the stale-position flush
  (`QTE_RUNNER__STALE_POSITION_MAX_AGE`) now ages an entry from one bar later.
  And because the broker keys its de-duplication on a digest of the whole
  payload, an ambiguous outbox row staged before this change and resent after it
  is a new alert to the broker — reconcile anything left unsettled before
  deploying.
- **`FLAT` is documented as what the worker actually does with it.** The broker
  contract and the architecture notes both described it as "close everything on
  this strategy". The worker scopes it to the `(strategy, symbol)` the payload
  names and, where it tracks positions per cycle, to the single ticket the
  payload's `signal_uxid` resolves to — the same scope as `TP2` or `SL`, not a
  wider one. The contract also now names the deployment precondition for
  stacking cycles on one pair: the worker only makes `signal_uxid` part of its
  position key with `FOREX_ALLOW_MULTI_POSITIONS_PER_SYMBOL` on, which is off by
  default, so the ids QTE sends are necessary but not sufficient. And it records
  that `StrategyContext.now` stays the bar's open time while the payload's
  `timestamp` is its close, which is deliberate rather than an inconsistency.
- **Only one ingestion may own a Redis namespace.** Two `data-ingestion`
  processes on one namespace did not split the work, they lost it: they drain
  one candle outbox whose lock is process-local, and they bind one durable MT5
  consumer that hands each of them a different half of the bars. Ingestion now
  takes a non-expiring `data-ingestion:owner` claim before it touches any
  candle state, on the same terms as the runner's — a refusal otherwise, the
  same automatic reclaim for a restart of the same container
  (`QTE_INGESTION__RECLAIM_OWN_CLAIM`, `QTE_INGESTION__INSTANCE_FILE`), and the
  same `ownership_refused` / `ownership_reclaimed` / `ownership_retained`
  events. Redis closes last on shutdown, after the bus, so the claim is
  released only once nothing of ours can still publish.
- **The candle outbox acknowledges what it published, not a count.** The drain
  removed its batch with a positional `LTRIM`, which was safe only under its
  own process-local lock; a second writer made both drains trim the same
  length, so the second deleted the batch behind the first — closes the staging
  watermark can never admit again. The acknowledgement now compares the outbox
  head against the bytes that went out and removes nothing on a mismatch,
  logging `The candle outbox head changed under this drain` at `ERROR`. The
  batch is published again instead, which the runner drops by candle open time.
- **A Telegram cycle's message id is stored as soon as the message is sent.**
  Every id was written once at the end of the delivery, and the write was
  allowed to fail silently, so one Postgres hiccup after a successful send lost
  the id — and the next action on that cycle sent a second message instead of
  editing the first. A failed write is now reported at `ERROR`, naming the
  duplicate it will cause.
- **The history cache is written atomically.** `to_parquet` wrote straight onto
  the cached file, so a process killed mid-write left a truncated one — and
  because a merge reads that file back and an unreadable one reads as empty,
  the next fetch silently replaced the whole cached range instead of extending
  it. The write now goes to a staging file and is moved onto the target, and a
  cache that cannot be read is reported before it is rebuilt.
- **The decided-bar watermark cannot move backwards.** It was a plain `SET`,
  monotonic only because its four callers happen to feed bars oldest first. A
  mark nudged backwards would reopen a window the runner has already decided
  on, so the stored value is compared first. A mark dated after now is the
  exception and is always replaced: a synthetic feed running ahead of the clock
  leaves one behind, nothing deletes this key, and treating the poisoned value
  as merely "newer" would make it permanent. An unreadable mark is replaced
  with a warning.
- **Quarantining an undeliverable candle is one atomic step.** The move to
  `outbox:candles:dead` and the trim that caps it were two commands, so a crash
  in between left the list over its limit until the next quarantine.

### Changed

- **`qte-control owner` takes a `--service`.** It read and cleared the runner's
  claim only, so the pre-deploy `owner check` — which exists so that a refused
  start does not surface as a crash loop long after the build — could not see
  ingestion's new claim, and the only documented remedy for one was a raw
  `redis-cli DEL`. `status` and `check` now cover every claim by default,
  `clear` takes one service at a time (`make owner-clear SERVICE=ingestion`),
  and clearing ingestion's records an `ingestion_owner_cleared` event.
- **`container_instance_token` moved to `qte_shared.instance`.** Both the
  runner and ingestion claim a namespace with it now, and a service may not
  import a sibling.

- **Backtest drawdown, streaks and the equity curve follow the order trades
  closed.** They walked the trades in the order they were opened, so with
  several cycles open at once a later entry that closed first was booked last:
  the max drawdown, the longest losing run and the dashboard's curve and
  streaks could all come out wrong, and `period_end` (which also scales the
  Sharpe ratio) was the close of the last trade *opened* rather than the last
  one closed. They now step in exit order, ties kept in entry order; each curve
  point keeps its trade's number from the table, and `period_start` is the
  earliest entry. A trade whose `closed_at` is still null because it holds
  size is dated by its newest filled leg rather than by its entry, so the
  dashboard and the stored metrics cannot order the same run differently; the
  P&L-by-period buckets and the CAGR span read that same instant. Reports of
  strategies that stack cycles are worth regenerating.
  `docs/backtest-report.md` now states that `metrics.equity_curve` steps in
  close order while `trades` is listed in entry order, so the two are not to
  be zipped.

### Security

- **Two vulnerable transitive dependencies are upgraded in `uv.lock`.**
  `certifi` 2026.7.22 → 2026.11.20 (GHSA-6q48-6c7w-9gw2, critical): the older
  bundle trusts emSign root CAs whose intermediate CA keys were compromised, and
  it is the trust store of the HTTP client that reaches Tiingo, the Telegram Bot
  API and the broker's HTTP transport. `Mako` 1.4.1 → 1.4.3
  (GHSA-5639-2j2p-m4mx, CVE-2026-102991, medium): a path traversal through a
  drive-letter URI on Windows in `TemplateLookup`; it arrives with Alembic and
  nothing here imports it. No constraint in `pyproject.toml` changes, and the
  images pick both up on their next build.

## [0.1.2] - 2026-11-08

### Fixed

- **A candle close staged during a NATS outage is no longer lost to a
  restart.** nats-py buffers a core publish while it reconnects and returns as
  if it had gone, and the outbox removed the close on that return — so a
  container restarted before NATS came back lost every close staged since. The
  outbox now holds its closes while ingestion has no connection, and removes
  one only after the server confirms the publish
  (`QTE_INGESTION__PUBLISH_CONFIRM_TIMEOUT`, default `5` seconds) — one round
  trip per batch of up to 100 closes. A publish or confirmation that fails
  leaves the batch staged for the next flush interval, at start-up too, rather
  than stopping ingestion; the hold is logged when it starts, when its reason
  changes, and about once a minute while it lasts. A staged entry that can never be published moves to
  `outbox:candles:dead` with an `ERROR` instead of blocking every close behind
  it.
- **An ambiguous HTTP delivery is `unknown`, not `failed`.** On
  `ALGO_BROKER__TRANSPORT=http`, a connection dropped after the request was
  written, and any 5xx (a proxy's 502 or 504 included), may have reached the
  broker; they now go through outbox reconciliation, so a close the broker took
  is no longer kept open locally and an entry is not offered again. A refused
  connection and a 4xx stay `failed`. A payload that fails validation is
  reported `failed` instead of raising and blocking its pair.
- **`/prevent` pauses tick decisions too.** A strategy overriding `on_tick` was
  still asked about ticks — entries included — on a paused pair.
- **A failed `QTE.signal.emitted` mirror no longer cuts a bar short.** The
  signal had already gone to the broker; the exception skipped the rest of that
  bar's intents and the weekend `FLAT`. It is now a `WARNING`.
- **`/flat` works before the first bar after a restart.** It refused a pair
  whose window was still empty; the audit price now falls back to the entry's,
  as the stale and orphan closes already did.
- **A control request is always answered.** An unknown action, a payload that
  is not a JSON object, or a handler that raised left the caller to wait out
  its timeout; the runner and ingestion now reply with a `control_error`. The
  bot, `make status` and `qte-control ping` read such a reply as a service that
  is down, never as an answer — a `flat` refusal that is the handler's own
  `error` is still shown as one.
- **`ensure_stream` no longer mistakes a timeout for a missing stream**, and
  the MT5 core-NATS consumer reconnects the moment its connection closes rather
  than on a one-second poll. `qte-control owner clear` reads its confirmation
  off the event loop.

- **A Telegram position message spells its timeframe again.** The cycle stores
  the timeframe as the broker contract spells it — bare minutes — so the header
  read `SHORT XAGUSD (15)` instead of `(M15)`. It is now rendered through the
  canonical label, and a spelling nothing recognises is shown unchanged rather
  than raised.

### Changed

- **A strategy document's latest report now links a `final/` dashboard.**
  AUDIT.md rule 8 (digested in `AGENTS.md`) makes the latest-report line of
  every `docs/concepts/<strategy>.md` point at the HTML dashboard kept in
  `data/reports/YYYY-MM-DD-<topic>/final/`, created when it is missing, and
  requires that page to be rewritten with the winning run whenever the chosen
  build moves during a session — a re-tuned default, another option, a
  different candidate. Per-run dashboards still sit beside their own JSON
  (rules 5 and 6); `final/` is the copy that says which one became the book.

- **The strategy runner is split into a coordinator and four collaborators.**
  `StrategyRunner` keeps the lifecycle, the ownership claim, the slots and the
  decision path; the signal outbox (`delivery.py`), restore, stale flush and
  orphan settlement (`recovery.py`), warm-up and catch-up (`history_sync.py`)
  and the control plane (`control_plane.py`) are objects of their own that
  share one `RunnerContext`. `StrategySlot` lives in `slot.py` and is still
  importable from the runner. No behaviour changes apart from the fixes above;
  ownership is now checked once per intent rather than twice.
- **Outbox statuses are a `DeliveryStatus` enum with a transition table.**
  `mark_delivery` writes only the moves the table allows and reports any other
  as a failed write, which keeps the pair blocked for reconciliation. The
  stored strings are unchanged, so there is no migration.
- **One weekend entry gate for both drivers.** The runner's bar and tick paths
  and the backtest replay now call the same `gate_entries`, instead of three
  copies of the rule. `IngestionService` takes its collaborators through its
  constructor, and Ruff's `BLE` rule now requires a reason on every
  `except Exception`.
- **The README is a landing page; the operator guides moved to `docs/`.** It
  went from about 71 KB to 10 KB and now holds the quick start, the
  architecture diagram, the core concepts, the everyday commands and an index
  of `docs/`. Its long sections became eight guides —
  `docs/strategies.md`, `docs/mapping-and-sizing.md`, `docs/backtesting.md`,
  `docs/mt5-ingester.md`, `docs/telegram.md`, `docs/tailscale.md`,
  `docs/operations.md` and `docs/deployment.md` — while the transport
  comparison joined `docs/broker-contract.md` and the case for the simulator
  joined `docs/simulator.md`. No behaviour changes; links into the old README
  anchors need the new file. Two statements were corrected on the way: a
  backtest **stacks** a second entry beside open cycles rather than rejecting
  it, as the runner does, and the operator bot has thirteen commands, not ten.
  The strategy audit's fix hint now points at `docs/strategies.md`.
- **LONG and SHORT read as a green and a red square** in the lifecycle message
  (`🟩` / `🟥`) in place of the two chart glyphs, which were hard to tell apart
  at a glance. Dots were tried first and dropped: the flags, the service
  UP/DOWN notices and the dashboard's severity badges are circles too, so a
  green dot said nothing about being an entry. The squares are only ever an
  entry. `broker/helpers/emoji_constants.py` in `algo-trading-broker` mirrors
  this table and has to make the same change for one trade to read the same in
  both messages. The Markdown report and the HTML dashboard keep their `L` /
  `S` column, which takes its colour from the theme.
- **Every glyph is named in one place**, `qte_shared.emoji_constants`, and
  resolved through the `emoji` package — the table `algo-trading-broker`
  already kept as `broker/helpers/emoji_constants.py`. They were literals in
  seven modules, which is how the entry icon came to be spelled three ways.
  The lifecycle message, the operator bot, the service UP/DOWN and ERROR
  notices and the backtest dashboard's severity badges all read from it, and
  an unknown name now fails at import rather than reaching a chat as
  `":name:"`. New production dependency: `emoji`, a core one because
  `qte_shared.notifications` imports it. `qte_bot.tables` keeps its `✓` and
  `✗`: those are text marks, one cell wide, and an emoji would break the
  column alignment the table exists for.

### Added

- **Each strategy's concept document now names its newest artefacts.** A
  reporting backtest rewrites one machine-owned block at the bottom of the
  replayed strategy's `docs/concepts/<strategy>.md` in the mounted strategy
  repository: what was replayed and over which period, a headline of trades,
  win rate, longest losing run, net result and maximum drawdown, and links to
  the JSON, the Markdown and the HTML dashboard it just wrote, plus the newest
  write-up under `data/audits/` that names the alias. Everything between the
  `QTE-LATEST-ARTEFACTS` markers is generated, carries a "do not edit" notice
  and is replaced wholesale; everything outside them is never touched. The
  document is matched by the alias it opens with rather than by a filename
  convention, and a missing mount, a missing document or an unwritable file is
  logged and stepped over, never raised into a finished replay.
  `--no-doc-reference` skips it for a run; `make doc-reference [STRATEGY=]
  [REPORT=x.json]` seeds the block or fills it from a report written earlier.
  New: `qte_backtest.doc_reference`, the `doc-reference` subcommand and
  `QTE_ENGINE__AUDITS_DIR`.

- **Three more commands on the operator's Telegram bot: `/demo`, `/mapping`
  and `/provider`.**

  - **`/demo all | STRATEGY`** runs the drill below from the chat: it drives
    each mounted strategy over the same ideal candles `make demo-signal` uses
    and publishes what comes out on the broker's drill subject, so the broker
    answers with a Telegram card and commands no worker. The report tells
    apart the three outcomes an operator acts on differently — an envelope
    that did not leave, a strategy that *raised* while being driven, and a
    strategy that merely declined every regime and got the synthetic
    fallback. The strategy names it offers come from the `__strategies__/`
    mount, not from the runner, because the drill loads the strategies off
    disk itself; and one bot process runs one drill at a time, since two would
    drive the same strategies and double every card in the channel. It runs in
    the bot and not in the runner on purpose: driving a strategy over four
    regimes is seconds of CPU per pair and the live loop must not spend them.
    Nothing is written to Redis, Postgres or the outbox, so a running runner is
    untouched.
  - **`/mapping`** reads `config/strategies_mapping.toml` back: every pair,
    the parameters it runs with, and the per-strategy defaults underneath
    them. A table that is absent and a table that maps nothing read
    differently, because they are different instructions — no table means
    every strategy keeps the symbols it declares on itself, an empty one means
    trade nothing.
  - **`/provider`** reads each `config/data_providers/<provider>.toml` back:
    the symbols that provider feeds with their market and timeframes, and its
    own `[provider]` knobs. One message per provider, since each reads its own
    file and a merged view loses the knobs. No credential can appear — the
    parser drops every credential-shaped key as it reads the file.

- **`make demo-signal` — one open cycle from a real strategy to the broker, for
  the drill.** It answers a deployment question rather than a trading one:
  given data a strategy would act on, does a signal still make it all the way
  out of the engine and into the broker's Telegram notification? Every hop a
  live signal takes after the strategy is exercised with the pair's own
  configuration — the mapping table's params and risk, the strategy's warm-up
  and timeframe, the bracket, the risk sizing, the broker envelope.

  - It publishes on the broker's **`SIGNALS_DEMO.<strategy>`** subject
    (`ALGO_BROKER__DEMO_SUBJECT_PREFIX`, `Subjects.broker_signal_demo()`),
    which the broker answers with a Telegram card and nothing else. A
    different first token, not `SIGNALS.DEMO.*`, on purpose: the broker's
    JetStream stream captures `SIGNALS.>`, so a demo one token deeper would
    land in the very buffer its worker fan-out drains.
  - `make demo-signal` fires every mounted strategy in turn, on the first
    symbol each is mapped to; `STRATEGY=` and `SYMBOL=` narrow it.
    `qte-control demo-signal [--strategy] [--symbol]` is the same thing. One
    envelope that does not reach the broker is reported against that pair
    (`NOT DELIVERED`) rather than discarding the pairs that did get out, so a
    NATS drop mid-run does not leave the operator guessing which cards reached
    Telegram. A failure the drill cannot report around — an unreachable broker,
    a mistyped `--strategy` — prints one line, like the rest of `qte-control`.
  - **Ideal data is searched for, not assumed.** A strategy may be
    trend-following or mean-reverting, so four synthetic regimes are replayed
    — a clean trend each way and an exhaustion reversal each way — and the
    first entry one of them produces is what gets published. A strategy that
    enters on none of them still gets a payload: the drill falls back to a
    synthetic entry priced off the last bar and says so on the console, since
    what is being tested is the transport. Declining is not an error and exits
    `0`; a strategy that **raised** while being driven is reported as `RAISED`
    and exits `1`, because a crash on a frame of plausible bars is a crash the
    runner would hit on a real one.
  - It writes nothing. No Redis, no Postgres, no delivery outbox, no cycle
    remembered — the `SignalFactory` it builds through is a throwaway — so a
    running runner's own positions are untouched. Shadow mode is ignored for
    the same reason: the subject is what keeps orders away from a worker, and
    a drill that stayed silent in the mode most deployments sit in would
    never be run.

- **`dynamic_risk` — sizing each entry at the risk its strategy states.** A
  pair whose mapping sets `dynamic_risk = true` is sized at the `risk_percent`
  the strategy puts on each entry instead of the pair's own, so a strategy can
  risk less on a setup it trusts less and more on one it trusts more. The entry
  is sized at the lowest of what the strategy stated, the pair's
  `max_risk_percent` and `QTE_ACCOUNT__MAX_RISK_PERCENT`. The pair's ceiling
  defaults to its own `risk_percent`, so the switch alone can only lower risk;
  the account ceiling covers every pair, dynamic or not, and `0`, the default,
  leaves it off. Both mapping keys are read strictly and stay off the payload's
  `inputs`: a `dynamic_risk` that is not a bool, or a `max_risk_percent` that is
  not a finite number or sits below the pair's `risk_percent`, stops the pair at
  startup instead of trading it some other way. A stated risk that is not a
  finite number is refused on every pair, and on a dynamic pair so is one that
  is not positive; it is never sized at a default. The backtest and the runner
  share the path, so `--param dynamic_risk=true` replays what the runner would
  send. Backtest reports gain keys without a schema bump — `schema_version`
  stays `1.0`, because the addition is purely additive and a reader written
  against `1.0` is still correct: every trade carries the `risk_percent` it was
  sized at and `run` gains `dynamic_risk` and `max_risk_percent`; R-multiples
  are per unit and unchanged. Rows written by `qte-backtest run --persist` do
  not carry the per-trade figure yet.

- **`DISABLED` — switching one strategy off from its own repository.** A
  manifest may expose a third optional hook, `load_disabled()`, returning the
  aliases its repository keeps (code, tests, documents) but has taken out of
  service — by convention a `DISABLED` table beside `ALIASES`, the same shape, so
  moving a line between the two is the switch. The loader never instantiates those
  strategies and records them (`StrategyLoader.disabled_by_repository`,
  `read_strategy_directory()`); the backtest refuses one by name; the audit lists
  each as `[ off]` and counts it (`counts.disabled`, `disabled` in the JSON)
  without a finding; a mapping table that still names one fails as
  `mapped-to-disabled` rather than `mapped-to-nothing`, and the runner's `ERROR`
  says the repository disabled it. An alias in both tables, or a hook that does
  not read, fails the audit and is not loaded — an unreadable off switch stops
  the whole repository. `_boilerplate` and `qte-signal-simulator` carry the hook
  with an empty table as the pattern to copy; `SKIPPED_REPOSITORIES` still skips
  them as bundles. A repository without the hook disables nothing. Existing positions remain
  protected while their pair is still mapped; removing the mapping makes them
  eligible for the startup orphan settlement described below.

- **`/strategies` — the build deployed in each strategy folder, from Telegram.**
  The bot scans `__strategies__/` and answers with one box per strategy
  repository: the stamp from the `BUNDLE_VERSION.json` at the folder's root
  (`version`, `built_at`, `branch`, `commit`, `tree`, `content`, `mode`,
  `dirty`) and every strategy the mount record lists for it, each marked as
  passing or failing its audit. A folder without the file is listed all the
  same, with the version blank; an unreadable one is flagged in its box. The
  two template folders (`SKIPPED_REPOSITORIES`) are never listed. It reads the
  mounted directory, so it answers with the runner down and reports what is on
  disk, not what the runner has loaded — `/runner` still answers that. A mount
  too large for one message is split across several. `_boilerplate` and
  `qte-signal-simulator` now carry an example `BUNDLE_VERSION.json`, and the
  README documents where the file lives and what its keys mean.

- **Account-wide open-position ceiling** — `QTE_ACCOUNT__MAX_OPEN_POSITIONS`
  limits the runner's open cycles across every strategy and symbol together;
  `0`, the default, keeps entries uncapped. Entries in flight reserve capacity
  so concurrent pairs cannot both take the last slot. Excess entries are
  refused before broker delivery, logged at `WARNING`, and recorded as
  `entry_refused_account_full`; closing signals remain unaffected by the
  ceiling. Set this to match the downstream account limit: it counts the
  runner's own book, not broker-confirmed or manually opened positions.
  Backtests remain unchanged, so enabling the ceiling can make the traded book
  a subset of the replayed one.

### Changed

- **The payload's `risk_percent` is the one the quantity was sized at.** A
  strategy's stated value used to reach the broker while the quantity was sized
  at the pair's own, so a worker that sizes from `risk_percent` itself could
  open a different position from the one QTE sized and recorded. Every entry
  now states the figure it was sized at, and every close restates its cycle's
  figure whatever the strategy puts on the close. A pair that has not opted in
  to `dynamic_risk`, and whose strategy states a `risk_percent` other than the
  pair's, now sends the pair's with a `WARNING`; a strategy that states the
  pair's own value sees no change.

- **Port-only params stay off the payload when a strategy echoes them.**
  `warmup`, and now `dynamic_risk` and `max_risk_percent`, were removed only
  from the pair's params, so a strategy that reports its own params through
  `intent.inputs` handed them to the broker anyway. The filter now applies to
  the merged `inputs` of the signal.

- **Contributors update `changelog.md` before a PR is opened.** New rule 7 in
  `AUDIT.md`, digested in `AGENTS.md`: the entry goes under `## [Unreleased]`,
  which is created when it is missing.

- **Age no longer closes a position; the mapping table does.**
  `QTE_RUNNER__FLUSH_STALE_POSITIONS` now defaults to `off`. A strategy that
  holds a cycle until its own exit condition is met can be right to carry one
  for days, and the outage the window was meant to catch — overnight, a
  weekend, a host that needs hands — outlasts any window worth setting, so the
  old default closed positions that were still correct. Nothing is lost by it:
  every transition is already written to Redis *and* to `open_positions`, and
  the runner reloads the cycle from either on start. Set the variable to
  `warn`, or to `close` with `QTE_RUNNER__STALE_POSITION_MAX_AGE` (back to
  `3600`), for the old age-gated behaviour.

  In its place, **an open cycle the mapping table no longer claims is closed on
  start** — a strategy dropped from a symbol's `strategies` list, or a symbol
  carrying `enabled = false`. Nothing decides on those and their size is still
  charged against the account on every later sizing.
  `QTE_RUNNER__CLOSE_ORPHAN_POSITIONS` (`off`/`warn`/`close`, default `close`)
  sends one `FLAT` per cycle through the durable outbox, recovering the
  timeframe the broker payload needs from the `signals` row that opened it, and
  clears Redis and Postgres only on a confirmed send — so a `FLAT` the broker
  rejects over a closed weekend is retried at the next start. A pair the table
  **still** claims is reported and never closed, however long its slot has been
  missing: that is a strategy that failed to load or a repository that is not
  mounted, and a half-mounted `__strategies__/` must not flatten the book. With
  no mapping table at all nothing is closed. An orphan whose earlier delivery
  remains unreconciled is left open without sending another command; recovery
  keeps that pair blocked across restarts, including an `unknown` FLAT result.
  Previously such a row was only
  logged as an error, on the mistaken grounds that no timeframe could be
  recovered for it.

- **Skip reference and simulator bundles during discovery and audit** —
  `SKIPPED_REPOSITORIES` in `qte_shared.strategies.plugin_loader` excludes
  `_boilerplate` and `qte-signal-simulator`, preventing their unused-strategy
  warnings from blocking strict startup. Remove a name from the set to load
  and audit that bundle again; its clone and mount verdict remain intact.
- Update the README and broker/simulator documentation to describe the
  account-wide ceiling, bundle exclusions, and existing support for multiple
  trade cycles per strategy/symbol pair.


### Fixed

- **A Redis connection the container network dropped is detected instead of
  waited out.** The strategy runner's history sync reported `TimeoutError`
  tracebacks at `ERROR` against a server answering in 0.16ms: the client
  inherited redis-py's defaults, with no keepalive and no health check, so a
  pooled connection the bridge network had killed stayed in the pool looking
  idle until a command read from it and blocked for the whole read deadline.
  `RedisState.connect` now declares `socket_keepalive`,
  `QTE_REDIS__HEALTH_CHECK_INTERVAL` (30s) and `retry_on_timeout`, and the
  deadline itself (`QTE_REDIS__SOCKET_TIMEOUT`, 15s) is only the last resort —
  set clear of the slowest legitimate command, because a deadline that cuts a
  multi-key Lua write short turns a slow staging write into a lost one and
  ingestion has no retry loop to cover it. Applies to all six services.

- **The client talks RESP2 again.** `redis>=5.0` had resolved to redis-py 8,
  which enables RESP3 and with it maintenance notifications — a Redis
  Enterprise feature the OSS server rejects outright (`unknown subcommand
  'MAINT_NOTIFICATIONS'` on every connect). Nothing here uses RESP3, so
  `QTE_REDIS__RESP_PROTOCOL` defaults to `2` and the requirement is capped at
  `redis<9` so a resolve cannot change the client's defaults again.

- **A Redis blip in the history sync is one warning line, not a traceback.**
  The loop loses that pass and re-reads the flag five seconds later, so the
  forty-line `ERROR` was noise — and `ERROR` is forwarded to Telegram. Only
  Redis's own exceptions are treated this way: the builtin `TimeoutError` would
  also catch a history request the MT5 ingester never answered, and that outage
  must not read as Redis being unreachable at a level nobody is paged for.


## [0.1.1] - 2026-10-19

### Added

- **`make status` — every link the engine depends on, on one screen.** Prints
  the stack's containers (and the tailnet peers when `TAILSCALE_ENABLED` is
  on), then runs the new `qte-control status` inside a service container:
  Redis, Postgres, QTE's NATS, the runner and ingestion (a `ping` on each
  control subject, telling "not running" from "running and silent"), the MT5
  ingester and the broker. The last two are other machines with no ping in
  their contracts, so nothing is sent to them: the ingester is read off the
  NATS server's client list (`/connz` — is anyone subscribed under
  `<rpc_prefix>.history.<gateway>`), and the broker off its `SIGNALS` stream,
  where a consumer with no pull request waiting is a broker that is down. On
  the HTTP transport the broker's `/v1/health` is asked instead. Read-only
  throughout, endpoints are printed as `host:port` with no credentials, and
  the exit code is non-zero when any link is down. New:
  `qte_strategy_engine.connectivity`.

- **The indicator window is requested from the MT5 ingester, not replayed by
  it** — that vendor serves no history endpoint, so a stack on a cold or
  part-filled Redis used to climb one bar per close: a day and a half for 150
  bars of M15. Ingestion now sends one core-NATS request per planned series on
  `<rpc_prefix>.history.<gateway>.<SYMBOL>.<TF>` and gets every bar back in a
  single reply, merged into the stored window in one compare-and-swap against
  the per-series staging watermark — raised to the newest bar merged, never
  lowered, so a bar the stream replays afterwards is still read as the duplicate
  it is. Merged by open time with the held bar winning a tie, so a reply that
  ends behind the live stream cannot cost a newer close, and nothing it returns
  is staged, published or decided on. QTE decides which series and how many
  bars (`history_bars`, default 500); the ingester holds no warm-up setting.
  New: `qte_shared.providers.mt5.history.IngesterHistorySource`, reached through
  `Capability.RECENT_BARS` — deliberately *not* `HISTORY`, because "the newest n
  closed bars" is a window and not an archive: a backtest download still
  refuses the provider and nothing it returns reaches the parquet history cache.
  A reply for another series, or on a `schema_version` nobody listed, is refused
  rather than merged. See `examples/nats/history.{request,reply}*.json` and
  "Why the indicator window is asked for, not pushed" in `docs/architecture.md`.

- **Ingestion starts without the ingester and never polls for it** — a boot that
  finds nobody to ask logs it once and carries on with what Redis holds, rather
  than failing or retrying on a timer. The ingester announces itself on
  `<rpc_prefix>.online.<gateway>` when it is connected and answering, and again
  after every reconnect; only then does ingestion compare each planned window
  against Redis and request the ones that are short or stale, so a full, current
  window costs one Redis read and no request. The one announcement that can go
  unheard is one made while QTE's own NATS connection was down, and that is
  covered by re-checking when the connection returns — which is why
  `QTE_INGESTION__HISTORY_OFFLINE_PROBE_INTERVAL` defaults to `0`, no probe at
  all. A vendor that answers "not ready" (an MT5 terminal still logging in) is a
  different case and *is* retried, after
  `QTE_INGESTION__HISTORY_RETRY_INTERVAL`, doubling to `..._MAX_INTERVAL`. A
  symbol the vendor does not carry is refused once (`HistoryNotServed`) and not
  asked for again.

- **A gap in front of a live bar is filled before that bar is staged** — the
  ingester publishes nothing it found already closed when it started, so after
  it has been down the next close arrives with the bars in between missing and
  nothing else would ever fetch them. Ingestion now requests them first, so the
  runner never decides on a window with a hole in it. Only bars older than the
  live one are merged: including it would raise the watermark to it and the
  close would then be dropped as a duplicate of its own history. A market's own
  session break looks identical and costs one request per
  `QTE_INGESTION__HISTORY_GAP_COOLDOWN`.

- **Each long-running service writes its own daily log file** —
  `<QTE_LOG_DIR>/<YYYYMMDD>-data-ingestion.log` and `-strategy-runner.log`, at
  `QTE_LOG_LEVEL`, mounted from `./logs` by Compose and rolling at midnight
  without a restart. `docker compose logs` keeps only what the *current*
  container wrote, so recreating a service used to take the history of every
  decision with it. One file per service rather than a shared one, because both
  containers append to the same mounted directory and a shared file would tear
  their lines. Only an entry point names a service, so importing anything from
  the package — a test, a backtest, `qte-control` — still writes no file and
  creates no directory, and an unwritable directory is reported once on the
  console and otherwise ignored rather than stopping a service that is ready to
  trade. Nothing is pruned; an empty `QTE_LOG_DIR` turns the files off.

- **The `warmup_bar` reader is kept for an older ingester** — a numbered,
  replayed batch is still buffered and merged
  (`IngestionService._handle_warmup_bar`), so a gateway from before the change
  above is understood. Nothing in the current pair of services emits one.

- **`warmup` is now a mapping-table setting** — how many closed candles a pair
  collects before it may decide is no longer only a class attribute inside a
  private strategy repository. State `warmup` under
  `[strategies.<NAME>]` to move it everywhere that strategy runs, or under
  `[symbols.<SYMBOL>.params.<NAME>]` for one pair; omit it and the count the
  strategy declares stands, exactly as before. The runner and the replay
  resolve it from the same pair params (`resolve_warmup`), and `--param
  warmup=` works on a backtest, so a replay still starts deciding on the same
  bar the runner would — the report's `warmup_bars` records the number actually
  used. A count below the declaration is the operator's call and logs a warning
  naming both numbers, because what a strategy really needs is a property of
  its slowest indicator and the engine cannot measure it; a count that is not a
  positive whole number, or one above the strategy's `max_history`, stops the
  start instead, the latter because the runner's buffer could never reach it.
  The key configures the port rather than the edge, so it is kept out of a
  payload's `inputs` block and the broker contract is unchanged.

- **Recovery from a stale runner ownership claim** — the non-expiring
  `runner:owner` claim still refuses a second runner and still never fails
  over, but an unclean exit no longer has to end in a crash loop and a manual
  `redis-cli DEL`. `strategy-runner` gets `stop_grace_period: 60s`, so a deploy
  or `docker compose stop` is no longer killed ten seconds into the shutdown
  that releases the claim. A restart of the **same container** takes back the
  claim its crashed predecessor left (`QTE_RUNNER__RECLAIM_OWN_CLAIM`, default
  `true`): only the container's PID 1 qualifies, because that process knows
  every earlier one in its PID namespace is gone; a recreated container, another
  host and a host process are refused as before. New `qte-control owner
  status|clear` (`make owner-status`, `make owner-clear`) removes a stale claim
  only when no runner answers a ping, after the namespace is typed back, and
  only if the holder is still the one it showed. A refused start now names the
  namespace and the holder and records an `ownership_refused` audit event;
  `ownership_reclaimed` and `runner_owner_cleared` are recorded too, and the
  runner's ping reply carries its `owner_id`.

- **Optional Tailscale node, as a container** — the same design as
  `algo-trading-broker`, behind the same `.env` switch, `TAILSCALE_ENABLED`
  (default **`false`**). Turned on, `make start`/`up`/`dev`/`start-prod` also
  start a `tailscale` container (`tailscale/tailscale`, userspace networking,
  profile `tailscale`) that joins the tailnet as `TAILSCALE_HOSTNAME`, tagged
  `tag:engine`, and through Tailscale Serve (`config/tailscale/serve.json`)
  forwards its tailnet ports 4222 (NATS), 8222 (NATS monitoring) and 5432
  (Postgres); the Redis, Postgres and NATS host ports are then published on
  `127.0.0.1` only, so the MT5 ingester has to join the tailnet and connect to
  `nats://<TAILSCALE_HOSTNAME>:4222`. Signals go the other way through a new
  `broker-nats-relay` container (socat over the node's SOCKS5 proxy) to
  `nats://<TAILSCALE_BROKER_HOSTNAME>:4222`, and the Makefile points the
  runner's `ALGO_BROKER__NATS_URL` at it. New `TAILSCALE_AUTHKEY` (first login
  only — the identity is kept in a per-stack `*-tailscale` volume),
  `TAILSCALE_HOSTNAME`, `TAILSCALE_BROKER_HOSTNAME`, and `make
  tailscale-status`. New `config/tailscale/policy.hujson`, the tailnet policy
  shared with `algo-trading-broker` (keep both copies identical), with tests
  pinning it to the engine's tag, Serve forwards and relay port; `make stop`/`down`/`nuke` now include the `tailscale`
  profile. Turned off, neither container is pulled and every port binds
  `0.0.0.0` as before.

- **Backtest dashboard** (`qte-backtest chart`) — A report rendered as one
  self-contained HTML page, laid out like a strategy tester: cumulative P&L
  against buy-and-hold with the per-trade excursion and underwater band as
  overlays, the price window with every trade marked on it, P&L by
  day/week/month/year, benchmarking with weekly correlation, alternating
  run-ups and drawdowns, the returns distribution and streaks, MAE/MFE against
  realised R, the diagnostics, and the full sortable trade list. The layout is
  borrowed deliberately — it is the one every discretionary trader already
  reads, so the numbers land without a legend.

  It takes the report JSON and nothing else, so a run from three months ago
  still draws on a machine with no parquet history, no strategy installed and
  no engine; and it fetches nothing when it opens, because a report is
  something you email or open offline. Statistics the replay never had the data
  for — intrabar equity, margin, liquidation — are absent rather than
  approximated: a drawdown that ignores open positions is a smaller number and
  would read as an improvement. `--report-format json,md,html` (or `--chart`)
  writes it straight out of a run.

- **Account-based position sizing** (`qte_shared.sizing`) — the engine now
  decides how big every entry is, in one place both drivers go through:
  `quantity = QTE_ACCOUNT__CAPITAL x risk_percent / 100 / |entry - stop| /
  contract_size`. `risk_percent` comes from the pair's entry in
  `config/strategies_mapping.toml` and falls back to
  `QTE_ACCOUNT__RISK_PERCENT`; the capital defaults to **$1,000**.

  A strategy is deliberately not told the balance, so one that sized itself
  against a notional capital of its own was trading a book nobody had
  configured. Its proposal now survives as a *proportion*: the ratio between
  what QTE opened and what it asked for is remembered on the cycle, and every
  partial exit it emits is rescaled by that ratio and clamped to what remains.

  The capital is fixed rather than compounding on purpose — sizing off running
  equity makes a run's later trades depend on its own earlier P&L, and two
  backtests differing by one early trade stop being comparable.

- **`position.use_equity_sizing` on the broker payload** — mirrored from the
  pair's `use_equity_sizing` param, as `examples/algo-trading-broker/` sends it.
  Reported, not obeyed: sizing is off the fixed capital either way. A close now
  also restates `risk_percent`, `tp1_percent`, `move_sl_to_be` and the scaling
  block from its entry, and QTE fills `is_running` when the strategy leaves it
  unset — true on a partial that leaves a runner behind, false on the action
  that finishes the trade. `tests/test_broker_examples.py` pins all of it
  against those example request bodies.

- **`open_positions`** — one row per (strategy, symbol), unique, holding the
  cycle that pair is currently carrying. The runner writes Redis *and* this
  table on every transition and prefers Redis on boot, falling back here when
  the cache has nothing. An empty Redis is otherwise ambiguous — it means
  "flat" and it means "someone re-provisioned the cache" — and reading it the
  wrong way mints a second cycle against a position the broker still holds,
  leaving the first a ghost nobody ever closes. Bare-uxid values from earlier
  runners are still read.

### Changed

- **The shared tailnet policy grants `tag:broker` the Funnel attribute.**
  TradingView fires its webhooks from the public internet, and a grant only
  ever matches a tagged tailnet node, so no grant can let it in. The
  `nodeAttrs` block in `config/tailscale/policy.hujson` lets the broker publish
  one port on its public `ts.net` address instead, and the broker's own
  `serve.json` maps that down to its webhook port. Funnel bypasses the grants,
  so the webhook handler's shared secret is the only thing authenticating the
  caller. `algo-trading-broker` keeps the same file: paste the updated policy
  into the admin console so the two copies stay identical.
- **Market-data plans moved to `config/data_providers/`.** The templates
  (`<provider>.example.toml`) and the git-ignored plans `make tiingo` / `mt5` /
  `binance` / `simulator` write from them now live there, and the engine reads
  `config/data_providers/<provider>.toml` by default. Move an existing
  `config/<provider>.toml` into the new folder; `QTE_MARKET_DATA__CONFIG_FILE`
  still overrides the path.
- **Host ports take a bare number; the bind address follows
  `TAILSCALE_ENABLED`.** Redis, Postgres and NATS publish on
  `${PRIVATE_BIND_ADDRESS}` — `0.0.0.0` with Tailscale off, `127.0.0.1` with it
  on. A `.env` that prefixed an address (`QTE_REDIS_PORT=localhost:2690`) no
  longer renders: drop the prefix.
- **The runner's container dials the broker at
  `nats://host.docker.internal:4222` by default** (was `:2701`, one
  deployment's port). Set `ALGO_CONTAINER_BROKER_NATS_URL` when the broker
  publishes another port; with `TAILSCALE_ENABLED=true` the tailnet relay is
  used instead.
- **`QTE_NATS__URL` defaults to `nats://localhost:4222`**, the host-side
  published port, instead of one machine's tailnet name — nothing is installed
  on the host any more, so that name no longer resolves there.
- **The price chart carries the run's own bars, however long the history.**
  `market.rows` no longer climbs to a coarser timeframe above 20,000 rows, so a
  five-year M15 run is drawn at M15 — ~120k rows, a report and dashboard of
  about 6 MB each, and a slower page, accepted so every trade can be inspected.
  `sample_market(max_rows=…)` still rolls up for a caller that asks for it.

- **A backtest report is written in all three formats by default.**
  `--report` now writes `json,md,html`; `--report-format` narrows it
  (`--report-format json`), and `--chart` still adds `html` back to an explicit
  list that left it out. `BacktestRequest.report_formats` and
  `BacktestReport.write` share the same default, so `make backtest` writes the
  dashboard too.

- **A symbol's market is stated, never guessed.** `qte_shared.symbols` had two
  hardcoded lists — crypto base assets and stablecoin quotes — that
  `infer_market()` matched a symbol name against to pick `fx` or `crypto`. A
  coin outside the list resolved to `fx` silently, which is the wrong socket
  and no error. `market` is now required: beside each symbol in
  `config/<provider>.toml`, in `QTE_INGESTION__MARKET_OVERRIDES` for every
  symbol on the no-plan fallback path, on `DownloadRequest`, and as
  `qte-backtest download --market` for a target that is not in the plan. A plan
  entry with no `market` is refused rather than half-read.

- **The dev simulator asks for a starting price instead of inventing one.**
  `qte_simulator.bars` carried a `REFERENCE_PRICES` table (XAUUSD 2400, BTCUSDT
  60000, …) that seeded a synthetic walk when nothing else set the level. It
  only ever applied to the first `replay --generate` or `walk` of a symbol on a
  cold simulator; after the first bar the series continues itself. That first
  call now needs `--start-price` / `price` (or a prior `tick`/`bar`/`replay` to
  set the level) — `make warmup START=<price>`, `make sim-walk PRICE=<price>`.

- **Per-strategy parameters move from `QTE_RUNNER__STRATEGY_PARAMS` into the
  mapping table.** `config/strategies_mapping.toml` gains a `[strategies.<name>]`
  table — one sub-table of default parameters per strategy, applied wherever
  that strategy is mapped, with the per-pair `[symbols.<symbol>.params.<name>]`
  overrides merged on top. The environment variable is gone: a strategy × pair
  × parameter matrix belongs in the reviewable file next to the routing it
  tunes, not flattened into JSON in `.env`. The backtest reads the same two
  layers now, so a run measures the book the runner would trade.
  `make strategy-mapping` now strips the template's comments as it copies, the
  way `make tiingo` and `make simulator` already do.

- **A `TP1` that closes the entry's whole quantity ends the trade cycle.**
  Previously only `TP2`/`SL`/`R_SL`/`FLAT` did, so a strategy taking "50%" of a
  position sized at one unit left the runner holding a cycle the broker had
  finished with — and refusing every entry that followed. Deciding it needs the
  entry size and the remainder, which is why the runner now persists a whole
  position record instead of a bare cycle id.

- **The backtest starts from a real balance.** `--equity` defaults to
  `QTE_ACCOUNT__CAPITAL` ($1,000, was a hardcoded $10,000) and `--commission` to
  `QTE_ACCOUNT__COMMISSION_PER_UNIT`, so net P&L, max drawdown and profit factor
  are figures about an account rather than about one arbitrary unit. Metrics
  gained `starting_equity`, `ending_equity` and `return_pct`. `run --report`
  also applies the pair's overrides from `config/strategies_mapping.toml`, so a
  backtest measures the book that is actually configured, and fills each trade
  at the size the payload beside it carries.

- **Report schema 1.2** — `run.risk_percent`, the three equity metrics above,
  and a `position_sizing` note in the reading guide. Additive: a consumer of 1.1
  reads a 1.2 report unchanged.

- **Report schema 1.1** — adds a `market` block: a downsampled OHLC window of
  the replayed history (each row aggregating `bucket_bars` bars — first open,
  highest high, lowest low, last close) plus the buy-and-hold basis, anchored
  at the first bar *after* warm-up so the benchmark is not credited with a
  stretch the strategy was never allowed to trade. It is the one thing the
  trade list cannot re-derive, and it is for drawing only — every metric in the
  report still comes from the full series. `run.default_quantity` is recorded
  alongside it so the benchmark is sized the way the strategy was. Additive:
  a consumer of 1.0 reads a 1.1 report unchanged.

### Fixed

- **Backfill no longer stores the bucket still forming as a closed bar.**
  Tiingo's intraday history for today includes the bar being built, and it was
  written to Redis as closed: the runner then rejected the real close of that
  bucket as a duplicate and kept the snapshot in its window. History sources
  drop unfinished buckets (`drop_unfinished_bars`), and a fresh fetch replaces a
  held vendor bar instead of deferring to it.

- **A bar built from part of its bucket is completed before it is published.**
  The first bucket after ingestion starts, and a bar restored from Redis after a
  restart, used to go out as though whole. Each is now merged with the vendor's
  bar for the same bucket — its open, the extremes of both, and the engine's own
  close while the engine was still listening when the bucket ended — or
  published as built with a log line when that bar is unavailable or takes
  longer than five seconds. A restored bar whose bucket ended during the
  downtime takes the vendor's close too, and is closed before backfill runs so
  the top-up does not duplicate it.

- **Backfill notices a stale cache, not only a short one.** A full Redis list
  whose newest bar predates the last completed bucket is topped up from that
  bar, so an outage no longer leaves a hole the bar count cannot see.

- **The runner decides on closes it missed while starting.** It records the
  newest bar each pair was fed (`qte:decided:*`) and, once subscribed, feeds
  every newer bar Redis holds: it decides on those that closed within
  `QTE_RUNNER__CATCH_UP_MAX_AGE` (120 s) and keeps older ones as history only.
  Restored history is de-duplicated by open time.

- **Ingestion discards candle state another provider wrote.** The writing
  provider is recorded (`qte:history:provider`). A switch, state with no
  recorded writer — everything written before this release, discarded once on
  the first start after upgrading — or bars dated after now from a provider that
  is not synthetic discards the candle lists, open bars and candle outbox before
  anything reads them, so simulator bars left in Redis no longer make a Tiingo
  feed drop every tick. Open positions are not touched.

## [0.1.0] - 2026-08-24

First release of **Quant Trading Engine** — an event-driven framework for
developing, backtesting and running quantitative trading strategies, publishing
signals to [`algo-trading-broker`](https://github.com/rockingrow/algo-trading-broker).

The engine is public and carries no edge: strategies live in `__strategies__/`,
a git-ignored mount cloned from a private repository at deploy time. Pre-1.0 —
the broker payload contract is pinned by tests, but the plugin and provider
interfaces may still move.

### Added

- **Data ingestion** (`qte-ingestion`) — Provider live feed → resampler → Redis
  (hot state) + NATS (`QTE.candle.closed.<symbol>.<timeframe>`). Redis is
  written before NATS on purpose: the runner rebuilds its warm-up window from
  Redis, so a candle that reached the bus but not the cache would be a bar the
  engine acts on now and cannot see after a restart. Ticks are published on
  `QTE.tick.<symbol>` only when asked for
  (`QTE_INGESTION__PUBLISH_TICKS`) — a busy FX feed is a lot of traffic to move
  for subscribers that discard it.

- **Resampler** — Ticks into candles across several timeframes at once. A bar
  closes when the **clock** passes its bucket's end, not when the next tick
  arrives: in a thin session the next print can be two minutes late, and every
  worker downstream expected the M15 bar on the quarter hour. A bucket with no
  ticks produces no candle — forward-filling a flat synthetic bar would feed
  strategies a body that never traded and corrupt any indicator with a range in
  it. The in-progress bar is persisted to Redis so a restart mid-bar resumes
  rather than losing it, and an out-of-order tick from a reconnect replay is
  dropped rather than repainting a candle strategies have already acted on.

- **Strategy runner** (`qte-strategy-runner`) — The live loop: NATS candle
  closes in, broker signals out. One instance per `(strategy, symbol)` pair, so
  a strategy carrying state between bars never has gold's last bar deciding
  what happens on bitcoin's next one. Warms its indicator window from Redis on
  boot instead of waiting hours for live candles, restores the open trade-cycle
  id so a restart mid-trade still closes the position it opened, and publishes
  before it audits — a slow Postgres delays a log line, never a trade. A
  strategy that raises is logged and skipped; the other strategies are still
  trading.

- **Backtest engine** (`qte-backtest`) — History downloader, parquet store,
  replay loop, fill simulator, metrics and reports. The simulator is
  deliberately pessimistic: entries and exits cross the spread and pay
  slippage, a bar whose range covers both the stop and the target takes the
  **stop**, a gap through a level fills at the bar's open, a second entry while
  a position is open is rejected exactly as the broker's worker rejects it, and
  a position still open on the last bar is marked out so unrealised P&L cannot
  flatter the result.

- **Backtest report** — A JSON artefact for an agent plus a Markdown companion,
  same object twice. Beyond the headline metrics it carries R-multiples,
  MAE/MFE per trade, each partial exit leg, the exact broker payloads the run
  would have published, and a `reading_guide` block spelling out the
  conventions. The part worth having is `diagnostics`: a rule set that reads
  the finished run and says what is wrong with it, each finding stating the
  threshold it tripped and proposing one concrete change.
  `report.is_trustworthy` goes false when anything critical fired, so an agent
  knows to stop reading the metrics as meaningful. Documented in
  [`docs/backtest-report.md`](docs/backtest-report.md).

- **Plugin strategies** — The engine loads strategies out of `__strategies__/`
  by file path — a mounted volume, not an installed package — so the public
  engine and private algorithms are versioned and released independently. Two
  ways in: a `strategies.py`/`manifest.py` exposing `load_all()`, or a
  recursive directory scan for a single loose file. The contract is
  **structural**: a plugin repo may restate `SignalStrategy` and `SignalIntent`
  on its own side and never import `qte_shared` at all, so it can build, lint
  and test with this repo nowhere in sight.

- **The signal interface** — A strategy presents one method per broker action:
  `long`, `short`, `tp1`, `tp2`, `sl` required, `r_sl` and `flat` optional.
  `SignalStrategy` dispatches them in a fixed order — holding asks
  `sl → r_sl → tp1 → tp2 → flat`, flat asks `long → short` — with the stop
  before any target, because if one bar both stopped out and reached a target,
  the stop is what happened. A method returning somebody else's action raises
  rather than reaching the broker as a valid-looking payload.

- **`history_window()`** — The live runner and the backtest hand a strategy the
  same number of bars (`max(warmup * 2, 400)` by default). Before it existed
  the runner kept a bounded deque while the replay passed the whole file, so a
  strategy using a running sum or a session VWAP computed one thing on the
  chart and another in production. The runner warns when Redis retains fewer
  bars than a strategy asks for, since that is the same divergence by another
  route.

- **Strategy audit** (`qte-strategy-audit`) — The deploy gate. The loader is
  forgiving by design — what it cannot drive it logs and skips — which is right
  for a running process and useless as a deploy check, because "skipped" and
  "there were none" read identically in a log until the P&L does not arrive.
  The auditor is the strict pass over the same directory: missing signal
  methods, bad arity, undrivable classes, duplicate names, ambiguous manifests,
  bad timeframes or warm-ups, and routing that names a strategy nobody
  publishes. Human, JSON and Markdown output; every finding carries a `fix`;
  the exit code is the product. Also runs in the runner's own process on every
  start (`QTE_RUNNER__AUDIT_ON_START=off|warn|error|strict`), because
  `__strategies__/` is a bind mount that can be changed after CI looked at it.

- **Symbol → strategy routing** (`config/strategies_mapping.toml`) — Which
  strategies trade which symbols, with per-pair parameter overrides, in a
  git-ignored TOML file beside a tracked template. What you trade and at what
  risk is position information and this repo is public, so the schema stays
  reviewable in history while the book does not. TOML rather than environment
  variables because this is a matrix — symbol × strategy × parameters — and
  flattening a matrix into `QTE_ROUTING__XAUUSD_0` is how it stops being
  reviewable. With no file at all each strategy keeps the symbols it declares;
  a file that exists but routes nothing means *trade nothing*, which is a
  different thing and is treated as one.

- **Market data provider seam** — Engines call `create_provider()` and program
  against `HistorySource` and `LiveFeed`; nothing above that line knows a URL,
  an auth header or a wire format. Adding a vendor is a file under
  `qte_shared/providers/` and a `register_provider` call; swapping one is
  `QTE_MARKET_DATA__PROVIDER`. A vendor's own configuration lives with the
  vendor, so root `Settings` has no vendor-shaped hole in it, and its client
  libraries are an extra on `qte-shared` rather than a hard dependency.

- **Tiingo provider** — FX and crypto, history over REST and ticks over
  WebSocket, one socket per market. Reconnect is unbounded with capped
  exponential backoff and jitter: a feed that gives up at 3am leaves the engine
  silently blind, which is worse than a socket that keeps rattling the door and
  logging that it cannot get in.

- **Dev-only market data simulator** (`qte-simulator`) — A WebSocket server
  that speaks a market feed, so the whole pipeline — feed → ingestion → NATS →
  runner → signal — can be rehearsed with no market open and no vendor key.
  It is reached as an ordinary provider (`QTE_MARKET_DATA__PROVIDER=simulator`),
  which means there is no branch in any service and no second code path to rot:
  the code being rehearsed is the code that trades. Drive it with
  `qte-simulator tick | bar | replay | walk | watch | status`. Documented
  step by step in [`docs/simulator.md`](docs/simulator.md).

  - **Bars are sent as ticks, never as candles.** A bar is expanded into the
    four prints it is made of and ingestion's own resampler rebuilds it, so the
    component with the most arithmetic and the least visibility is always in
    the path. Publishing a ready-made candle would only prove the simulator can
    publish a candle.
  - **`--verify` checks the far end.** It subscribes to
    `QTE.candle.closed.<symbol>.<timeframe>` *before* sending, then compares
    what came back against what went in — open, high, low, close, volume, tick
    count — and exits non-zero on a mismatch. `--expect-signal` additionally
    waits for the runner to emit one on `QTE.signal.emitted`.
  - **One forward series, so the commands compose.** A resampler also closes
    bars on the wall clock, so replaying historical timestamps lets that timer
    fire between two ticks of the same bar and publish half of it. Every
    command therefore continues one forward series: `--anchor next` (the
    default) is the first bucket nothing has been sent into yet, no bucket's
    end has passed, and each bar is closed by the arrival of the next with the
    last sealed by an explicit tick. An unstamped tick and a `walk` start from
    the later of the wall clock and the series, since anything behind the bar
    the resampler holds open is dropped as late. `--anchor past` is kept for
    exercising the flush path itself.
  - `--generate N --seed S` synthesises a gapless run for warming a strategy up
    (300 M15 bars in about a second, every one verified); `--file` replays
    parquet, CSV or JSONL; `walk` streams a random walk at `--speed 1` (a live
    feed) or `--speed 120`, where an M15 bar closes every seven seconds.
  - Behind the `dev` compose profile, because starting it alongside a real feed
    gives one symbol two sources and the resampler drops whichever tick arrives
    second.

- **Broker delivery** — QTE emits exactly the payload `algo-trading-broker`
  validates. Two transports: `nats` publishes the envelope to JetStream
  `SIGNALS.<strategy>` — the same buffer the broker's own webhook endpoint
  writes to, inheriting its persistence, retry and de-duplication with no HTTP
  hop in the trade path — and `http` POSTs `/secret/webhook`, which is the path
  that verifies the token. Each publish carries a fresh `Nats-Msg-Id`, so a
  retry inside the stream's duplicate window opens one position rather than two.

- **Trade cycles** — `signal_uxid` is minted by an entry and reused by every
  TP/SL/FLAT that follows it, which is how the broker groups a whole trade into
  one broadcast. Kept in Redis, so a runner restarted mid-trade still closes the
  position it opened. Malformed ids are rejected in our own process rather than
  discovered as a 422 after the trade decision has been made.

- **Shadow mode** — Signals are built, logged and audited but not delivered
  (`QTE_BROKER__SHADOW_MODE`, on by default). The switch travels on NATS so it
  reaches a running runner without a restart mid-position, and is written to
  Redis first so a runner that starts after the broadcast still comes up in the
  mode you last chose.

- **Operator CLI** (`qte-control`) — `shadow status | on | off` and `ping`.
  Going live prompts unless `--yes`. When NATS is unreachable the command says
  so explicitly rather than reporting success: "stored, but the process running
  right now did not hear it" is a different outcome from "applied".

- **First-party indicators** — Trend, volatility, momentum and volume:
  `ema`/`rma`/`wma`/`hma`, `atr`/`bollinger`/`keltner`, `rsi`/`macd`/
  `stochastic`/`adx`, `vwap`, `crossover`/`crossunder`, and a WaveTrend — the
  one the broker's payload schema names and `pandas_ta` does not have. `ema` and
  `rma` use TradingView-compatible SMA seeding so a strategy ported off a Pine
  chart crosses at the same bars. No `pandas_ta` dependency to break;
  `indicators.pandas_ta_frame(df)` is the escape hatch. A strategy repository is
  free to decide otherwise — it owns its own dependencies.

- **Audit trail** — Every signal rowed into PostgreSQL (JSONB) whether it was
  delivered, shadowed or failed, plus `engine_events` for service lifecycle.
  Each engine owns the tables it writes, with its models and repository in its
  own `db/` package, sharing one `DeclarativeBase` so Alembic autogenerate can
  see them all. Alembic owns the schema; there is no init script, because that
  hook only ever runs on an empty data directory — exactly the case a migration
  tool exists to outgrow.

- **One image per service** — A uv workspace with `QTE_PACKAGE` selecting the
  member a build installs, so the ingestion container does not carry pyarrow
  (152 MB, backtest only) and the runner installs no HTTP or WebSocket stack
  for a socket it never opens. A full-workspace venv is 352 MB; each service's
  is ~142 MB. `tests/test_packaging.py` asserts the dependency graph stays a
  star, since a direct edge between two leaf engines is how a service boundary
  quietly stops being one.

- **Docs** — [`docs/architecture.md`](docs/architecture.md) (the decisions that
  are easy to reverse by accident, and why they are the way they are),
  [`docs/broker-contract.md`](docs/broker-contract.md),
  [`docs/backtest-report.md`](docs/backtest-report.md) and
  [`docs/simulator.md`](docs/simulator.md).

- **Tooling** — `make check` (ruff + pytest) with a suite that needs no Redis,
  Postgres or NATS; `make audit-strict` as the deploy gate; Makefile helpers for
  the database, history, backtests, the strategy repo and the simulator.

### Security

- **The simulator refuses to run outside `QTE_ENV=dev`**, and so does the
  provider that reads it — `require_dev_env()` is called before the server binds
  a port and before the provider is constructed, with no override flag. A
  simulator looks exactly like a feed, so an engine wired to one in production
  would trade fabricated prices and report nothing unusual doing it; there is no
  log line that reads "these bars were invented". An escape hatch would be found
  and used by the first person in a hurry.
- **Shadow mode defaults to on.** A fresh deployment builds and audits signals
  and sends nothing until someone deliberately turns delivery on.
- **`__strategies__/` is mounted read-only** into both service containers and is
  never baked into an image, so the private repo can be updated without
  rebuilding the public engine and the engine can never write to it.
- **`config/strategies_mapping.toml` is git-ignored** and mounted read-only.
  Point `QTE_ENGINE__ROUTING_FILE` elsewhere to supply it as a secret in
  production.
- **NATS access is the authentication on the `nats` transport**; the in-payload
  token is only enforced on the HTTP path, which is the one to use across any
  boundary you do not control.

[1.0.1]: https://github.com/rockingrow/quant-trading-engine/releases/tag/v1.0.1
[1.0.0]: https://github.com/rockingrow/quant-trading-engine/releases/tag/v1.0.0
[0.1.1]: https://github.com/rockingrow/quant-trading-engine/releases/tag/v0.1.1
[0.0.1]: https://github.com/rockingrow/quant-trading-engine/releases/tag/v0.0.1
