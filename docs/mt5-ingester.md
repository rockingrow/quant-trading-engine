# Taking MT5 bars from algo-trading-ingester

[`algo-trading-ingester`](https://github.com/rockingrow/algo-trading-ingester)
runs beside the MT5 terminal on Windows, detects every closed bar and publishes
it to NATS on `INGESTER.bar.closed.mt5.<SYMBOL>.<TF>`. The `mt5` provider is
QTE's side of that hand-off:

```bash
make mt5                              # config/data_providers/mt5.toml — symbols, timeframes, stream
QTE_MARKET_DATA__PROVIDER=mt5         # in .env
```

To change only which symbols get forecasts, edit
[`[symbols]` in the forecast plan](forecasts.md#choosing-symbols). The MT5
ingester and provider plan still determine which bars ingestion can supply.

- **Bars, not ticks.** The ingester already closed them, so ingestion skips its
  resampler: each bar goes through the same Redis outbox and
  `QTE.candle.closed.<symbol>.<tf>` subject as a resampled one.
- **The ingester is never kept waiting.** Every message is acknowledged the
  moment it is held — a JetStream ack, or `{"code": 200}` to a core-NATS
  request — and decoded and staged afterwards by a separate worker. When its
  queue is full QTE stops pulling rather than refusing what it already took.
- **QTE asks for its indicator window; the ingester never pushes one.** At
  start-up ingestion sends one request per planned series on
  `INGESTER_RPC.history.mt5.<SYMBOL>.<TF>` and gets the newest `history_bars`
  closed bars back in a single reply, merged into Redis behind the staging
  watermark. QTE decides which series and how many bars — the ingester holds no
  warm-up setting. A symbol the ingester is not configured for is refused once
  and not asked for again.
- **QTE starts without the ingester and does not poll for it.** A boot that
  finds nobody to ask carries on with what Redis holds. The ingester announces
  itself on `INGESTER_RPC.online.mt5` once it is connected and answering — and
  again after every reconnect — and only then does ingestion check each planned
  window against Redis and request the ones that are short or stale; a full,
  current window costs one Redis read and no request. Nothing is asked on a
  timer in between (the one announcement that could go unheard, made while
  QTE's own NATS connection was down, is covered by checking once when that
  connection returns). An ingester that is connected but not ready — its
  terminal still logging in — is asked again after
  `QTE_INGESTION__HISTORY_RETRY_INTERVAL`, doubling to `..._MAX_INTERVAL`.
- **The request never touches the stream.** It is core NATS request/reply on a
  prefix of its own (`rpc_prefix`, default `<subject_prefix>_RPC`). Under
  `subject_prefix` it would be stored as market data and answered by the
  stream's own acknowledgement, so both sides refuse that configuration.
- **A hole is filled before the bar after it is staged.** The ingester
  publishes nothing it found already closed when it started, so a live bar
  that does not follow the newest stored one has the bars in between fetched
  first; the runner never decides on a window with a gap in it.
- **The stream is the fallback, not the history.** A new durable consumer still
  replays what `INGESTER` holds (`deliver_policy`), but inside a filled window
  those bars are duplicates and are dropped; bars older than
  `QTE_RUNNER__CATCH_UP_MAX_AGE` are kept as history, never decided on. A
  restart resumes from the last bar QTE acknowledged. "The newest bars" is not
  an archive: for a backtest, export from MT5 and `make csv-import`.
- **Keep the two `.env` files in step.** `subject_prefix`, `jetstream` and
  `rpc_prefix` in `config/data_providers/mt5.toml` mirror the ingester's
  `NATS_SUBJECT_PREFIX`, `NATS_JETSTREAM_ENABLED` and
  `NATS_RPC_SUBJECT_PREFIX`; `stream` mirrors nothing it can set, because the
  ingester names the stream after that prefix's first token. Its
  `NATS_HOST`/`NATS_PORT` normally name QTE's own NATS, so
  `QTE_MT5__NATS_URL`/`QTE_MT5__NATS_TOKEN` stay blank and fall back to
  `QTE_NATS__*` ([logins](#one-login-per-role)). Symbols are the bare names in its `MT5_SYMBOLS`, timeframes a
  subset of its `MT5_TIMEFRAMES`.
- **The wire contract is a list, not a constant.** `schema_versions` in
  `config/data_providers/mt5.toml` is which of the ingester's `schema_version`
  values QTE decodes. Each is a full `major.minor.patch` and matches that
  version alone, so every version to accept is named: the default `["1.0.0"]`
  is the ingester's own `SCHEMA_VERSION` default (a shortened version on the
  wire reads as semver, so `1.0` is `1.0.0`), and `["1.0.0", "2.0.0"]` keeps
  bars flowing while a fleet of ingesters is upgraded host by host. A bar on any
  other version is logged with its version and dropped, never decoded on a
  guess — so **any** ingester bump, a patch one included, needs this list edited
  with it, and until it is the feed goes quiet with that warning in the log.
- **Give every symbol its point.** `points` in the `[provider]` table of
  `config/data_providers/mt5.toml` holds each symbol's MT5 `symbol_info.point`
  (`US30 = 0.1`, `XAUUSD = 0.001`, …). The ingester sends each bar's smallest
  spread in points; with the point QTE keeps it in price units, and the runner
  judges a short's resting stop and targets on that bar's ask rather than on its
  bid ([why](architecture.md#why-the-runner-infers-bracket-fills)). A symbol left
  out is named in a warning at start and its shorts fall back to
  `QTE_RUNNER__BRACKET_SHORT_MARGINS`. A point coarser than the prices is
  reported and its spread dropped; one too fine cannot be told from the prices,
  so copy it from the terminal.
- **Beside another vendor.** `QTE_MARKET_DATA__PROVIDER=mt5,binance` runs both,
  each feeding the symbols of its own `config/data_providers/<provider>.toml`; a symbol may be
  planned by only one. The list is part of the state identity — see
  [state isolation](state-isolation.md). `binance` is a placeholder
  today: listed, it stops ingestion at start-up as not implemented.

## One login per role

`QTE_NATS__USER` in QTE's `.env` picks how clients log in to QTE's own NATS.
Rights are in [`config/nats-roles.conf`](../config/nats-roles.conf), which is
tracked and holds no secret; passwords are in `.env`.

| `QTE_NATS__USER` | Who logs in with what | What a credential leaked from the ingester's host can do |
| --- | --- | --- |
| blank (default) | every client uses the one `QTE_NATS__TOKEN` | everything: `FLAT`, shadow mode, deleting the streams |
| `qte` | two logins, one per role | publish false bars and false history |

| Login | Password (QTE's `.env`) | May publish | May subscribe |
| --- | --- | --- | --- |
| `qte`: every process of the stack | `QTE_NATS__TOKEN` | everything | everything |
| `ingester` | `QTE_NATS__INGESTER_TOKEN` | `INGESTER.>`, `INGESTER_RPC.online.*`, the state of the `INGESTER` stream (read-only), the reply to a history request | `INGESTER_RPC.history.>`, its own inbox `_INBOX_ingester.>` |

- **False bars are the gap that stays open.** Publishing bars is the ingester's
  job, and strategies trade on them, so this login still has to be kept secret.
  It can also fill the stream's disk, and point the server's fixed "stored"
  acknowledgement at any subject; the control handlers log and drop those.
- **QTE creates the stream in this mode**, with the ingester's defaults (7 days,
  a 120 s duplicate window). Whoever creates a stream picks where the server
  republishes its messages, past every rule in the file, so the ingester may not.
  Its `NATS_STREAM_MAX_AGE_SECONDS` and `NATS_DUPLICATE_WINDOW_SECONDS` then have
  no effect on a stream made here.
- **The rights name the prefix `INGESTER`.** The ingester's `.env.example` ships
  `INGEST`: set its `NATS_SUBJECT_PREFIX=INGESTER`, or change every `INGESTER` in
  the file. A refused subject reads `Permissions Violation` in the client's log.
- **QTE's login stays on QTE's server.** There, a `QTE_MT5__NATS_TOKEN` left over
  from the shared token is ignored. With `QTE_MT5__NATS_URL` on another server,
  QTE sends that token and never its own password; blank, the feed refuses to
  connect.
- **The broker has no login here.** It never connects to QTE's NATS; QTE connects
  to the broker's, with `ALGO_BROKER__NATS_TOKEN`, which is no longer borrowed
  from `QTE_NATS__TOKEN` once `QTE_NATS__USER` is set. Where QTE and the broker
  share one server, leave `QTE_NATS__USER` blank: the broker and its workers would
  have no login on QTE's, and the broker's own roles do not cover `QTE.>`.

### Switching

The server accepts one mode at a time, so the ingester is cut off until it has
its login. QTE asks for the bars of that gap once it is back. Pick a quiet moment.

1. Deploy a QTE and an ingester that know the login names. Nothing changes while
   they are blank. Check that `ALGO_BROKER__NATS_TOKEN` is set.
2. `make stop`. Do not flip the switch under a running stack: `make start-prod`
   restarts NATS before it checks who owns the book, the running engine can no
   longer answer on its old token, and the start stops there.
3. In QTE's `.env`, set `QTE_NATS__USER=qte` and **two new, different** passwords
   in `QTE_NATS__TOKEN` and `QTE_NATS__INGESTER_TOKEN` (`openssl rand -hex 24`
   each; letters, digits and `_.~+/=-` only). `QTE_NATS__TOKEN` must be new as
   well: the ingester's host holds the old value, and it would now be the
   unrestricted login's password.
4. In the ingester's `.env`: `NATS_USER=ingester`,
   `NATS_TOKEN=<QTE_NATS__INGESTER_TOKEN>`, `NATS_SUBJECT_PREFIX=INGESTER`.
5. Start QTE the way you always do (`make start` or `make start-prod`), then
   restart the ingester. `make status` must report the ingester as answering.

Put the login in these variables, never in the URL (`nats://user:password@host`):
URLs are logged.

If NATS does not come up, `docker compose logs nats` names the missing, reused or
unusable password. **To go back**, `make stop`, blank `QTE_NATS__USER` in QTE's `.env` and
`NATS_USER` in the ingester's, give the ingester QTE's `QTE_NATS__TOKEN`, and
start both; the stream and its bars stay. To replace a leaked ingester password,
change `QTE_NATS__INGESTER_TOKEN`, run your start command again and update the ingester.
