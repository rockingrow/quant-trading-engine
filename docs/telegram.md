# Telegram: notifications and the operator bot

Two independent halves: one-way notifications the runner and ingestion send
(the position lifecycle, errors, start and stop), and the operator's bot that
looks at a running engine and steers it.

## Telegram notifications for a position's lifecycle

One Telegram message per trade cycle, **edited in place** as the position
progresses: the entry posts it, and every `TP1`/`TP2`/`TP`/`R_SL`/`SL`/`FLAT` that
follows appends to its Actions block until the header flips to `CLOSED`. It is
the same message shape `algo-trading-broker` broadcasts, so a trade reads the
same way whichever service posted it, and it is keyed by the same triple —
`strategy` + `symbol` + `signal_uxid`.

```
[⏳RUNNING]
📈 LONG XAUUSD (M15)
-----------
Price: 2340
Quantity: 0.05 | Risk: 1%
SL: 2330 | TP1: 2350 | TP2: 2360
2026-10-08 12:00:00 UTC
-----------
Risk options:
L1 1% (default) | SL: 2330 | TP1: 2350 | TP2: 2360 | Qty: 0.05
L2 2% | SL: 2325.858 | TP1: 2354.142 | TP2: 2368.284 | Qty: 0.0707
…
-----------
Actions:
-----------
🎯 TP1
Price: 2350 | Quantity: 0.025
2026-10-08 12:30:00 UTC
-----------
```

*Risk options* lists the entry at every [risk level](broker-contract.md#risk-levels)
a worker's owner may pick. The broker lists them in its private chats too; its
public broadcast shows the default alone. A cycle
too long for one Telegram message drops this list first.

A single-target entry (`tp`) shows `SL: 2330 | TP: 2360` instead, and its
close is a `🚀 TP` action that flips the header to `CLOSED`.

Create a send-only bot with @BotFather (the broker's own bot works too), add it
to the chats, and fill in `.env`:

| Variable | What it does |
| --- | --- |
| `QTE_TELEGRAM__BOT_TOKEN` | The bot. Empty switches the whole feature off. |
| `QTE_TELEGRAM__BROADCAST_CHAT_IDS` | The position: side, symbol, price, levels, action timeline. |
| `QTE_TELEGRAM__PRIVATE_CHAT_IDS` | The above plus the strategy name, the cycle id and how delivery went. |
| `QTE_TELEGRAM__ATTACH_FORECASTS` | Adds to the private message what the [forecast models](forecasts.md) said about the symbol at the entry. Off by default. |
| `QTE_TELEGRAM__TIMEZONE` | Display zone for the timestamps. Moves nothing about trading. |

**An empty chat list sends nothing to that audience** — which is how you run
broadcast-only, private-only or neither. Each is a comma-separated list, so one
audience can fan out to several chats, and a `<chat id>_<topic id>` entry
addresses a single topic inside a supergroup that has Topics enabled:

```ini
QTE_TELEGRAM__PRIVATE_CHAT_IDS="-1002173777783_924584,-1001111111111"
```

A shadow-mode signal is notified too, labelled `[🧪SHADOW]`, and an action the
broker never took is marked `⚠️ NOT DELIVERED` rather than quietly omitted.
Nothing here is on the trade path: the runner only queues the update, a
background worker does the sending, and a Telegram outage costs the chat its
update, never a signal. See
[architecture notes](architecture.md) — *Why one Telegram message per
position, edited in place*.

### The position chart

Each cycle also gets a candlestick picture, replied under its message:

- **at the entry** — the six hundred bars leading up to it, or whatever Redis
  holds if it keeps fewer; the same count on every timeframe, and counted in bars
  rather than in hours, so a weekend takes no room. A long window is drawn on a
  wider picture rather than with thinner candles. Then the
  entry, stop and targets as dashed lines (blue, red, green) with their price
  above the line, and a right-hand column with every level plus the window's
  highest and lowest price. The axis prices are written at both edges, and every
  price on the picture has two decimals, or two digits past the zeros below one
  (`0.000012`);
- **at the close** (`TP2`, `TP`, `SL`, `R_SL`, `FLAT`) — the exit picture replaces
  the entry picture. The left title shows the last action after the side,
  for example `XAGUSD · M15 · SHORT  ◉ TP2`. The action and dashed exit path
  turn green when the exit price is above entry for a long or below entry for
  a short. They turn red for a loss or break-even. This compares the final
  exit with entry before costs and excludes any earlier partial profit.
  When the entry bar has already left Redis the path
  starts from the chart's left corner: bottom-left if the first bar on the
  chart opened above the entry, top-left if below.

The runner also draws an exit when a closed candle implies that a resting
stop or target filled. The chart uses the inferred level and bar close time.
The broker may receive a worker's close before or after that bar. It waits
for a picture matching its own `CLOSED` event. If the action, time or price
differs, it requests a redraw using the broker's recorded close. For a worker
close this time is when the broker recorded the event. The runner's own
picture still describes its bar inference.
An inferred `TP1` leaves the entry chart in place.

The image goes three ways, each switchable: a reply in QTE's own chats (both
audiences; QTE's messages stay text and keep their full body and JSON dump),
the broker on `CHARTS.<strategy>` (which puts the picture *inside* its PUBLIC
and PRIVATE broadcast message, the body becoming a caption of at most 1024
characters — only for cycles it accepted), and a copy in
`data/chart_png/<symbol>_<timeframe>_<signal_uxid>_<timestamp>.png`. Drawing
runs on its own worker and in a thread, never on the signal path; a picture
that is ready before its message waits and retries
(`QTE_CHART__REPLY_RETRY_SECONDS`). The runner image needs the `charts` extra
(mplfinance). Settings: `QTE_CHART__*` in `.env.example`.

The forecasts alive on the symbol are drawn faintly behind the candles
(`QTE_CHART__SHOW_FORECASTS`); the broadcast chats and the broker see only the models
`/broadcast` makes public. See [forecasts](forecasts.md#on-a-trades-chart).

`make demo-chart` fakes a position over synthetic bars and sends both charts
everywhere a real cycle's go — the PNGs, a DEMO card in QTE's chats with the
entry chart replied and then replaced, and the cycle on the broker's
`SIGNALS_DEMO` and `CHARTS` subjects. `SCENARIO=out-of-cache` draws the
corner case; `PNG=0`, `TELEGRAM=0`, `BROKER=0` skip a destination.

### Errors in the same chat

`QTE_TELEGRAM__LOG_ERRORS_ENABLED=true` forwards every `ERROR` log line the
runner writes to Telegram — the same switch `algo-trading-broker` spells
`TELEGRAM_LOG_ERRORS_ENABLED`, and off by default.

| Variable | What it does |
| --- | --- |
| `QTE_TELEGRAM__LOG_ERRORS_ENABLED` | Forward `ERROR` and `CRITICAL` records. |
| `QTE_TELEGRAM__LOG_DEDUP_WINDOW` | Seconds an identical error is suppressed for. Default `60`; `0` forwards the whole storm. |
| `QTE_TELEGRAM__LOG_CHAT_IDS` | Where errors go. Empty falls back to the **private** chats, never the broadcast ones. |
| `QTE_TELEGRAM__LOG_BOT_TOKEN` | A second bot for errors, so a ban on one channel does not take the other with it. Empty falls back to the main token. |

Dedup is keyed on the logger, the level and the message, so a reconnect loop
logging the same line every second is one message a minute, while a different
error on the same logger still gets through immediately. The Telegram modules
and the HTTP client underneath them are filtered out of forwarding, so a failing
send cannot log an error that triggers another send.

### Start and stop in the same chat

Every `make start` and `make stop` announces itself, on by default once a token
and a chat are set (`QTE_TELEGRAM__SERVICE_STATUS_ENABLED`):

```
🟢 strategy-runner UP
-----------
Book: dev.shadow.mt5
Strategies: XAUUSD M15 QTE_EXAMPLE_EMA_ATR
Transport: nats
Shadow mode: ON
-----------
2026-10-09 07:12:33 UTC
```

```
🛑 data-ingestion DOWN
-----------
Uptime: 4h 12m
-----------
2026-10-09 11:24:05 UTC
```

The engine sends lifecycle announcements for `data-ingestion`, `strategy-runner`
and the optional `qte-forecast` service. Each UP message follows the startup
checks for that service. Forecast startup confirms the subscriptions were
installed. A selected series may still be waiting for candles.
A service that dies on the way up still sends a DOWN message, marked `did not
finish starting`, which is the case nobody is watching a terminal for.

The service waits for these announcements within a bounded timeout. They go to
`QTE_TELEGRAM__LOG_CHAT_IDS`, falling back to the private chats. A Telegram
outage cannot prevent shutdown.

## Forecast reports

Set `QTE_FORECAST__CHAT_IDS` for scheduled reports. A topic uses
`<chat_id>_<topic_id>`. An empty setting falls back to the private chat list.
Manual `/forecast` replies go to the operator's requesting chat. Neither goes to a public
channel unless an operator opted in with `/broadcast`, `/broadcast_models` and
`/broadcast_channels` — see [broadcasting](forecasts.md#broadcasting-to-public-channels). Both paths
respect the [forecast symbol selection](forecasts.md#choosing-symbols).

One short report can be a photo caption. A larger group sends text followed
by images. If Telegram definitively rejects an album, the service tries the
pictures separately. See [delivery records](forecasts.md#what-comes-out) to
check incomplete or uncertain sends before posting a report again.

---

## Steering the engine from Telegram

The notifications above are one-way. The bot is the other half: nineteen commands
for looking at a running engine and steering it, shaped after
`algo-trading-broker`'s own bot so the two read alike — the same monospace
tables, the same Prev/Next paging, the same confirmation in front of anything
that closes a position.

It is its own service (`src/qte_bot`, `qte-bot`), off by default:

```ini
QTE_BOT__ENABLED=true
QTE_BOT__TELEGRAM_TOKEN=   # its own BotFather bot, not the notification one
QTE_BOT__ADMIN_IDS=        # your Telegram user id; an empty list answers nobody
```

`make start` then brings it up with everything else. It needs its own token
because only one process may poll `getUpdates` for a token at a time.

| Command | What it answers |
| --- | --- |
| `/redis` | Bars held per symbol and timeframe, and the newest one |
| `/runner` | Every strategy, its window, and whether it can decide on the next bar |
| `/strategies` | Each mounted strategy repository as a box: the build its `BUNDLE_VERSION.json` records and the strategies it publishes |
| `/models` | Each mounted forecast model repository as a box: the build its `BUNDLE_VERSION.json` records and the models it publishes |
| `/mapping` | The symbol → strategy table as the file states it, with each pair's parameters and the per-strategy defaults |
| `/provider` | Each data provider's plan: the symbols it feeds, their market and timeframes, and the vendor's own knobs |
| `/broadcast on \| off` | The master switch for [posting forecasts to public channels](forecasts.md#broadcasting-to-public-channels). Bare, it shows the switch, the chosen models and the channels |
| `/broadcast_models add \| remove MODEL \| all` | Which models are posted publicly. Bare, it lists what is posted and what stays private |
| `/broadcast_channels add \| remove CHAT_ID` | Where they are posted: `-100…`, `-100…_TOPIC` or `@channel`. Bare, it lists them |
| `/positions` | What is open: symbol, timeframe, strategy, `signal_uxid`, opened |
| `/closed` | Positions that are over, newest first, paged |
| `/forecast` | Runs a [forecast](forecasts.md#asking-by-hand) now: pick all models or one, then all symbols or one. `/forecast MODEL SYMBOL` typed out does the same, with `all` in either position |
| `/flat all \| SYMBOL \| STRATEGY` | Closes positions, after a confirmation |
| `/entries` | Lists every strategy as a button. Pick one to stop or resume its new positions, on every symbol it trades. `/entries STRATEGY` goes straight to it |
| `/weekend` | Weekend mode: stops or resumes new positions of every strategy |
| `/prevent all \| SYMBOL \| STRATEGY` | Stops deciding — on closed bars and on ticks |
| `/allow all \| SYMBOL \| STRATEGY` | Resumes deciding |
| `/warmup all \| SYMBOL` | Asks the vendor for the warm-up window again |
| `/flush all \| SYMBOL` | Drops the warm-up bars Redis holds |
| `/demo all \| STRATEGY` | Fires one demo open cycle per strategy — Telegram sees the card, no worker does |

**Long answers are paged.** Anything that lists something — the tables, the
boxes, a bare `/flat`'s choices, the report of a FLAT or a drill — is one message
of at most one phone screen (sized to an iPhone 14 Pro at the default text size)
with ◀ Prev and Next ▶ underneath. The pages hold what the command answered when
it ran: turning one never runs the command again, so send it again for fresh
numbers. The bot keeps them in memory, so after a restart an old button says the
list has expired. What was refused or failed — a position a FLAT could not close,
a strategy that raised in a drill, a series that did not warm — is listed first
and counted under every page. `/closed` is the exception: it reads its page from
Postgres on every press.

`/strategies` is the one command that asks neither the runner nor a database. It
scans the `__strategies__/` mount and, for every strategy folder, prints one
box: the build from that folder's
[`BUNDLE_VERSION.json`](strategies.md#which-build-is-deployed-bundle_versionjson) and the
strategies the last `make strategy-mount` recorded for it, each marked as
passing or failing its audit. The two template folders are left out. It reports
what is **on disk**, which is not always what is running: a deploy replaces files
under a runner that keeps executing the code it already imported until it
restarts, so after a deploy restart the runner, then check `/runner` for what it
actually loaded.

`/models` is `/strategies` for `__forecasts__/`: one box per model repository, with the
build from its [`BUNDLE_VERSION.json`](forecasts.md#which-build-is-deployed-bundle_versionjson)
and the models the last `make forecast-mount` recorded for it, each marked as passing or
failing its audit; a repository whose `manifest.py` would not import says that instead of
"none published". It reads the disk too, so after a deploy it shows the build that is
there, and a bare `/forecast` offers what the service has loaded.
For example, `/forecast all all` requests each enabled pairing. A disabled
symbol stays excluded even if the provider still feeds it. A model with no
enabled symbols stays listed and idle.

`/mapping` and `/provider` read the two configuration files back —
[`config/strategies_mapping.toml`](mapping-and-sizing.md#pairing-symbols-with-strategies) and
each `config/data_providers/<provider>.toml` — so they answer "what is this
book configured to do" from the files an operator edits rather than from a
running process. Both tell an **absent** file from an **empty** one, because
those are different instructions: no mapping table means every strategy keeps
the symbols it declares on itself, while a table that maps no pairs means trade
nothing, and the two differ by a deploy. Compare either with `/runner` to see a
deploy that has not been restarted yet. No credential reaches `/provider`: the
plan parser drops every credential-shaped key as it reads the file, and the
vendor key lives in `.env`.

`/demo` is `make demo-signal` run from
the chat, and it is the one command that *does* something rather than asking:
it drives each mounted strategy over four synthetic regimes, publishes the
first entry one of them produces on `SIGNALS_DEMO.<strategy>`, and the broker
answers with a Telegram card and forwards nothing to a worker. It runs inside
the bot rather than in the runner — seconds of CPU per pair, which the live
loop must not spend — and writes nothing to Redis, Postgres or the outbox, so a
running runner is untouched. Its report keeps three outcomes apart: an envelope
that did not leave (transport), a strategy that **raised** while being driven
(the drill's finding — it would raise on a live bar too), and a strategy that
simply declined every regime, which is ordinary and still gets a synthetic
payload so the path is proven. Two notes before `/demo all`: it puts one card
per strategy into the channel, and one bot runs one drill at a time.

Four things are worth knowing before you use the acting commands:

* **`/entries` and `/weekend` stop new positions and nothing else.** The strategy
  still decides on every bar and tick, so an open position keeps its targets, its
  moved stop and its own exit until the cycle ends. Blocking offers a second
  button that also sends a `FLAT`: for that strategy, or for the whole book under
  weekend mode. The block is stored first, and the `FLAT` is sent only once the
  runner has confirmed it. An entry already on its way to the broker when you
  press still completes, and so does one the outbox is still reconciling; the
  `FLAT` waits for the first and lists the second as not closed. Both are kept in Redis and survive a restart. Weekend
  mode covers every symbol, crypto included, and **stays on until you turn it
  off**; `/runner` shows it. The two are independent of each other and of
  `/prevent`: `/allow all` lifts neither. Restart the runner and the bot together
  when you deploy this, because an older runner does not know the block.

* **`/prevent` does not drop bars.** They keep arriving and keep filling the
  window; only the decision is skipped, so `/allow` resumes on the next bar
  with no hole behind it. A strategy that also decides on ticks (`on_tick`) is
  not asked about them either while its pair is paused. It is stored in Redis,
  so it survives a runner restart. It skips the strategy's exits too, so an open
  position is left with its resting stop and target: use `/entries` to stop only
  new positions, or `/flat` to close. `/flat` works even before the first bar
  after a restart has arrived.
* **`/flat` is an ordinary exit.** It goes out as a `FLAT` through the outbox,
  sized and audited like a strategy's own close, labelled `MANUAL_FLAT`. The
  reply says what it closed and what it refused, per cycle. The question before it
  also counts trades that ended here but may still run on a
  [wider risk level](broker-contract.md#risk-levels). A command the
  runner cannot serve — an unknown action, or one that failed — is answered
  with an error rather than left to time out.
* **`/warmup` and `/flush` are served by ingestion**, not by the bot reaching
  into Redis. The stored bars, the staging watermark and the resampler's
  in-flight bucket are one piece of state; dropping the bars from outside would
  leave the other two pointing at bars that no longer exist. Their symbol list
  comes from the data-provider file, so it is the list you edited.

There is no HTTP control plane and this adds none: the bot asks the running
services over NATS request/reply — the same actions `qte-control` uses — and
reads Redis and Postgres directly for `/redis`, `/positions` and `/closed`, so
those three still answer when the runner is down — as do `/strategies`, `/models`,
`/mapping` and `/provider`, which read the mounted directory and the
configuration files, and `/demo`, which drives the mounted strategies itself.
