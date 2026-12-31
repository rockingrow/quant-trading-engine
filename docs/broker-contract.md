# The `algo-trading-broker` contract

Everything QTE sends is validated by
[`rockingrow/algo-trading-broker`](https://github.com/rockingrow/algo-trading-broker).
That repo is the source of truth; this page records what QTE relies on, so a
drift is caught by reading rather than by a rejected trade.

Pinned by `tests/test_broker_contract.py`.

## The payload

QTE emits the broker's `WebhookPayload` (`broker/schemas/webhook_schema.py`):

```json
{
  "strategy": "MT5_GOLD_SCALP",
  "symbol": "XAUUSD",
  "timeframe": "15",
  "timestamp": "2026-04-10T22:55:00Z",
  "signal_uxid": "9F2C4B7E18A3D605",
  "position": {
    "action": "LONG",
    "price": 2334.5, "quantity": 0.01,
    "sl": 2329.5, "tp1": 2340.0, "tp2": 2345.0,
    "risk_percent": 3.0, "risk_levels": { "1": { … }, … "5": { … } },
    "tp1_percent": 50.0, "move_sl_to_be": false,
    "use_equity_sizing": false,
    "is_running": null, "is_scale_position": false,
    "scale_strategy": null, "scaling": null
  },
  "indicators": {},
  "inputs": {},
  "token": "shared-webhook-token"
}
```

`action` ∈ `LONG`, `SHORT`, `TP1`, `TP2`, `TP`, `R_SL`, `SL`, `FLAT`
(`qte_shared.models.SignalAction`).

A single-target entry names its one target `tp` instead of `tp1`/`tp2`:

```json
"position": {
  "action": "LONG", "price": 2334.5, "quantity": 0.01,
  "sl": 2329.5, "tp": 2345.0, "tp1": null, "tp2": null,
  "risk_percent": 3.0, "tp1_percent": null, "move_sl_to_be": null
}
```

Field-level notes:

- **`tp` is a single full-position target, and `TP` is its close.** An entry
  carries either `tp` or `tp1`/`tp2`, never both, and
  `BrokerSignal.validate_shape()` refuses the mix here, where the payload is
  built — nothing downstream does. The broker routes signals and never judges a
  bracket, so it relays whatever a producer sends; the worker then rests `tp2`
  when a payload carries it and `tp` otherwise, leaving the unused level alone.
  All three levels are optional on every hop. A `tp` entry gets no
  `tp1_percent`/`move_sl_to_be` default, because there is no partial. `TP` is
  terminal — it closes whatever is left, exactly as `TP2` does at the worker —
  and the worker rests `tp` as the order's take-profit. A strategy returns
  `tp=` on its entry intent and closes with its optional `tp()` method; the
  bracket watch and the replay book a fill of that target as `TP`.
- **`TP` needs a broker and a worker that know it.** `algo-trading-worker`
  and `algo-trading-broker` (with its migration adding `TP` to the
  `signalactionenum` type) must be deployed before a strategy sends one: an
  older broker rejects the `TP` action itself with a 422 (`tp` is simply a field it does not know, and it drops it).
- **A supplied `tp2` with `tp1 = null` is the legacy spelling of one target**,
  still accepted for strategy repositories that predate `tp`. The shared factory
  preserves that null instead of inventing an earlier TP1; the cycle closes as
  `TP2`, and the chart omits a null TP1. Entries without any target still
  receive the default bracket.
- **`timeframe` is TradingView's spelling** — the bare minute count (`"15"`,
  `"60"`), not QTE's `M15`. `qte_shared.timeframes.to_broker_timeframe` converts.
- **`price`/`quantity` are optional in the schema** because a `FLAT` carries
  neither — it means "close everything on this strategy". An *entry* without
  them passes the broker's validation and fails at the worker instead, one hop
  too late, so `BrokerSignal.validate_shape()` rejects it here.
- **`indicators`/`inputs`** are free-form and accepted with extra keys. They are
  the audit context: what the strategy saw and what it was configured with.
- **`quantity` is QTE's number, not the strategy's** — risk-sized against the
  configured account. See *Sizing* below.
- **`use_equity_sizing` mirrors `inputs.use_equity_sizing`**, which is the
  pair's ``use_equity_sizing`` in `config/strategies_mapping.toml`. QTE reports
  it and does not obey it: sizing is off a fixed capital either way.
- **`is_running`** is filled by QTE when the strategy leaves it unset: true on a
  partial that leaves a runner behind, false on the action that finishes the
  trade.
- A close **restates what the entry established** — `risk_percent`,
  `tp1_percent`, `move_sl_to_be` and the scaling block — so a worker reading one
  message can re-sync the trade from it. Anything the strategy sets on the close
  itself wins; it is describing the trade *now*. The one exception is
  `risk_percent`: the close always restates the risk the cycle was sized at,
  because that figure is the engine's, not the strategy's (see [Sizing](#sizing)).

## Sizing

QTE decides how big every entry is. A strategy is never told the balance — that
is what keeps a backtested file and a traded file the same file — so it proposes
at most a *proportion* and the engine converts it into units:

```
quantity = QTE_ACCOUNT__CAPITAL x risk_percent / 100 / |price - sl| / contract_size
```

Read it as "risk this many currency units if the stop is hit". `risk_percent`
comes from the pair's entry in `config/strategies_mapping.toml`, falling back to
`QTE_ACCOUNT__RISK_PERCENT`. `examples/algo-trading-broker/entry.long.json` is
this arithmetic: $1,000 at 3% over a $5 stop is 6 units.

**The payload's `risk_percent` is always the one the quantity was sized at.** A
strategy may state a `risk_percent` on its entry, and by default that value is
overruled by the pair's own. A pair whose mapping sets `dynamic_risk = true`
is sized at the strategy's value instead, so a strategy can risk less on a
weaker setup and more on a stronger one:

```toml
[symbols.XAUUSD.params.SOME_STRATEGY]
risk_percent     = 3.0    # the base: what an entry stating no risk is sized at
dynamic_risk     = true   # size each entry at the risk_percent its strategy states
max_risk_percent = 5.0    # the pair's ceiling; unset, it is risk_percent (lower only)
```

The entry is sized at `min(stated, max_risk_percent, QTE_ACCOUNT__MAX_RISK_PERCENT)`.
`QTE_ACCOUNT__MAX_RISK_PERCENT` is an account-wide ceiling over every pair,
dynamic or not, and `0` (the default) leaves it off. An entry stating a
`risk_percent` that is not a finite number is refused on every pair, and on a
dynamic pair so is one that is not positive. It is not sized at a default
instead. Neither key reaches the payload's `inputs`, even when a strategy echoes
its params there. A worker that sizes from `risk_percent` itself, and not from
`quantity`, therefore lands on the same size QTE computed.

### Risk levels

The pair's `risk_percent` is the book's default. Every entry also offers itself at
the levels 1 to 5, where level N risks N percent, for a worker whose owner picked
one (`/risk` in the broker's bot, or the worker's own `.env`):

```json
"price": 2334.5, "quantity": 6.0, "sl": 2329.5, "tp": 2345.0, "risk_percent": 3.0,
"risk_levels": {
  "1": { "price": 2334.5, "quantity": 3.4638, "sl": 2331.613, "tp": 2340.562, "risk_percent": 1.0 },
  "5": { "price": 2334.5, "quantity": 7.7459, "sl": 2328.045, "tp": 2348.055, "risk_percent": 5.0 }
}
```

- The distances to the stop and to every target are the default's times
  `(level / default) ^ risk_level_exponent`, so the reward-to-risk ratio stays. The
  exponent is a mapping key of the pair, from `0` (only the size changes) to `1`
  (only the bracket does); `0.5` when omitted. It does not reach `inputs`.
- `quantity` is the rule above at the level's risk and stop.
- `price` is the same on every level: workers fill at market.
- A level equal to the default repeats it exactly. A level above
  `QTE_ACCOUNT__MAX_RISK_PERCENT` is offered at that ceiling. One whose own
  bracket cannot be traded (a target below zero) keeps the default stop and targets
  and changes the size alone. Only a level too small for one quantity step is left
  out; the worker then sizes the default bracket at that percent itself.
- `risk_levels` is `null` on a close, and on an entry that has no stop to size from.
- `TP1` names a quantity of the default entry. A worker that sizes the partial by it
  must scale it by its own entry size, or level 1 would close nearly everything.
- **The strategy follows the default bracket only.** When the default stop or target
  is hit, the cycle leaves the book and the strategy sends no exit for it any more. A
  worker on a wider level then has the stop and target resting on its platform. QTE
  keeps following such a cycle until the widest level is hit too
  (`src/qte_strategy_engine/wider_levels.py`), and sends a `FLAT` for it at the weekend
  cut-off and on an operator's `/flat`. After a restart without that pair in the
  mapping, `QTE_RUNNER__CLOSE_ORPHAN_POSITIONS=close` ends it like any other cycle of
  an unmapped strategy, without a `price`. It is not counted against
  `QTE_ACCOUNT__MAX_OPEN_POSITIONS`, and needs `QTE_RUNNER__BRACKET_WATCH=on`. On a
  narrower level a later exit finds nothing left to close.

A level is another bracket, not the tested trade with less money on it. Measure one
with `qte-backtest run --risk-level N`. That run is an approximation: its strategy
sees the level's fills, while live it sees the default's.

The capital is **fixed** — it does not compound as the account moves. Sizing off
running equity would make a backtest's later trades depend on its own earlier
P&L, so two runs differing by one early trade would be sized differently for the
rest of the file and could not be compared. `use_equity_sizing` therefore travels
on the payload for the broker to act on and changes nothing here.

An entry that cannot be sized — no stop, or a stop on the entry price — falls
back to `QTE_RUNNER__DEFAULT_QUANTITY` (live) or `--quantity` (backtest). A
strategy that proposes `quantity=0` is declining the trade and is not sized into
one.

Closes are expressed in the size QTE holds, not the size the strategy thinks it
holds: the ratio between the two is remembered on the cycle, every close the
strategy emits is multiplied by it, and the result is clamped to what remains.
A close naming no size gets one — `TP1` takes `tp1_percent` of the **entry**
quantity, everything else takes the remainder. `FLAT` is the exception: it
closes the whole remaining size and carries none by contract.

`FLAT` is not wider than the other closes, despite the name. The worker scopes
it to the `(strategy, symbol)` the payload names, and — when it tracks positions
per cycle (see [below](#the-trade-cycle)) — to the one ticket that payload's
`signal_uxid` resolves to, leaving the strategy's other cycles on that symbol
running. A `FLAT` whose `signal_uxid` matches no tracked position closes nothing
rather than falling back to a symbol-wide close.

`qte-backtest run` uses the same sizer, so a backtested trade is the size the
runner would have sent.

## The two ids

| | `signal_id` | `signal_uxid` |
| --- | --- | --- |
| Minted by | the broker, per persisted signal | **QTE**, per trade cycle |
| Unique per | one action | one whole trade |
| Used for | de-duplication at the worker | correlating a close with its entry |

QTE only ever sets `signal_uxid`. An entry mints it; every TP/SL/FLAT that
follows reuses it. It is exactly 16 uppercase **hex** characters, `[0-9A-F]` —
the broker's `uxid_helper` 422s anything else, so `qte_shared.models` validates
the shape locally before a trade decision depends on it. (The broker's own
examples are lowercase; QTE normalises rather than rejecting, so either spelling
round-trips.)

Hex, not merely alphanumeric. A strategy that mints its own id must keep to that
set: an id with a letter G–Z used to pass QTE's own validator, and on the NATS
transport the loss was silent — JetStream acked the publish, so the outbox
recorded `sent` and the cycle was opened, while the broker's `SignalWorker`
terminated the envelope as invalid and no worker ever saw the trade. Use
`qte_shared.models.new_uxid()`.

## What time a signal carries

`timestamp` is the moment the decision was made: the **close** of the bar the
strategy decided on, which is one timeframe after the `open_time` the bar is
keyed by. Both drivers stamp that same instant, so a replayed payload is the
payload the broker would receive. A tick-driven signal carries the tick's own
time, and a signal the runner raises between bars — the weekend sweep, a stale
or orphan close — carries the wall clock.

The clock a strategy sees is a different one. `StrategyContext.now` is the bar's
**open** time, because the frame handed to the strategy is indexed on open times
and the weekend calendar gate is calibrated against them in both drivers. So
`context.now` and the `timestamp` of the payload that decision produces differ
by one timeframe, by design: the first is where the strategy is in the series,
the second is when the order left.

It is not cosmetic. The broker replays recent signals to a worker that
reconnects, and the worker drops any entry older than its retry window (60
seconds by default) measured against this field. A signal stamped with its bar's
open time is already one whole timeframe old when it is published, so on M15 or
slower it could never be replayed.

### How old an entry may be

The broker holds a new `LONG`/`SHORT` to a limit measured on this field. When it
first handles one, a `timestamp` more than `SIGNAL_MAX_AGE_SECONDS` (60 by
default, `0` off) from its own clock, in either direction, gets the signal stored
as `REJECTED`. No worker sees it. The broker's operator channel is told, **the
producer is not**: on the NATS transport the publish was already acked, so QTE
would record `sent` and open a cycle no account holds.

| | Held to the limit |
| --- | --- |
| Entry published on `SIGNALS.<strategy>` (the `nats` transport) | always |
| Entry through `POST /secret/webhook` (the `http` transport) | only with the broker's `SIGNAL_MAX_AGE_GATES_WEBHOOK=true` |
| Any close | never for its age, but refused when its cycle's entry was `REJECTED` |
| `SIGNALS_DEMO.<strategy>` | never |

So QTE refuses a late entry itself. `QTE_RUNNER__ENTRY_MAX_AGE` (45 seconds by
default, `0` off) is checked right before the send, on both transports and in the
paper book, whichever way the entry got there: a bar caught up after a restart, a
delayed tick, or a `prepared` outbox row recovered later. A refused entry is a
`failed` row whose error names its age, it opens no cycle, and the pair trades
again on its next bar. A close is sent at any age.

It is QTE's **copy of a number it cannot read**: keep it below the broker's limit,
with room for the publish and the broker's queue, and change the two together.
An ambiguous entry past it is not resent even inside
`QTE_RUNNER__DELIVERY_RETRY_MAX_AGE`; its pair stays blocked for reconciliation,
because the first attempt may have been taken. See
[when the answer is lost](#when-the-answer-is-lost).

A replay decides every bar at its close and has no such delay, so an entry
refused here is a trade the backtest took and live did not.

## The trade cycle

**As many cycles per (strategy, symbol) as the strategy opens.** Nothing caps
the count per pair: an entry that fires while positions are already open stacks
another one beside them, both live and in the backtest, so a replay still
predicts what live trading does. The one ceiling that exists is on the account
as a whole, is off by default, and is described [below](#the-one-ceiling-and-why-it-is-on-the-account).

Each is its own cycle: its own `signal_uxid`, minted on its entry, and its own
bracket. Every `TP1`/`TP2`/`TP`/`SL`/`R_SL`/`FLAT` carries the `signal_uxid` of the
one cycle it closes — QTE refuses an unnamed close while more than one is open,
and the weekend flat, the start-up orphan close and the optional stale-position
flush each send one close per cycle. The
worker must keep the positions apart by that id, on a hedging account: a netting
account would merge them into one position and lose every bracket but the last.

That is a deployment precondition, not something the payload can enforce. The
worker only makes `signal_uxid` part of the key it tracks a position by when it
is configured to hold several positions per symbol — `FOREX_ALLOW_MULTI_POSITIONS_PER_SYMBOL`
on `algo-trading-worker`, which is off by default and itself requires that
worker's verified hedging mode. With it off, the worker addresses positions by
`(strategy, symbol)` alone: the second cycle QTE opens on a pair is rejected
there, and a close naming one cycle acts on whichever position that pair-level
key resolves to. Stacking cycles on one pair therefore needs the toggle on at
the worker, not only the ids QTE already sends.
The only entry QTE still refuses is one reusing the id of a cycle already
open.

### The one ceiling, and why it is on the account

`QTE_ACCOUNT__MAX_OPEN_POSITIONS` caps how many positions the runner will hold
across **every strategy and symbol together**. `0`, the default, means uncapped
and nothing above changes.

It exists because the account has a limit of its own and QTE cannot see it. The
worker that places the orders counts every active position on the account,
whatever strategy or symbol it belongs to, and refuses an entry past its own
limit. QTE never hears about that refusal — the publish was acked, the webhook
returned 200, and the order was declined two hops later with nothing coming
back (see [What QTE does not do](#what-qte-does-not-do)). The cycle stays in
QTE's book, and from then on its `TP1`/`TP2`/`TP`/`SL`/`R_SL` go out on schedule
against a position the account does not hold.

So this setting is QTE's **copy of a number it cannot read**. Set it to
whatever the account actually enforces, and change the two together; leaving it
at `0` keeps the behaviour where the engine can overrun the account silently.

Three things to know about it:

* **It is not a per-pair cap.** Pairs each stay inside their own book and
  overrun the account between them, which is exactly the case a per-pair cap
  cannot see. Nothing limits one pair's cycles.
* **Closes always pass.** Only entries are refused. A full book must never trap
  a position that needs getting out of.
* **First come, first served.** With the book full, the pair whose bar closes
  first takes the slot. There is no priority between strategies.

A refused entry is logged at `WARNING` and written to the engine's events table
as `entry_refused_account_full`, naming the count and the ceiling — a book that
has gone quiet is always visible in the log, never silent.

The backtest has no counterpart to this and cannot have one: a replay runs a
single strategy, and the ceiling is a property of the account that the whole
book shares. A configured ceiling therefore makes the traded book a subset of
the replayed one, which is why the default is off.

A cycle ends on `TP2`, `TP`, `SL`, `R_SL` or `FLAT` — and also on a `TP1` that happens
to close the entry's whole quantity. A strategy taking "50%" of a position that
was sized at one unit has finished the trade, and treating that as a partial
would leave the runner holding a cycle the broker is done with, refusing every
entry that follows.

Deciding that needs the entry size and what is left of it, so the runner keeps
a whole record (`qte_shared.models.OpenPosition`) rather than a bare id, and
writes it **twice**:

| | Redis | Postgres |
| --- | --- | --- |
| Key | hash `qte:cycle:<strategy>`, field `<symbol>\|<signal_uxid>` | `open_positions`, one row per cycle, unique on `signal_uxid` |
| Role | hot copy, read on every bar | durable copy |
| Read on boot | first | when the cache has nothing |

The fallback is the point. An empty Redis is ambiguous — it means "flat" and it
means "someone re-provisioned the cache" — and reading it the wrong way opens a
second cycle against a position the broker is still carrying, leaving the first
one a ghost nobody will ever close. When the table answers, the runner re-seeds
Redis so the next boot is a cache hit again.

Bare-uxid values written by earlier runners are still read: the size is unknown,
so such a cycle stays open until a terminal action ends it.

## Transports

`ALGO_BROKER__TRANSPORT` selects which of two carries the payload:

| | `nats` (default) | `http` |
| --- | --- | --- |
| Destination | JetStream `SIGNALS.<strategy>` | `POST /secret/webhook` |
| Why | The broker's own webhook endpoint writes to that same stream, so we inherit its persistence, retry and de-duplication with no HTTP hop in the trade path. | Slower, but it is the path that verifies the `token` field. |
| Auth | Access to the NATS cluster **is** the authentication. | `ALGO_BROKER__TOKEN`, matched against the broker's. |
| Use when | QTE and the broker share a trusted/private NATS cluster. | Anything crosses a boundary you do not control. |

The engine also mirrors every emitted signal on `QTE.signal.emitted` and rows
it into Postgres, whether it was delivered, shadowed or failed.

### `nats` (default)

Publish `{"payload": {...}}` to JetStream subject `SIGNALS.<strategy>`, stream
`SIGNALS`. This is the broker's *internal* durable webhook buffer: its own
`POST /secret/webhook` enqueues onto the same subject and its `SignalWorker`
consumes it, so QTE inherits that persistence, retry and de-duplication without
an HTTP hop in the trade path.

Two consequences worth stating plainly:

- **The `token` field is not verified on this path.** Access to the NATS cluster
  is the authentication. Keep the broker's NATS private, or set a NATS token.
  A broker running one login per role (its `NATS_USER=broker`) expects
  `ALGO_BROKER__NATS_USER=engine` with its `NATS_ENGINE_TOKEN` as
  `ALGO_BROKER__NATS_TOKEN`. That login may publish on `SIGNALS.>`,
  `SIGNALS_DEMO.>` and `CHARTS.>`, subscribe to `CHART_REDRAW` and read the
  `SIGNALS` stream's state, and nothing else: a new subject needs the broker's
  `config/nats/users.base.conf` changed first. Replies to it arrive on
  `_INBOX_engine.>`. **This mode needs QTE on its own NATS server**: when
  `QTE_NATS__URL` (or the MT5 ingester) points at the broker's, QTE's bus has no
  login there and QTE stops completely.
- **QTE never creates or reconfigures the `SIGNALS` stream.** The broker owns
  it; editing another service's durability guarantees from here would be a bug.

Each outbox row carries a stable `Nats-Msg-Id` across its retries. A confirmed
send only retries local persistence.

#### When the answer is lost

A publish that times out may or may not have been stored. On both transports QTE
sends the stored payload again, unchanged, and relies on the broker to recognise
it: `signals.idempotency_key` is a digest of the whole payload except `token`,
unique, and looked up on every delivery.

| | Sent again for | Afterwards |
| --- | --- | --- |
| `LONG` / `SHORT` | `QTE_RUNNER__DELIVERY_RETRY_MAX_AGE` (60 s), in practice until `QTE_RUNNER__ENTRY_MAX_AGE` (45 s) | row stays `unknown`, pair blocked |
| Any close | `QTE_RUNNER__CLOSE_RETRY_MAX_AGE` (3600 s) | row stays `unknown`, pair blocked |

So **the broker must keep recognising a repeated payload for at least an hour**.
A change there that deletes `signals` rows sooner, or puts something into the
digest that differs between two copies, has to lower these windows first. Zero
turns a window off.

### `http`

`POST {ALGO_BROKER__HTTP_URL}/secret/webhook` with the payload as the JSON body.
This path *does* verify `token` (`ALGO_BROKER__TOKEN`, matched against the
broker's). Use it across any boundary you do not control.

What comes back decides whether the outbox reconciles. A refused connection
and a 4xx sent nothing the broker acted on, so they are `failed`. A timeout, a
connection dropped after the request was written, and any 5xx — a proxy's 502
or 504 says nothing about whether the broker took the signal — are `unknown`,
and the pair stays blocked until the outbox settles it by
[sending it again](#when-the-answer-is-lost). The request carries the
outbox row id as `Idempotency-Key`.

The sink injects the current `ALGO_BROKER__TOKEN` for both transports at send
time. Reports, persisted audit/outbox payloads and internal signal mirrors omit
the token, including when serializing a legacy signal that still contains one.
Trading fields remain unchanged. Existing historical files and database rows
are not automatically rewritten by this change.

### `SIGNALS_DEMO.<strategy>` — the drill, not a transport

Not a transport a signal is ever delivered over. `make demo-signal` publishes
the *same* envelope on core NATS subject `SIGNALS_DEMO.<strategy>`
(`ALGO_BROKER__DEMO_SUBJECT_PREFIX`), where the broker's `DemoSignalConsumer`
renders the Telegram card a real signal would get and forwards nothing to a
worker. It is what proves the path for one strategy without a position being
opened — see `src/qte_strategy_engine/demo_signal.py`.

The first token is `SIGNALS_DEMO` rather than `SIGNALS.DEMO` because the
broker's stream captures `SIGNALS.>`: a demo published one token deeper would be
stored in the buffer `SignalWorker` drains and fanned out like any other signal.
Nothing on this subject is durable (no stream backs it), nothing is persisted
into the broker's `signals` table, and `token` is unverified here for the same
reason it is unverified on `SIGNALS.<strategy>`.

### `CHARTS.<strategy>` — the position chart, not a signal

A picture, never an order. At a cycle's entry and at its close the runner
publishes a JSON envelope on core NATS `CHARTS.<strategy>`
(`ALGO_BROKER__CHART_SUBJECT_PREFIX`): `schema_version` `1`, `strategy`,
`symbol`, `timeframe` (`M15`), `signal_uxid`, `kind` (`entry`/`exit`),
`action`, `created_at`, a plain-text `caption`, `demo`, and the PNG in
base64 as `image_png`. The broker stores it on disk and attaches it to the
cycle's broadcast message, which becomes a photo with the cycle's body as its
caption (cut to 1024 characters); the exit picture replaces the entry one. The
broker does not show `caption` — it is for QTE's own chats. Charts for signals
require delivery `sent` or `sent_pending`. For an inferred bracket close the
runner checks the entry's delivery, consulting the audit for a missing or
unsettled cache record.
Shadow cycles stay local. The broker applies an exit picture once its own
cycle is `CLOSED`, even if the picture arrives first.
The runner builds the envelope in `src/qte_strategy_engine/chart_notify.py`.
The broker reads it in `broker/services/chart_service.py`.

Exit envelopes include `exit_at` (the pictured UTC time) and `exit_price`.
`created_at` is only the render time. When the stored broadcast close differs
or a worker closes before the exit picture arrives, the broker can request a
replacement on core NATS `CHART_REDRAW`. The request contains `schema_version`
`1`, `strategy`, `symbol`, `signal_uxid`, `action`, `exit_at` and `exit_price`.
Only a live chart worker with broker publishing enabled handles it. It reads
the matching delivered entry in its own namespace, renders from cached bars
and replies with an exit envelope to the request inbox. It changes no position,
strategy state, signal, outbox row or local Telegram message.

## What QTE does not do

- It does not need a worker. QTE and the broker together are a complete signal
  service: the broker broadcasts accepted signals on Telegram whether or not
  anything executes them. Workers are optional consumers, so a signal that none of
  them takes is a normal outcome and not a delivery failure.
- It does not subscribe to `{strategy}`, `ADMIN`, `SYSTEM` or `TRADE`. Those are
  the broker↔worker conversation; QTE is upstream of all of it.
- The strategy loop receives no execution feedback. A worker's fills go to the broker's
  `TRADE` subject and land in *its* database. Reconciling QTE's `signals` table
  against the broker's is a deliberate cross-check between two independent
  records, not a gap to be closed by wiring them together.
- It does not send a trading signal when the resting bracket fills. The entry carries
  `sl` and its targets, and the **worker** rests `sl` and **one** target on the
  order — `tp`, or `tp2` on a two-target entry (the broker itself rests
  nothing). The trading platform fills those on its own, and a strategy whose
  bracket filled sends no close.
- **`tp1` is never rested.** The worker takes the TP1 partial and moves the
  stop to break-even only when it receives a `TP1` signal, and QTE sends none
  for a `tp1` its bracket watch infers. On a two-target cycle the runner's book
  therefore records a TP1 partial and a break-even stop that did not happen on
  the account: the position stays whole with its original stop until `tp2`, the
  stop or a strategy exit. This is a known gap (audit 2026-12-16, §2.1), left
  open for now; a single-target entry (`tp`) has nothing to miss.
- After a bracket fill QTE still has to know the
  cycle is over — otherwise it stays open in the runner's book, Redis,
  `open_positions` and Telegram for good — so the runner **infers** the fill
  from its own closed bars with the fill simulator's rule (stop before target on
  a bar that covers both; TP1 takes its share of the entry size and moves the
  stop for the *next* bar; a short's stop and targets, bought at the ask, are
  judged on the bar's ask — its bid plus the spread the bar records — or, on a
  bar without one, its target has to be cleared by the bid with a spread margin)
  and books it: the cycle leaves or shrinks, an
  `engine_events` row `bracket_filled` is written, and the Telegram message
  says the close was inferred. Nothing is staged in the outbox. Only an exit
  picture can be published on `CHARTS.<strategy>`. The factory refuses a
  strategy's own exit for what its bracket already took, such as a close naming
  a cycle no longer open or a second `TP1`, in the replay and live alike.
  Where the inference can be wrong, and what
  it cannot see: [architecture notes](architecture.md#why-the-runner-infers-bracket-fills).


## Strategy exit explanation

On close signals the factory copies a nonblank intent reason into the optional
top-level `exit_reason` field, trimmed to 128 characters. HTTP and NATS carry
the same field. For example, `H6_RED_CANDLE` identifies a strong bearish
six-hour candle. A full strategy-triggered early exit always reports `R_SL`,
whether the position gained, broke even or lost. A bare `R_SL` carries
`STRATEGY_EXIT` when no more specific reason is available.

Resting bracket fills, partial `TP1` and `FLAT` keep their own actions.
For explicit strategy reports of bracket fills, use the action name as the
reason or `CLOSE_ABOVE_SL` / `CLOSE_BELOW_SL` for stop backstops. Legacy
untagged target and stop reports keep their actions.
