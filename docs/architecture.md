# Architecture notes

Decisions that are easy to reverse by accident, and why they are the way they
are.

## Why two NATS namespaces

`QTE.<env>.<mode>.<provider>.*` is ours — ticks and candle closes, on **core**
NATS. At twenty ticks a second a dropped tick is replaced by a fresher one immediately, so paying
JetStream's persistence cost for raw market data buys nothing. Candle closes
are different: ingestion stages them in a Redis outbox before publishing and
only removes them after Core NATS accepts the publish. A crash can replay a
close, and the runner rejects it by candle open time; a publish failure cannot
silently erase it.

`SIGNALS.<strategy>` is the **broker's**, on JetStream. Losing a signal loses a
trade. Different guarantees, different transport, and the split is why the
engine can be casual about one and careful about the other.

Before either NATS or HTTP delivery, the runner inserts the exact signal
payload into its Postgres audit table with status `pending`. The row UUID is
also the stable `Nats-Msg-Id` or HTTP `Idempotency-Key`. Timeouts become
`unknown`, block that strategy-symbol pair, and are replayed with the same ID
by the retry loop and on startup; position changes carry applied delivery IDs
so replay is idempotent locally as well as at the broker boundary.

In production both usually live on the same cluster (the broker's). QTE keeps
two configurable URLs anyway, because "the market data bus" and "the order bus"
are not the same concern and one day they may not be the same server.

## Why a bar closes on the clock, not on the next tick

A resampler that closes a bar when the *next* tick arrives publishes the M15
candle two minutes late in a thin session — and every worker downstream expected
it on the quarter hour. `Resampler.flush(now)` runs on a timer and closes any
bucket the clock has passed, regardless of feed activity. A bucket with no ticks
produces no candle: forward-filling a flat synthetic bar would feed strategies a
body that never traded, which corrupts any indicator with a range in it.

The clock also decides whether a bar is *whole*. A process that starts, or
restarts, after a bucket opened builds that bar from the ticks it received and
misses the open and whatever printed before. The resampler marks such a bar
partial, and ingestion completes it from the vendor's bar for the same bucket
before staging it (`qte_ingestion.repair`). History fetched for "today" is the
mirror image: the vendor includes the bucket still forming, so every bar whose
bucket has not ended is dropped rather than stored as closed.

## Why each engine owns its own tables

`signals` is written only by the strategy runner; the backtest tables only by
the replay. Each lives in that engine's own `db/` package with the repository
that reads and writes it, so a change to how signals are audited touches one
engine rather than a module three engines import.

The exception is `engine_events`, which every engine writes and none owns; it
stays in `qte_shared.db`. Ingestion therefore has no `db/` package — it writes
only that shared table. Giving it an empty one, or inventing a table to fill it,
would be arranging the code to match a diagram rather than the writes.

What they do share is one `DeclarativeBase`. Alembic autogenerate diffs the
database against `Base.metadata`, so a model registered on a *different* base
would be invisible to it — and invisibility here does not fail loudly. The table
would never be created, and the next autogenerate would find it in the database,
fail to find it in the metadata, and propose `DROP TABLE`. The same trap applies
to `migrations/env.py`: an engine whose models it does not import is an engine
whose tables Alembic will offer to delete.

## Why Alembic replaced the init script

The schema used to be a `.sql` file mounted into the Postgres image's
`docker-entrypoint-initdb.d`. That hook runs exactly once, on an empty data
directory. Changing the schema afterwards meant either editing a file that would
never run again, or deleting the volume — and the volume is the audit trail.

There is one revision and it needs no extensions. An earlier draft carried
pgvector and an unmapped `signals.embedding` column as a second, optional
revision, on the theory that an agent might later want to ask which past trades
resembled this one. Nothing wrote that column, and an unapplied revision sitting
at the head of the chain is worse than no revision at all: `alembic upgrade head`
is what everyone types, so a step that must be skipped fails the command people
reach for by reflex. It was removed. When vector search is actually wanted it is
a migration written then, against a schema that exists by then.

## Why Redis holds state that Postgres does not

Redis is the hot path's memory: the last tick, the warm-up window, the position
open on each (strategy, symbol). It runs with AOF on, so a restart loses at most
the last write. The runner rebuilds its indicator window from Redis on boot
instead of waiting hours for live candles, which is what makes a restart resume
trading on the next close.

Two keys make that rebuild trustworthy. `qte:<namespace>:decided:<strategy>:<symbol>:<tf>`
holds the newest bar each pair was fed. Closes published while the runner was
down or still starting are the bars newer than it, and the runner replays them
once subscribed — deciding only on those that closed within
`QTE_RUNNER__CATCH_UP_MAX_AGE`, because a late entry trades a price the backtest
never saw. An entry is held to the shorter `QTE_RUNNER__ENTRY_MAX_AGE` as well,
right before it is sent, because the broker refuses a late one without saying so.
`qte:<namespace>:history:provider` names the feed that wrote the candle state:
before anything reads it back, ingestion discards candle lists, open bars and
staged closes that another provider wrote, that no provider was recorded for,
or that are dated after now. Positions are never part of that discard.

Postgres stages each signal as `prepared` before it can go out. The runner
records `unknown` before calling the broker, then `sent_pending` or
`shadow_pending` before persisting the resulting position to both stores.
Only after those writes succeed does the row become `sent` or `shadow`.
Every unfinished phase is revisited with keyset pagination, and its pair
cannot decide again until all older rows are reconciled. Accepted rows only
retry local persistence; they never resend to the broker.

An ambiguous live result, including legacy `pending` rows, is sent again with
the stored payload unchanged, every `QTE_RUNNER__DELIVERY_RETRY_INTERVAL`. What
makes that safe is `algo-trading-broker`, not the transport: it keys each signal
by a digest of its whole payload, under a unique constraint it consults on every
delivery, so the second copy resolves to the first one's row. JetStream's own
duplicate window (120 seconds) only spares it the work. The two windows differ
because the risks do:

- **An entry** for `QTE_RUNNER__DELIVERY_RETRY_MAX_AGE` (60 seconds), and never
  past `QTE_RUNNER__ENTRY_MAX_AGE` (45), because the broker refuses a late one
  without saying so.
- **Any close** for `QTE_RUNNER__CLOSE_RETRY_MAX_AGE` (one hour). The broker holds
  a close to no age, and one that never arrived leaves a position open, so the
  window has to outlast a broker redeploy. It is bounded because it relies on the
  broker still having the first copy on record.

Past its window a row stays `unknown` and its pair blocked, exits included, with
an `ERROR` that names the row: the first copy may have been taken, so neither
"sent" nor "failed" can be assumed. This is the state every ambiguous result used
to land in at once. One lost acknowledgement of an exit then left the position
without any further exit from QTE until somebody looked. A consumer that does not
recognise a repeated payload needs both windows at zero.

The runner also reconciles Redis before processing a new live close and every
`QTE_RUNNER__HISTORY_SYNC_INTERVAL` seconds. Missing cached bars are replayed in
order with the same decision-age limit. Cold windows incorporate backfill that
finishes after startup; initial history warms without inventing past decisions.
Only actual cached bars fill gaps, so closed market sessions create no fake bars.

**One active runner per Redis namespace.** A non-expiring `runner:owner` claim
is acquired before restoration or subscriptions and checked before decisions
and delivery. Graceful shutdown drains callbacks before releasing it. A second
process refuses to start; queue groups do not provide shared strategy state.
There is deliberately no lease timeout or automatic takeover without broker
fencing. After a crash, stop and verify the previous runner is gone, reconcile
outstanding broker outcomes, then explicitly remove only that namespace's stale
ownership key before restarting. Never clear it while an owner may still run.
Redis persistence and retention of this key are required; do not flush or evict
the trading namespace while runners are active.

**Unreadable is not lost.** A claim that is read and belongs to somebody else
stops the runner at once. A claim that cannot be read holds every caller where it
stands, with shadow mode forced on, and is read again each second: no decision
and no delivery happens without a fresh reading. Because the claim never expires,
a Redis that is away cannot have handed it to another runner, so waiting risks
nothing, while stopping used to throw away the decision under way over a single
dropped connection. When Redis answers, shadow mode goes back to the *stored*
switch, a held exit is sent, and a held entry is still subject to its age limit.
`QTE_RUNNER__OWNERSHIP_READ_GRACE` (60 seconds, `0` for none) bounds the wait;
past it the runner stops and the container restarts it.

Three things keep that rule from turning every unclean exit into an outage:

- **A shutdown that is allowed to finish.** `strategy-runner` and
  `data-ingestion` both set `stop_grace_period: 60s`. Docker's default kills
  ten seconds after SIGTERM, before either has drained NATS and released the
  claim — the release is the last thing each does, after the tasks are
  cancelled, the sink or the feeds are stopped and Telegram has been told. The targets that
  take a stack down honour that, and none of them derives the project name it
  acts on: the name differs between the base file and the production overlay,
  so a derived one addressed the wrong stack — `make stop` silently stopped
  nothing, and `make restart` was worse, because `up` creates, so it built a
  second, dev-named half-stack beside the live one. They take the name from
  `PROJECT=`, else `COMPOSE_PROJECT_NAME` (which outranks the files' own
  `name:`, and is how `docs/simulator.md` has an operator run a second
  rehearsal stack), and only otherwise ask the daemon for the one running
  `qte-` project. `make stop` and `make down` then stop every claim holder
  first — the runner, then ingestion (`OWNER_CLAIM_SERVICES`) — each on its
  full grace period and while Redis and NATS still answer, before bringing
  the rest of the project down. By project name `down` cannot read
  `stop_grace_period` out of the compose file, so a service left off that
  list is killed at ten seconds whatever the file says. `make restart` has to build, so it
  needs the compose files and not just the name; it reads back the ones
  compose stamped on the project's containers, which both applies the right
  overlay and lets `up --force-recreate` read `stop_grace_period` out of
  them. With more than one stack up they refuse and ask for `PROJECT=<name>`
  rather than guess which was meant, and `restart` refuses too when one
  project holds containers from two different file sets — with `QTE_ENV=prod`
  in `.env` the base file alone resolves to the same project name as the
  overlay, and recreating the runner on the wrong set would drop `QTE_ENV`
  back to dev against production's Redis namespace and volumes. `restart`
  asks all of that in a pre-flight ahead of its own prerequisites, so a
  recreate that cannot happen refuses in about a second rather than after the
  two minutes `strategy-requirements` spends resolving every strategy repo.
- **The same container takes its own claim back.** A container's PID namespace
  dies with its PID 1, so a runner that *is* PID 1 knows every earlier process
  of that container is gone. Its owner id carries a random token kept on the
  container's writable layer (`QTE_RUNNER__INSTANCE_FILE`), and a held claim
  with that token is replaced atomically instead of refused. This is not a
  lease and not failover: a recreated container has a new token, another host
  has another token, and a host process or `docker exec` has none, so all of
  them are refused as before. Recovery then runs as on any start — an ambiguous
  delivery still blocks its pair. Running the runner under an init wrapper
  (`init: true`) makes Python something other than PID 1 and so turns this off;
  `QTE_RUNNER__RECLAIM_OWN_CLAIM=false` does the same deliberately.
- **A checked way to clear it.** `qte-control owner status` shows every claim's
  key and holder — ingestion takes one on the same terms. `qte-control owner
  clear --service runner` refuses while any runner answers a ping
  or while NATS cannot be reached, asks for the namespace to be typed back, and
  deletes only the holder it displayed. A paused or hung runner does not answer
  a ping, so the operator still has to know that none is left. `--yes` (or
  `make owner-clear YES=1`) skips the typed namespace and nothing else — that
  prompt needs a TTY, which a `make` run from a deploy script does not always
  have, and without one the clear reads an empty line and aborts. Run it where
  the namespace is the running stack's — in production `QTE_ENV=prod` comes from
  the compose overlay, not from `.env`:

  ```bash
  docker compose -f docker-compose.yml -f docker-compose.prod.yml \
    run --rm --no-deps strategy-runner qte-control owner clear --service runner
  ```

- **A deploy that says so before the build.** `make start-prod` runs
  `qte-control owner check` first, which exits 1 when a claim is held — the
  runner's or ingestion's — that nothing answers for. Without it the refusal arrives as a crash loop minutes
  into the build, by which time the container that could explain it is gone. A
  claim whose runner answers is the normal state mid-deploy and passes, and an
  unreachable Redis or NATS reports nothing rather than blocking — the deploy is
  what brings those back up. That last part is why the pre-flight brings
  `redis-cache` and `nats` up itself and waits for them before it reads
  anything: on the `make stop` → `make start-prod` redeploy the stack is down,
  so every claim came back "not checked" and the guardrail passed a stale claim
  straight into the crash loop it exists to prevent. The two hold no claim of
  their own, they are what a claim is read and verified through, and the deploy
  was going to start them anyway; the claim itself survives the teardown
  because Redis keeps its volume. `SKIP_OWNER_CHECK=1` is for the incident where
  ingestion has to be redeployed while the runner's claim is still stale.

A refused start logs `Runner ownership is already held` with the namespace and
the holder, and records an `ownership_refused` event at `ERROR`; the container
then restarts into the same refusal about once a minute. Alert on either — the
log line, or `SELECT ... WHERE event = 'ownership_refused'` on the audit event
table. `ownership_reclaimed` and `runner_owner_cleared` are recorded at
`WARNING`.

A shutdown releases the claim only when every resource closed cleanly: an
uncertain cleanup keeps it, because a queued callback must not run alongside the
next owner. That retention is deliberate but it used to be silent, which left
the next refusal with nothing to explain it once the container and its log were
gone. It now logs `Retaining the runner ownership claim` and records
`ownership_retained` at `WARNING` with the owner id and namespace — so the
reason for a stale claim is in the audit table rather than in a container that
no longer exists.

**One active ingestion per Redis namespace, on the same terms.** A
non-expiring `data-ingestion:owner` claim is acquired right after Redis
connects and before anything reads or rewrites candle state, with the same
container-instance reclaim and the same refusal otherwise
(`QTE_INGESTION__RECLAIM_OWN_CLAIM`, `QTE_INGESTION__INSTANCE_FILE`). Two
ingestion processes do not split the work, they lose it: they share one candle
outbox whose drain is serialised only inside a process, and they bind one
durable MT5 consumer, which hands each of them a different half of the bars.
The refusal records `ownership_refused`, a reclaim `ownership_reclaimed`, and a
shutdown that could not clean up keeps the claim and records
`ownership_retained` — exactly as the runner does.

The drain does not rely on that claim being honoured. It acknowledges a
published batch by comparing the outbox head against the bytes it published,
not by trimming a count, so a second writer that did get in acknowledges
nothing instead of deleting closes nobody published. Those closes could never
be re-staged, because the staging watermark has already passed them; the
batch is simply published again, and the runner drops it by candle open time.

Ingestion keeps each retired candle, including its partial-bar repair state,
until Redis acknowledges staging. It retries that batch before retiring more
bars, bounding the backlog by configured series. Redis stages history and the
candle outbox with an atomic per-series watermark, so a lost response can be
retried without duplicate history/events or deletion of a newer open candle.

That watermark reads any bar at or below it as a duplicate, which is correct for
a forward-only feed and wrong for a vendor replaying the history a part-filled
window is missing — those bars are precisely the old ones. So a replayed
warm-up batch takes the one write that is allowed behind the watermark:
`merge_history_candles` buffers the batch, merges it into the stored window by
open time in a single compare-and-swap against that same watermark, and raises
the watermark without ever lowering it. Such bars are history and not events —
never staged, published or decided on — and the runner picks the merged window
up when it re-reads Redis on the next live close.

**The open position is the exception, and is written to both.** It is the one
piece of hot state whose loss is not merely slow to recover from: a runner that
forgets a live cycle mints a fresh one on the next entry, and the position the
broker is still carrying becomes a ghost nobody will ever close. An empty Redis
cannot distinguish "flat" from "the cache was re-provisioned", so `open_positions`
in Postgres answers that question and the runner re-seeds Redis from it. Reading
the table only then would miss the cache that lost one cycle of several, so boot
reads both every time and settles each difference, and a periodic check keeps the
two equal to memory while the runner is up. That
table is the only mutable row QTE keeps — everything else there is append-only —
which is exactly why it is a table of its own rather than a column on `signals`.

## Why age does not close a position, and the mapping table does

Remembering a cycle across a restart is the right answer, and for a while the
engine paired it with a second rule: a position whose last transition was older
than a window had outlived an outage, so close it. That rule is off by default
now, and the reasoning is worth keeping because it is a trap worth naming.

**Age is not evidence.** A strategy that holds a cycle until its own exit
condition is met can be right to carry one for days — the position untouched
since Tuesday is the position still working. And the outage the rule was meant
to catch is exactly the one nobody can shorten: overnight, a weekend, a host
that needs hands on it. Any window short enough to catch a real outage is short
enough to flatten a position that was still correct, and the loss is silent —
an `R_SL` in the audit trail looks like a decision. So
`QTE_RUNNER__FLUSH_STALE_POSITIONS` defaults to `off`, and the operator who
wants the old behaviour asks for it, with `warn` first to see what it would do.

Nothing is lost by turning it off, because the durability it was compensating
for is real. `_persist_position` writes every transition to Redis *and* to
`open_positions`; `_restore_position` reads the cache first and the table behind
it, re-seeding the cache so the next boot is a hit; Redis runs with AOF on its
own volume and the cycle hash carries no TTL. A restart, a lost cache and a
re-provisioned Redis all come back holding the book.

**What does get closed on start is what the mapping table no longer claims.**
This is the case the age rule was reaching for and missing. A pair dropped from
a symbol's `strategies` list, or a symbol given `enabled = false`, leaves a row
that nothing will ever decide on again: no slot holds it, no bar reaches it, and
its size is charged against the account on every later sizing. The operator's
own table is the evidence the clock never was.
`QTE_RUNNER__CLOSE_ORPHAN_POSITIONS` says what to do, and `close` — the default
— ends the cycle with `FLAT`.

**It reads the declaration, not the slots.** A pair the table still claims but
has no slot for is not a retirement: the strategy failed to load, or its
repository is not mounted. From the slots alone those two are the same
observation, and closing on it would mean one bad deploy flattens the whole
book. So an orphan whose pair is still declared is reported and left open, and
with no mapping table at all — the fallback where each strategy keeps the
symbols on its own class — nothing is closed, because nothing declared any
intent.

`FLAT` rather than `R_SL` here, through `_flatten_orphan_cycle`, which the
operator's `/flat` already uses. It builds the payload by hand instead of
through a `SignalFactory`, because there is no factory for an unmapped strategy
and minting one would need the mapping entry that is precisely what is gone.
The `timeframe` the broker payload requires comes from the `signals` row that
opened the cycle — `OpenPosition` carries none, and reading it back beats
storing it twice where the two copies could disagree. Without that row no
truthful payload exists, so the cycle is refused with that said rather than
closed with a guess. Local state is dropped only on a confirmed send whose
outbox checkpoint also landed, so a `FLAT` the broker rejects — a closed market
over a weekend — leaves the row in place and the next start tries again. A book
that forgot a position the broker still carries is worse than one that still
shows it.

One orphan it will not touch is a pair whose own delivery the outbox has not
reconciled. `_recover_pending_deliveries` cannot settle a pair it has no slot
for, so it leaves it blocked; sending over that would put a second command
against one cycle whose first may already have reached the broker, and because
an unconfirmed close keeps the row it would do so again at every start. That
one is reported and left for an operator.

When the age flush *is* enabled, it closes with `R_SL`, named by the cycle's
`signal_uxid`, rather than with `FLAT`: the flush ends one cycle of a strategy
that keeps running, and `R_SL` says that on its face, where `FLAT` reads as the
end of the strategy's day — the weekend sweep and the start-up orphan close use
it for exactly that. Both are scoped the same way at the worker, by the
`signal_uxid` they carry, so the choice is about what the action means and not
about how much it closes. It also
skips a pair whose delivery the outbox has not reconciled, since flushing over
an ambiguous send would manufacture a second command against one cycle. And it
decides from the slots rather than the table, deliberately: what a pair
believes it holds is the cycle `_restore_position` put on its slot, which came
from Redis in preference to Postgres, and the two can disagree —
`_persist_position` writes Redis first and `OpenPositionRepository.upsert`
swallows its own failure by design. A flush driven by the table would skip
exactly the pair that is only in the cache.

The same section of the boot sequence enforces the other direction of the pair
rule, in every mode including `off`: two pairs must never hold one
`signal_uxid`. The broker groups a whole trade by that id, so a close on either
pair would close the other's position and nothing in the audit trail would
explain the loss. `uq_open_positions_uxid` makes it impossible to write; the
startup check catches rows that predate the constraint or were inserted by
hand, and it refuses to start rather than warning, because every entry and exit
on either pair is unsafe until an operator says which one is real. It reads the
restored slots as well as the table, because `list_open` answers with an empty
list when it could not read at all — a check resting on the table alone would
pass on no data the first time Postgres was slow to accept connections.

## Why the strategy returns intents instead of publishing

Four things a strategy is not allowed to own, all in `SignalFactory`:

1. **Cycle ids** — an entry mints one, every close reuses it. Getting this wrong
   makes the broker render an exit as an unrelated trade.
2. **The bracket** — SL/TP from the intent when set, from ATR/percentage
   defaults when not, so "never send a naked entry" is enforced in one place.
3. **Size** — risk-sized against `QTE_ACCOUNT__CAPITAL` at the pair's
   `risk_percent`. A strategy is never told the balance, which is the whole
   reason the same file can run in a backtest and in production; a strategy
   that sized itself would be sizing against a number it invented.
4. **Timeframe spelling** — QTE says `M15`, the broker's contract says `"15"`.

Both drivers reject an intent naming a symbol other than its slot before
building or committing it. Risk sizing rounds down; an invalid budget or a
quantity below the supported step rejects the trade rather than choosing a
fallback. The ceiling also applies to fallback quantities.

Because both drivers go through the factory, the trading fields in a backtest
report match those sent live. The sink injects the current broker credential
only at delivery; reports, audit payloads and internal mirrors omit it.

## Why the plugin loader imports by path

`__strategies__/` is a mounted volume cloned from a private repo, not an
installed distribution. Requiring it to be pip-installable would drag the
private repo into the public build, and it would trade a fast edit-and-restart
loop for a version bump and an image rebuild on every change to a strategy.

Two consequences follow from "it is a whole repository":

- **Nothing is committed under that path**, not even a `.gitkeep`. `git clone`
  refuses a destination that already contains a file, so a tracked placeholder
  would break the one command the design exists to support.
- **Discovery filters repo furniture.** A bare `rglob("*.py")` would import the
  private repo's own test suite and, if a virtualenv lives in there, walk
  site-packages. Hidden directories and `EXCLUDED_DIRECTORIES` are skipped
  before the importer sees them.

A module that fails to import is logged and skipped — one broken strategy file
should not stop the other four from trading.

Duplicate strategy names are an error, not a warning to skim past: workers
subscribe by strategy name, so two algorithms sharing one would execute against
each other's positions.

## Why the strategy contract is structural, not nominal

The loader does not ask `issubclass(cls, StrategyBase)`. It asks whether a class
*behaves* like a strategy — a concrete `on_candle_closed`, a `name`, a
`history_window()` — and converts the intents it returns into this repo's
pydantic models at the boundary (`coerce_intent`). The audit recognises the
eight signal methods the same way, so a repo that restates the interface is
held to it without ever importing it.

The nominal check would have forced every strategy repository to
`import qte_shared`, and that one import decides a great deal:

- It could not run its own test suite, lint pass or release without this repo
  checked out beside it, and its results would depend on whichever revision of
  the engine happened to be on disk.
- It could not pin its own dependencies. A strategy that wants a particular
  `pandas-ta` would be arguing with the engine's lockfile through a package it
  does not own.
- The engine's refactors would become the strategy repo's problem. Renaming a
  module here would break a repository whose only real dependency on us is the
  shape of a dataclass.

What is actually shared is small and stable: eight action names the broker
validates, twenty intent fields, and the four hooks a driver calls. Both sides
state it independently and `tests/test_plugin_contract.py` pins ours —
including a fixture plugin written without a single `qte_shared` import, driven
end to end into a `BrokerSignal`.

The cost is a second copy that can drift. The mitigation is that drift fails
loudly rather than silently: an unknown action raises where the intent is
converted, in our process with our stack trace, rather than arriving as a 422
from the broker after the trade decision has already been made.

## Why a plugin repo declares a manifest

Discovery prefers a manifest at the repo root — `strategies.py` or
`manifest.py`, whichever the repo chose — exposing `load_all() -> {alias:
class}` over scanning the tree. Declaring both is an error: which alias table
is deployed would otherwise depend on the loader's lookup order.

Scanning asks the engine to guess. It imports whatever is lying around, which
for a strategy repository means a half-finished experiment can start trading
because someone forgot it subclasses a base class — and it makes every file
path a de-facto public API, so moving `gold/m5.py` is a deployment change.

The manifest inverts that. The repo names what it publishes, under the alias the
broker's workers subscribe to, and keeps the freedom to reorganise everything
behind it. It also gives the plugin somewhere to bootstrap its own `sys.path`,
which is what lets a `src/`-layout repository be loaded from a mounted volume
with no install step.

The scan is still there for the one-file case, and the two mix: a loose
`ema_atr_breakout.py` is found beside a cloned repo that brought its own
manifest. What a manifest claims, the scan leaves alone — importing those
modules a second time would register every class twice.

## Why the weekend flat is the engine's job, not the strategy's

A CFD book closes on Friday evening and reopens on Sunday. A position left open
across that gap cannot be stopped out, and Monday's first print reprices it
against two days of news. Something has to be flat before the close.

For a while that something was the strategy. `MT5_GOLD_M5_V2` carried a
`use_weekend_flat` param, a `weekend_flat_time`, a cut-off parser, a term in its
entry gate and a `FLAT` branch in its trade mirror — five places, all correct,
all invisible from outside the file. The trouble is what that implies for the
second strategy on the same instrument: it either copies the five, or it does
not have them. A protection you can forget by omission is not a protection, and
"did anyone remember the Friday cut-off in this one?" is not a question a code
review reliably catches.

So the decision moved, and the declaration stayed. A strategy repository
declares its market's window as data — `flat_from`, `flat_until`, a weekday and
a wall time — in a settings file beside its alias table, published through a
second manifest hook (`load_settings`, alongside `load_all`). The engine parses
it at the plugin boundary and enforces it: inside the window entry intents are
dropped and any open cycle is closed with a `FLAT`. The strategy stops owning
the clock and keeps owning the only part that was ever its business, which is
knowing when its instrument trades.

Three details are load-bearing.

**It is a window, not a cut-off.** A cut-off says when to close and not when the
block ends, so the engine would flatten at 17:00 and the strategy — no longer
holding a gate of its own — would re-enter on the next bar and be flattened
again, taking turns until the market shut. `flat_until` is what makes the block
terminate, and stating the reopen is also the honest way to describe a weekend.

Shortened holiday sessions can start the block earlier through `extra_windows`,
a list of `{flat_from: "YYYY-MM-DD HH:MM", flat_until: "YYYY-MM-DD HH:MM"}`
declarations in that same market zone. These half-open dated windows extend
the weekly block; they cannot reopen a market inside it. Both drivers and the
runner's between-bar sweep use the same predicate. Dates must be maintained
against the broker calendar: neither driver guesses a holiday from a future
bar or invents a fill after the market has already closed.

**The zone is the operator's, not the strategy's.**
`QTE_ENGINE__WEEKEND_FLAT_TIMEZONE` decides whose clock those wall times are
read on, default `UTC`. It sits in the engine block rather than the runner's
because the backtest reads it too: a replay evaluating a different window from
the runner would stop predicting the one thing this feature changes.

**The repository declares the window; the pair switches it.** Whether a market
shuts is the instrument's business, but whether *this* book wants to hold
through it is a risk decision, and those live in the mapping table beside
`risk_percent`. So `enabled` in the declaration is a default, and a pair's
`use_weekend_flat` — `[strategies.<name>]`, `[symbols.<symbol>.params.<name>]`,
or `--param` on a backtest — overrides it. Both drivers resolve it with the same
function from the same params, so the replay keeps predicting the runner. A
window declared `enabled = false` is still parsed, so turning it on cannot
surface a typo on the day it matters; asking for a window nobody declared, or
writing anything but a boolean, stops that pair from starting.

**A setting that will not parse stops the strategy loading.** The alternative is
falling back to "off", which turns a misspelled `flat_form` into a position held
through a shut market — the exact failure the setting exists to prevent. The
loader records it as a load failure, so `make audit` reports it and
`QTE_RUNNER__AUDIT_ON_START=error` refuses to start on it.

The runner has one thing the replay does not: a periodic sweep that also
flattens between bars. Bar-driven evaluation is what keeps the two drivers
deciding alike, and it is not enough on its own — a feed that stalls at 16:50 on
a Friday delivers no further close, and the position rides through the weekend.
The sweep only ever fires at moments that have no bar, which is precisely the
set a backtest cannot represent, so it costs no parity.
`QTE_RUNNER__WEEKEND_FLAT_SWEEP_INTERVAL=0` turns it off.

## Why the strategy interface is one method per action, not one

A strategy could say everything it has to say through `on_candle_closed`, and
for a while it did. The problem is not that the single hook cannot express a
strategy; it is that it does not *declare* one. Reading a class told you nothing
about what it could emit without reading three hundred lines of branching, and
the two questions an operator actually asks — "does this ever take a partial?",
"does it trail its stop, or does the worker?" — had no answer short of reading
the body and hoping.

So `SignalStrategy` names one method per broker action: `long`, `short`, `tp1`,
`tp2` and `sl` required, `r_sl`, `flat` and `tp` optional. The required five are
the two that open a position and the three that close one; a strategy with no
stated stop is not a strategy. The optional three are refinements — `r_sl` is a
stop moved to break-even or trailed, `flat` a close that is neither a target nor
a stop, `tp` the close of a single-target trade — and most strategies hand them
to the resting bracket, which is a legitimate answer and worth stating rather
than leaving as an absence. `tp` came last and is optional for that reason: a
strategy repository written before it still passes the audit.

`on_candle_closed` did not go away; it is still what the drivers call, and
`SignalStrategy` implements it by asking the eight in a fixed order — exits
while a position is open (`sl`, `r_sl`, `tp1`, `tp`, `tp2`, `flat`), entries while
flat (`long`, `short`, first answer wins). The stop is asked before any target
because a bar that both stopped out and reached a target stopped out. A method
returning someone else's action raises: a `tp1()` emitting a `SHORT` would
otherwise reach the broker as a perfectly valid payload.

Two contracts, then, and they are enforced in different places on purpose:

| | `StrategyBase` | `SignalStrategy` |
| --- | --- | --- |
| What it is | what the engine drives | what a strategy presents |
| Enforced by | the loader, at boot | `qte-strategy-audit`, at deploy |
| On failure | skip it, keep trading the rest | non-zero exit, before anything trades |

`StrategyBase` stays minimal because every private strategy repo has to be able
to restate it (see above) — anything added there is something they must all
copy. The requirements live in the signal interface instead, and they are
checked by a tool you run rather than by the process trying to trade, so a
half-migrated repo still backtests.

## Why the audit is a separate service

The loader logs and skips what it cannot drive, deliberately: one broken file
must not stop the other four from trading. That is the right behaviour for a
process holding open positions and the wrong one for a deploy, because "skipped"
and "there were none" are the same line in a log until the P&L does not arrive.

`qte-strategy-audit` runs the same discovery and keeps what the loader discards.
It reuses `StrategyLoader.collect()` rather than growing a second walker — a
second one would drift, and an audit that disagrees with the loader about what
is deployed is worse than no audit. Judgement is what it adds: signature arity,
instantiability, the signal surface, duplicate names, and the mapping table
cross-checked in both directions.

It is its own service, and its own container, because auditing is not trading.
The runner imports strategies to trade them; the auditor imports them to refuse
them, and merging the two would put `inspect.signature` calls and a findings
model in the code path that is supposed to be reacting to a candle close. The
runner does reach for it once, at start-up, and that is the single exception
`tests/test_packaging.py` records by name.

## Why one Telegram message per position, edited in place

A trade is not one signal. The runner emits an entry, then its TP1, maybe a
TP2, a stop or a weekend `FLAT` — posted one notification each, a chat shows
four unrelated messages and whoever reads them has to stitch the position back
together by eye, usually on a phone. So a cycle owns **one** message per chat:
the entry sends it, every later action edits it and appends to its Actions
block, and the header flips from `RUNNING` to `CLOSED` when a terminal action
arrives. `algo-trading-broker` already does this for its own broadcast, and the
body here is deliberately shaped like
`broker/helpers/message_formatter.py` so the same trade reads the same way
whichever service posted it.

The body is re-rendered from the cycle's stored events every time rather than
appended to a string. The header has to change with the cycle, and the message
is the only copy a chat holds: one Telegram rejected has to come back
*complete* on the next action, not missing the action in between.

What identifies a cycle is `strategy` + `symbol` + `signal_uxid`, the triple
the broker groups a broadcast by, plus the state namespace so a paper book and
a live one never edit each other's messages. It is kept in Postgres
(`telegram_cycle_messages`) and not in Redis, for the reason
[Why Redis holds state that Postgres does not](#why-redis-holds-state-that-postgres-does-not)
gives from the other side: a flushed cache would lose both the message id and
the events, and the next action would post a second message for a position
already on screen.

No reply is posted under the message. Telegram notifies nobody about an edit,
which is why the broker also sends a two-line reply under each update — that is
a channel with an audience. Here the chat is the operator's own, the broker's
reply already covers the audience case, and a notification per action would
undo the thing this design is for.

Nothing about it is on the trade path. `note_signal` is synchronous and only
queues; one background worker drains the queue, which also keeps a cycle's
edits in the order its actions happened. `api.telegram.org` is throttled or
silently dropped on plenty of networks, and a send that sits there for the full
HTTP timeout must not stand in front of the next bar. A full queue drops the
newest update with a warning: the signal outbox, not a chat, is the record of
what was sent.

## Why forwarded errors are de-duplicated and filtered

Forwarding `ERROR` logs to a chat is one switch
(`QTE_TELEGRAM__LOG_ERRORS_ENABLED`) and two failure modes, both of which turn
the feature against the incident it exists to report.

The first is recursion. The send path logs its own failures — that is what
makes a misconfigured bot visible at all — so a handler that forwards every
error would answer a dead Bot API by sending another message through it, and
answer that failure the same way. Records from the Telegram modules, and from
the HTTP client underneath them, are filtered out of forwarding for that
reason. The second is the storm: a reconnect loop writes the same line every
second, and a chat that shows it sixty times a minute is a chat nobody reads by
the time the next, different error arrives. Identical errors are suppressed for
a window (60 seconds by default), keyed on the logger, the level and the
interpolated message rather than on the whole formatted text, so two
occurrences of one error collapse even when their tracebacks differ.

The bridge between `logging` and the Bot API is the same one the broker uses: a
`logging.Handler` cannot await anything and may be called from any thread,
while the send must be awaited, so `emit` only formats, de-duplicates and hands
the text to the loop with `call_soon_threadsafe`, and one worker task does the
sending. The handler is attached to the *root* logger, which is where this
repository's console and daily-file handlers already live — one attachment then
covers every module, including whatever a mounted strategy repo logs under its
own name.

Errors default to the **private** chat list and never fall back to the
broadcast one. A stack trace carries file paths, symbols and internal state;
publishing that to a signal channel because an operator filled in only one of
the two lists would be a configuration mistake the code should not make
possible.

The traffic in the other direction is a leak rather than a loop. The Bot API
carries the token in the request path and `httpx` logs every request's full URL
at `INFO`, so the default deployment used to write the token to the console and
to a daily file nothing prunes. `qte_shared/logging_setup.py` formats both of
its handlers through a formatter that rewrites `/bot<token>` out of the
finished line, which keeps the per-request lines useful, covers a traceback
that quotes the same URL, and does not depend on an operator picking a log
level.

## Which services announce themselves

Ingestion, the runner and the optional forecast service send UP and DOWN
messages. Docker tracks the infrastructure containers separately.

The runner announces startup after acquiring its Redis claim, reconciling
the outbox, subscribing to NATS and loading strategies. Forecasts announce
startup after connecting to Redis and NATS, subscribing to the selected
series and checking the latest stored closes. An UP message cannot guarantee
that every selected symbol has enough recent candles.

Each service awaits its lifecycle messages with a bounded HTTP timeout so
the stop message can leave before the event loop ends. Scheduled forecast
delivery collects its own receipts in the forecast process. Telegram delays
there do not hold up the strategy runner.

## Why forecast symbols have their own selection

Ingestion chooses which bars to produce. The [forecast plan](forecasts.md#choosing-symbols)
chooses which closes to subscribe to and which manual requests to accept.
A forecast symbol switch changes neither the provider plan nor the strategy
mapping. Models share one subscription per selected symbol and timeframe.
They read closed candles in the current Redis namespace. An explicitly selected
series can wait for data even if it is absent from the local provider file.

## Why the bot talks over NATS and not to an HTTP API

The broker's bot calls the broker's HTTP API, and copying that here would mean
bringing back the control-plane service this repository deliberately removed
(see `qte_strategy_engine.control`). The actions an operator needs already
exist as NATS request/reply on the services' control subjects, because that
is how `qte-control` has always reached a running runner: a subject, an
`action`, and a reply. The bot is one more client of exactly those.

The bot uses the runner's existing commands. It asks the forecast service
for the active model list and manual runs over `forecast.control` in the same
namespace. The operator ID list is checked before a handler runs.

The commands `/redis`, `/positions` and `/closed` read Redis and Postgres
directly, because the moment an operator
most wants to know what the book holds is the moment the runner is not
answering. The ones that must reach a live process — `/runner`, which reports
in-memory window state, and everything that changes something — have nowhere
else to go, and say so plainly when nobody answers.

`/warmup` and `/flush` reach *ingestion* rather than the runner, and are served
there rather than by the bot writing Redis itself. A warm-up window is three
pieces of state that have to move together: the stored bars, the staging
watermark that decides whether a replayed bar is a duplicate, and the
resampler's half-built bucket. Only ingestion holds all three, so only
ingestion can drop them consistently — a flush from outside would leave a
watermark pointing at bars that no longer exist, and the next close would be
read as a duplicate of its own history.

## Why a paused pair still fills its window

`/prevent` could have dropped the bar. It does not, and the reason is what
happens on `/allow`: a window with a hole in it exactly as wide as the pause
produces indicators that silently disagree with the market, so the first
decision after resuming would be computed on data the market never traded. The
close is therefore fed into the window and recorded as seen, and only the call
into the strategy is skipped.

The gate lives in Redis rather than in the runner's memory for the same reason
shadow mode does: a runner that restarts during a pause must come back paused.
The NATS broadcast that follows a change only decides whether it takes effect
now or on the next bar, which is why the bot reports "stored, but no runner
answered" rather than claiming either.

It is also why `/prevent` is not a substitute for `/flat`. It stops new
decisions; it does nothing to a position that is already open, and a position
nobody is deciding on is a position nobody is managing either.

## Why stopping new positions is a second gate

`/entries` and `/weekend` could have been narrower scopes of `/prevent`. They
have their own record, `qte_shared.entry_gate`, because they act at another
place. `/prevent` returns before the strategy is asked; this gate sits in
`StrategyRunner.emit`, where entries and closes already part ways for the
account ceiling. The strategy is therefore asked on every bar, and a blocked
entry is dropped while every close passes. One record for both would also let
`/allow all` lift a weekend block nobody meant to lift.

Like the account ceiling, it has no replay counterpart: it is an operator's
decision, and a backtest has no operator.

## Why symbol → strategy pairing lives in a file

A strategy declaring `symbols = ("XAUUSD",)` is fine for one strategy and wrong
for a book. The answer to "what is trading gold right now" would live scattered
across a private repo's class attributes, and changing it would mean editing and
redeploying that repo — a code change to express an operational decision.

`config/strategies_mapping.toml` moves the pairing out of the code. It is a
matrix — symbol × strategy × parameters — which is why it is a file rather
than environment variables: flattening a matrix into `QTE_MAPPING__XAUUSD_0`
is how it stops being reviewable. TOML rather than YAML because `tomllib` is
in the standard library and this is parsed inside the trading process.

The real file is git-ignored and `config/strategies_mapping.example.toml` is
not. What you
trade and at what risk is position information; this repo is public. The
template keeps the schema reviewable in history while the book stays out of it,
which is the same split `__strategies__/` makes for the code.

Three details earn their complexity:

- **Parameters layer: per-strategy default, per-pair override.** A
  `[strategies.<name>]` table sets what a strategy runs at everywhere it is
  mapped; a `[symbols.<symbol>.params.<name>]` table restates only the keys
  that differ for one pair. One strategy running tighter on gold than on
  bitcoin is the ordinary case, and the runner builds one instance per pair so
  a strategy carrying state between bars never has gold's last bar deciding
  bitcoin's next one.
- **An absent file is not an empty one.** No file means fall back to what each
  strategy declares — the behaviour from before the table existed. A file that
  maps nothing means trade nothing. Those differ by a deploy, so the table's
  truthiness is "was a file read", not "does it list anything".
- **A name nobody publishes is an error at boot**, not a shrug. The symptom
  otherwise is a symbol that quietly trades nothing, which in a log is
  indistinguishable from a strategy that found no setups.

## Why the engine pins Python 3.13

Nothing in this repo needs it. The runner imports the plugins in
`__strategies__/` into its own process, so the engine's interpreter and its
plugins' have to be the same one — and `pandas-ta`, which they use, requires
≥ 3.12 and hard-pins a `numba` with no 3.14 wheel. The same reasoning puts a
`numpy<2.3` entry in `[tool.uv] constraint-dependencies`: one process means one
resolution, and the constraint belongs where the reason for it is, not as a
bogus upper bound on `qte-shared`'s own numpy dependency.

This is the real cost of the plugin seam: code is decoupled, the interpreter is
not. Nothing makes that go away, so it is written down instead.

## Why there is no control-plane service

There was one — a FastAPI gateway serving health, the audit trail, backtest
triggers and the shadow-mode switch. It was removed because almost everything it
served was already available more directly: listing strategies is `ls`, the
audit trail is a SQL query, running a backtest is a CLI command, and a report is
a file on disk that an agent can open. A web service in front of those is a
process to keep alive, secure and monitor in exchange for a second way to reach
the same data.

The exception is shadow mode, which genuinely has to reach a *process that is
already running*. It pauses a live book without simulating position changes.
Paper/live identity is selected at startup; see [state isolation](state-isolation.md).
The pause is one message on `QTE.<env>.<mode>.<provider>.control`, sent straight to
NATS and no service is needed to carry it.

The runner reads the durable Redis flag before recovery and again before each
delivery, including when a broadcast was lost. A delayed message cannot
overwrite a newer flag. Missing state uses `ALGO_BROKER__SHADOW_MODE`; malformed
or unreadable state fails closed. `ALGO_BROKER__FORCE_SHADOW_MODE=true` overrides
both the persisted flag and runtime controls and never permits live delivery.

Relatedly, `NatsBus.connect` bounds the *initial* connect even though reconnects
are unlimited: nats-py applies `max_reconnect_attempts` to both, so `-1` (what a
live feed wants) would make a first connect against a dead server hang forever.

## Why a closed NATS client is replaced in place

"Reconnects are unlimited" covers a dropped socket, a stale connection and an
expired login. Any other `-ERR` on an established connection, such as an
authorization violation while logins are being changed, a connection limit or an
oversized payload, makes nats-py close the client **for good**. It then discards
its subscriptions and fails every publish. On the broker connection each later
signal was `failed` as "not connected", exits included; the bot and the forecast
service simply went deaf. The process stayed up, so nothing restarted it.

`NatsBus(..., recover=True)` puts a `ConnectionKeeper`
(`src/qte_shared/bus/connection_keeper.py`) behind such a connection. It opens a
new client after 1 to 30 seconds, for as long as it takes, makes the same
subscriptions again, drops the old JetStream context and runs the `on_reconnect`
hooks. The runner's two connections, ingestion's bus and its ingester watch, the
forecast service and the bot use it.

Exiting so that the container restarts was the alternative, and it suits none of
them. A restart dials with the same credentials, so while those are refused it is
a crash loop, and the runner would lose what still works without its bus: it reads
closed candles from Redis every few seconds. What a restart would repair is
repaired anyway: that same Redis pass finds the closes the runner missed, staged
candles wait in ingestion's outbox, and the forecast service catches up in its
hook. Two owners do without the keeper because they already replace their own
connection: the MT5 feed waits on `wait_closed()`, and the chart notifier
reconnects with its next picture.

## Why the fill simulator is pessimistic

Listed in [Backtesting](backtesting.md#cost-profiles). The one worth repeating: when a bar's range covers both
the stop and the target, the simulator takes the **stop**. Without tick data
there is no ordering, and assuming the favourable one is precisely how a losing
strategy backtests profitably.

## Why the runner infers bracket fills

An entry hands its stop and targets to the broker, which rests them and fills
them without notifying the strategy loop (see
[the broker contract](broker-contract.md#what-qte-does-not-do)). The replay's
fill simulator closes the bracket and the replay forgets the cycle; the live
runner, until it learnt to infer fills, forgot a cycle only when QTE itself sent
a close. Every cycle a resting order closed stayed open in its book forever, and
live and backtest disagreed about what was open from the first fill on.

`qte_shared.strategies.brackets` is the simulator's rule restated over an
`OpenPosition`, and a parity test walks both bar for bar.
`qte_strategy_engine.bracket_watch` applies it to every closed bar that joins a
slot's window, before the strategy decides on it — live, caught up, or kept as
history only — and on start over the bars Redis still holds since each restored
cycle's entry. It books the fill without sending a trading signal. For a
terminal action the chart worker can still send the broker an exit picture
on `CHARTS.<strategy>` for the existing Telegram message. A broker request on
`CHART_REDRAW` changes only the picture used by the broker.

What rests on the account is narrower than what the rule books. The worker rests
the stop and **one** target — `tp` on a single-target entry, booked as a `TP`
fill of the whole remaining size; `tp2` on a two-target one. `tp1` is never
rested: the worker takes that partial, and moves the stop to break-even, only on
a `TP1` signal, and the runner sends none for a fill it infers. On a two-target
cycle the booked TP1 is therefore the runner's reading of the bar, not a fill
the account made — a known gap, left open for now
([the broker contract](broker-contract.md#what-qte-does-not-do)).

What the bid bar can say, on the MT5 feed: a long's stop and targets fill at
the bid, which the bar records, and a rising ask reaches a short's stop before
the bid does. **A short's bracket is the exception.** Its stop and targets are
buys filled at the ask, and a falling bid reaches a target first. Booking a bare
touch would drop a short the broker still holds: no later strategy exit or
weekend flat would be sent for it. So a short is judged on the **ask of the same
bar**. Every MT5 bar records its smallest spread, in points; with the symbol's
point (`[provider].points` in the MT5 plan) the candle carries it in price units,
and `low + spread` is the lowest the ask traded: a target at or above it is the
fill the broker made, one below it was never reached. `high + spread` at or
above the stop is a stop the ask surely reached, which the bid alone would have
booked late. What is left is the spread at that very tick being wider than the
bar's minimum. This is the one place the live book departs from the replay's
rule.

A bar without a spread — stored before bars carried one, or a symbol with no
point — falls back to the bid clearing a short's target by a margin: a price
distance per symbol (`QTE_RUNNER__BRACKET_SHORT_MARGINS`, built in for the
mounted symbols at two to three times what each account quotes), else
`QTE_RUNNER__BRACKET_SHORT_MARGIN_BPS` of the price. It used to be the only rule,
with a flat 3 bps: about 15 points on US30, twelve times its spread, and a TP2
the broker filled on 2026-12-08 stayed open in the book. A margin errs one way
by design — a target the broker fills inside it is not booked, and the cycle
stays open until a later bar clears it, price reaches the stop, or the strategy
exits — and a spread wider than it can still book a short early. A feed whose
bars are not bid prices is off by their distance from the bid, on long targets
too.

What it cannot see: a level decided on a tick the bar does not show (inside a
spread, through a gap); a late backfill that inserts a bar between bars already
fed; and fills older than the oldest bar Redis holds at start, which are logged
and left open. `bracket_checked_through` on the cycle makes a re-walk after a
restart idempotent — a TP1 is never booked twice, and the stop it moved is never
tested against the bars before it. `QTE_RUNNER__BRACKET_WATCH=off` turns the
whole thing off.

## Why fill costs live in a profile file, not in the environment

`QTE_ACCOUNT__SPREAD` is one number for the whole engine, and a cost is not a
property of an engine: gold's measured median spread is 0.25, oil's is 0.04,
BTCUSDT's is around 20. Whichever number that variable holds is therefore wrong
for every symbol but one — and the engine's shipped default, 0.04, is oil's.

Passing `--spread` per run moves the problem rather than solving it. The flag
has to be remembered on every invocation, by every script and every agent, and
forgetting it does not fail: it prices gold six times too cheaply and reports
"0.04" with the same confidence it would report a number somebody chose.

So the three costs move into `config/costs.toml`, keyed by symbol and grouped
into profiles — one profile per account type, because an account type is a whole
cost model and not a spread. A Standard account hides its fee inside the spread
and charges no commission; a Zero/Raw account quotes a tighter spread and bills
the commission separately. Both are plausible deployments of the same strategy,
and `--cost-profile` is how one run answers for both.

Three consequences worth stating:

- **Each cost resolves on its own** — flag, then the symbol's table, then the
  profile's `defaults`, then `QTE_ACCOUNT__*`. A profile stating only a spread
  keeps the account's slippage rather than silently zeroing it.
- **The report records which layer won**, per cost, in `costs.sources`, beside
  the profile's name. A price nobody can trace is a result nobody can reproduce,
  and two runs that differ only in account type are otherwise indistinguishable
  on disk.
- **Nothing here reaches the live path.** The runner's fills come from the
  broker, so the module sits in `qte_backtest` — by the rule that what only one
  service uses does not belong in `qte_shared`.

## Why the repo root is searched for, not counted

`qte_shared.config` resolves `.env`, `__strategies__/` and `data/` relative to
the repository root, and it finds that root by walking up until it hits the
`pyproject.toml` carrying the `[tool.qte]` table — not by counting parent
directories.

The difference matters because the counted version does not break loudly.
`engines/shared/src/qte_shared/` became `src/qte_shared/` and lost two levels;
a `parents[3]` would now point somewhere inside the repository, and the engine
would keep starting, silently read no `.env`, and look for strategies in a
directory that does not exist. Identifying the root by a marker is what made
that move a rename rather than a debugging session.

The marker is a table with one key in it and no settings, which is exactly why
`tests/test_packaging.py` asserts it exists: it looks like clutter, and nothing
else would fail loudly if someone tidied it away. It cannot be `[project]`,
which every mounted strategy repo also has, or the first `pyproject.toml` above
a plugin would win.

## Why the strategy sees a bounded window

Both drivers first decide when the closed history contains `warmup` bars,
including the bar just closed. Replay starts at index `warmup - 1`, and its
buy-and-hold benchmark starts at that same close. Exactly `warmup` input bars
are enough for one decision; a shorter history is rejected.

`warmup` is the strategy's declaration and the deployment's decision. A pair
may restate it in the mapping table — `warmup` under `[strategies.<name>]` or
`[symbols.<symbol>.params.<name>]` — and `resolve_warmup` applies it in both
drivers from the same pair params, so a replay still starts on the bar the
runner will. The engine does not police whether the number is big enough,
because that is a property of the strategy's slowest indicator and only the
strategy's author knows it: a count below the declaration logs a warning and
runs. What it does refuse is a count above `history_window()`, since the
runner's deque is capped there and the pair could never finish warming up.

`StrategyBase.history_window()` is read by *both* drivers, and that is the whole
point of it existing. Before it did, the live runner kept a deque of
`max(warmup * 2, 400)` candles while the backtest passed `frame.iloc[:i+1]` —
the entire file. A strategy that read the whole frame therefore computed one
thing on the chart and another in production, silently, and in the direction
that flatters the backtest.

It also made the replay quadratic: 105k bars (about three years of M15) took
roughly twelve minutes, and doubling the history quadrupled the cost. Bounded,
the same replay is linear — measured at exactly 2.00x per doubling — and lands
around five minutes with two indicators.

The rest of that cost is per-bar indicator recomputation, and it is the price of
the guarantee: the backtest calls the same `ema()` on the same window the live
runner will. Making it faster means incremental indicators that carry state
between bars, which is a real design change rather than a tuning exercise.

## Why each service builds its own image

Default Compose startup includes the vendor applications and infrastructure.
The simulator is behind the `dev` profile; `make dev` opts in and explicitly
sets development mode. `make start-prod` uses the production overlay and an
explicit application service list with `QTE_ENV=prod`. Redis, Postgres and
NATS use `restart: unless-stopped`, matching the applications; the migration
job remains one-shot. A stale runner ownership claim still needs the manual
reconciliation described above after an unclean runner exit.

Container Postgres URLs are built from the same `POSTGRES_USER`,
`POSTGRES_PASSWORD` and `POSTGRES_DB` that initialize Postgres, using
SQLAlchemy's URL builder to encode credentials. `QTE_POSTGRES__DSN` remains
the host-tool URL; `QTE_CONTAINER_POSTGRES_DSN` explicitly overrides the URL
inside containers. All applications and the migrator share that resolution.
Changing initialization variables does not rename users or databases in an
existing Postgres volume.

This used to be a uv workspace of six distributions, and `uv sync --package`
cut the images along that seam. It no longer is, because the seam was in the
wrong place: all six services are 612 KB of Python against a 364 MB venv, so
splitting the *code* six ways bought nothing. What costs money is what gets
installed — pyarrow alone is 84 MB, and numba plus llvmlite, which the mounted
strategy plugins drag into the runner's process, are another 104 MB.

So the images are cut by `[project.optional-dependencies]` instead. `QTE_EXTRAS`
in the Dockerfile selects them and `docker-compose.yml` passes the set each
service needs: ingestion takes `tiingo simulator`, the runner takes `broker`,
and the auditor and the migrator take none at all. A live container that never
replays history therefore never installs a parquet stack, which was the point
all along.

Collapsing the workspace cost one thing worth naming. A resolver refuses to
install what a manifest does not declare; a single package cannot refuse
anything, so `from qte_backtest.replay import ...` inside ingestion would simply
work. `tests/test_packaging.py` replaces that guarantee by parsing the imports
themselves and asserting the graph is still a star: a service may reach
`qte_shared` and nothing else. That is strictly the better check — a declared
dependency was only ever a proxy for the import — but it is a check somebody
has to keep running, where the resolver enforced it for free.

## Why the market data vendor sits behind an interface

Explicit `QTE_ENGINE__SYMBOLS` and `QTE_ENGINE__TIMEFRAMES` override the plan.
A symbol override selects the exact symbol list; without a timeframe override,
existing symbols keep their individual planned timeframes and new symbols use
the engine's timeframe list. A timeframe override applies to every selected
symbol. Planned markets stay authoritative; a new symbol requires a market in
`QTE_INGESTION__MARKET_OVERRIDES`. Ingestion and unqualified history downloads
use the same resolver. A present plan with no enabled symbols stays empty;
only a missing plan uses default symbols and timeframes.

`QTE_INGESTION__PUBLISH_TICKS` is shared deployment configuration, read by both
ingestion and runner. When a strategy overrides `on_tick`, or the runner's
explicit tick subscription is enabled, startup refuses a false publication
setting before restoring positions or recovering deliveries. Set the variable
consistently in both processes; Compose uses the shared `.env` for this. This
checks configuration compatibility, not whether the upstream feed is healthy.

Tiingo used to be spelled out in three places: a WebSocket client inside
`data_ingestion`, a REST downloader inside `backtest_engine`, a `tiingo_ticker`
property on `SymbolSpec` in shared, and a settings block on root `Settings`.
Nothing was wrong with any one of them; together they meant a second data
source — a broker feed, a recorded fixture, an exchange API for the crypto leg —
was a change to every engine plus the core config.

So the vendor moved behind `qte_shared/interfaces/market_data.py`, which
declares the two things QTE actually consumes: a `HistorySource` returning the
canonical OHLCV frame, and a `LiveFeed` pushing `Tick`s into a handler. A
vendor is one `MarketDataProvider` — a factory that owns its credentials,
endpoints and ticker spelling and hands back those two objects.

Three consequences are worth naming:

* **The engines never import a vendor.** They call `create_provider()`, which
  resolves `QTE_MARKET_DATA__PROVIDER` through a registry. Adding a vendor is a
  file under `qte_shared/providers/` and a `register_provider` call; swapping one
  is an environment variable. That variable is a comma-separated list, so
  ingestion can run several vendors at once (`mt5,binance`): each feeds the
  symbols of its own plan and stamps them with its own `origin.provider`.
* **The vendor's configuration lives with the vendor.** Root `Settings` carries
  the *choice* (`market_data.provider`) and no vendor block, so a second vendor
  never edits the core config. `QTE_TIINGO__*` is read by
  `qte_shared.providers.tiingo`, its standing values come from the `[provider]`
  table of `config/data_providers/<provider>.toml` (`qte_shared.market_data_plan`), and its key comes
  from one generic `QTE_DATA_PROVIDER_API_KEY` — a credential is the one
  setting that must not be invalidated by changing vendor.
* **Images stay split.** Built-ins are registered as import-path strings and
  imported only when created, and the vendor's client libraries are an extra on
  `qte-shared` (`qte-shared[tiingo]`) rather than a hard dependency. The
  strategy runner installs neither `httpx` nor `websockets` for a socket it
  never opens.

`SymbolSpec` kept the part that is genuinely vendor-independent — which market a
symbol trades on, since that decides which endpoint a provider reaches for — and
lost `tiingo_ticker`, which is now `MarketDataProvider.ticker_for()`.

## Why the indicator window is asked for, not pushed

A vendor that closes its own bars (`Capability.LIVE_BARS`) has no history
endpoint to backfill from, so a QTE starting on a cold Redis used to have no
indicator window at all: the runner climbed one bar per close, which on M15 is
a day and a half for 150 bars. The MT5 ingester runs beside the terminal and
could read those bars in a millisecond. The question was only how to get them
across.

The first answer was to push them. The ingester replayed its start-up window
onto the same subject it publishes closes on, flagged `warmup_bar` and numbered
`warmup_index` of `warmup_total` so the subscriber knew when the batch was
whole. It does not work, for two reasons that are worth keeping written down:

* **The transport de-duplicates the payload.** Bars ride JetStream with
  `Nats-Msg-Id` set to the bar's own `event_id`, which is what makes a
  redelivery harmless. A replayed window is the *same bars again*, so inside
  the stream's duplicate window the stream drops them — silently, with an ack
  that reads like a success. A restart minutes after the last one delivered
  nothing; a restart hours after it delivered the old bars but dropped the
  newest, including the one carrying `warmup_index == warmup_total`, which left
  the subscriber buffering a batch that could never complete. Both failures
  were observed on a running pair of services, not reasoned about: a restart ten
  minutes after the previous one had all 300 of its replayed bars dropped as
  duplicates while the stream reported every publish as stored.
* **The trigger sat on the wrong side.** The ingester knows when *it* restarted.
  It does not know when QTE's window is short — which is the condition that
  actually matters, and which also arises from a flushed Redis, a new symbol in
  the plan, or a state namespace that has never been warmed.

So the direction is inverted. QTE asks: one core-NATS request per planned
series on `<rpc_prefix>.history.<gateway>.<SYMBOL>.<TF>`, answered with every
bar in a single reply. The consequences are the reason it is better rather than
merely different:

* **A window arrives whole or not at all.** There is no series to reassemble and
  no message of it that can be lost on its own, so there is no half-filled
  state to represent. A reply that does not come is a timeout, and a timeout is
  retried.
* **Requests stay out of the stream.** The request prefix may not sit under the
  publish prefix — both sides refuse that configuration — because the stream
  captures its whole subject tree and would store a request as market data and
  answer it with its own acknowledgement before the ingester could.
* **The vendor holds no policy.** Which series are warmed and how deep is
  `history_bars` and the `[symbols.*]` tables on QTE's side. The ingester has no
  warm-up setting left to disagree with them.
* **It is a window, not an archive.** The reply is "the newest *n* closed bars",
  which is why this is `Capability.RECENT_BARS` and not `HISTORY`: a backtest
  download still refuses the provider, and nothing it returns is written to the
  parquet history cache, where it would shadow a real archive at the same path.

QTE does not wait for the vendor and does not poll for it. It starts on
whatever Redis holds; the ingester publishes an announcement once it is
answering requests, and again after every reconnect, and only then does
ingestion compare each planned window against Redis and request the short ones.
A full, current window costs one Redis read. The single announcement that could
go unheard is one made while QTE's own NATS connection was down, and that is
covered by checking once when the connection returns — which is why there is no
timer anywhere in this path.

The replayed-batch reader is still there, in `qte_ingestion.warmup_batches`, so
an older ingester that pushes a numbered window is understood and merged. It is kept for
compatibility, not as a second mechanism: nothing in the current pair of
services emits one.

## Why the simulator is a provider and not a test mode

The provider seam above bought something that was not the point of building it:
a fixture can be a *vendor*. `qte-simulator` is a WebSocket server; the thing
ingestion connects to it with is an ordinary `MarketDataProvider` resolved out
of the same registry as Tiingo. Pointing the pipeline at fabricated data is
therefore `QTE_MARKET_DATA__PROVIDER=simulator` and nothing else — no branch in
`IngestionService`, no `if testing` on the tick path, no second code path that
can rot while nobody runs it.

That is the whole argument for it. An end-to-end rehearsal is only worth
running if the code it exercises is the code that trades, and every `if
test_mode:` in a service is a place where those two diverge.

**It sends ticks, never candles.** The server could publish
`QTE.candle.closed` directly and skip ingestion entirely. Then the exercise
would prove that the simulator can publish a candle, which nobody doubted. Bars
are expanded into the four ticks a bar is made of and `qte_ingestion.resampler`
rebuilds them, so the resampler — the component with the most arithmetic and
the least visibility — is always in the path.

**It serves `LIVE` and refuses `HISTORY`.** A backtest over invented bars would
produce an equity curve, and an equity curve is read as evidence. The one thing
worse than no backtest is a convincing fake of one.

### Why the dev-env check is a function call

`qte_shared.dev_only.require_dev_env` is called before the server binds a port
and before the provider is constructed, and there is no override flag.

A simulator is a component whose failure mode is silent and expensive: it looks
exactly like a feed — same socket, same ticks, same candles — so an engine
wired to one in production would trade synthetic prices and report nothing
unusual while doing it. There is no log line that reads "these bars were
invented". A comment or a naming convention does not survive a hurried
deployment; a raised exception does. An escape hatch would be found and used by
the first person in a hurry, and "we set `ALLOW_PROD=1` for a minute" is not a
sentence anyone wants to read afterwards.

### Why a replay anchors its bars in the future

This is the least obvious thing in the simulator and the one most likely to be
"fixed" by someone who has not hit it.

A resampler closes a bar two ways: a tick lands in a later bucket, or the wall
clock passes the bucket's end (`Resampler.flush`, on a timer). The second one
exists so a quiet market still produces candles on schedule — see *Why a bar
closes on the clock* above — and it is exactly what replaying historical
timestamps runs into. Every bucket a replay fills is already over, so the flush
timer can fire *between* two ticks of the same bar and publish half of it. Not
rarely: three of every four inter-tick gaps are inside a bar, so a replay that
runs for five seconds with a one-second flush interval corrupts roughly four
bars.

So the simulator keeps one forward series per symbol and every command
continues it. `--anchor next`, the default, means *the first bucket nothing has
been sent into yet*; the run marches forward from there, no bucket's end has
passed, and the flush never touches them. Each bar is closed by the arrival of
the next and the last by an explicit sealing tick. Deterministic at three
hundred bars, which is what warming a strategy takes. `--anchor past` is kept
because it exercises the other closing path — the flush — one bar at a time,
where the exposure is the few hundred microseconds four ticks take to arrive.

"The first bucket nothing has touched" rather than "the bucket after the last
bar" on purpose: a loose `tick` is not a bar and does not move the bar cursor,
but it does open a bucket in the resampler, and a bar placed in that bucket
would inherit the tick's price as its open. The same reasoning makes an
unstamped tick, and a `walk`, start from the later of the wall clock and the
series — anything behind the bar the resampler holds open is dropped as late,
loudly but dropped. The result is that the commands compose in any order, which
they emphatically did not before.

The price of all this is candle timestamps that run ahead of the clock, and a
resampler left holding a bar in the future. Both are acceptable in a dev fixture
and neither would be anywhere else, which is the same reason the guard above
exists.

Alternatives that were considered and are worse: throttling the replay (changes
the exposure ratio, not the race); one tick per bar (loses the high and the
low, so nothing with a range in it is being tested); and raising
`QTE_INGESTION__FLUSH_INTERVAL` for the duration (a fixture that requires
reconfiguring the service under test is a fixture testing something else).
