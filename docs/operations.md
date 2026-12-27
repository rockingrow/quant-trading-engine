# Operating a running engine

## Shadow mode: the delivery pause

There is no web service. The one control that genuinely has to reach a *running*
process is the delivery pause. Paper and live use separate state selected by
`QTE_STATE__MODE` at startup. The pause travels on scoped NATS subjects. See
[state isolation and deployment transitions](state-isolation.md) before
changing an existing deployment:

```bash
uv run qte-control shadow status   # is it paper or live right now?
uv run qte-control shadow on       # pause delivery to the broker
uv run qte-control shadow off      # resume a live namespace; prompts for confirmation
uv run qte-control ping            # which runners are up, and in what mode
```

The flag is written to Redis first and broadcast second, so a runner that starts
*after* the broadcast still comes up in the mode you last chose. If NATS is
unreachable the command says so explicitly rather than reporting success.

## Is everything connected?

`make status` prints the stack's containers (and
the tailnet peers, with Tailscale on), then asks every link the engine depends
on and exits non-zero if one is down:

```text
State namespace: prod:live:mt5
  [ OK ] Redis            redis-cache:6379, runner claim held by 7c1e…
  [ OK ] Postgres         postgres-audit:5432/qte_audit
  [ OK ] NATS (QTE)       nats:4222
  [ OK ] strategy-runner  4 slot(s), delivering LIVE, namespace prod:live:mt5
  [ OK ] data-ingestion   providers mt5, 6 series, newest bar 2026-10-12T10:00:00+00:00
  [FAIL] Ingester (mt5)   no NATS client is subscribed under INGESTER_RPC.history.mt5 — …
  [ OK ] Broker           broker-nats-relay:4222: SIGNALS stream holds 0 undelivered signal(s); broker_signal_handler is pulling
```

The runner and ingestion answer a `ping` on their control subjects. So does the
optional [`qte-forecast`](forecasts.md), listed only while it is switched on and never
as more than a `[WARN]`: nothing that trades needs it. The MT5
ingester and the broker are other machines with no ping in their contracts, so
neither is sent anything: the ingester is read off the NATS server's client
list (`/connz` — is anyone subscribed to the history request subject), and the
broker off its `SIGNALS` stream — a stream nothing is pulling from is a broker
that is down. Every probe is read-only. It runs inside a service container
(`qte-control status`), because that is where the stack's real namespace and,
with Tailscale on, the relay to the broker both live.

## Checking forecast coverage

Run `make forecast-check` to inspect the file on disk. Compare it with `/forecast`
for the running plan and `/models` for the mounted build. After changing
[forecast symbols](forecasts.md#choosing-symbols), use `make forecast-restart`.
The provider and strategy configuration can stay as they are.

If a selected symbol is quiet, ask `/forecast MODEL SYMBOL`. A disabled symbol
returns a refusal. `WARMING_UP` means the stored window is short. `STALE DATA`
means a close is overdue. Check the source and the state namespace before
changing a provider. A ready model can also have no finding on the latest bar.
For missing charts, inspect the service log and the private
[`forecast:delivery` record](forecasts.md#what-comes-out) before retrying.

## Coming back from an outage

Open positions survive a restart by design.
Every transition is written to Redis *and* to the Postgres `open_positions`
table, so the runner reloads every cycle on start. It reads both and settles a
difference: the copy further along wins, a cycle only one of them holds is
restored unless the audit trail shows it ended, and the other store is rewritten.
Each such repair is a WARNING. Redis runs with AOF on its own volume and the
cycle record has no TTL, so a container restart, a lost cache or a re-provisioned
Redis all keep the book. If Postgres cannot be read the runner refuses to start:
it could deliver nothing, and it could not tell "flat" from "unknown".

While it runs, the book in memory is the one that counts. Every
`QTE_RUNNER__BOOK_CHECK_INTERVAL` seconds (300; 0 turns it off) both stores are
compared with it and rewritten where a write had failed, again with a WARNING.

The strategy is given its open cycles, levels and sizes included, with every bar
it decides on, and on its first bar the cycles that ended inside its window.
Managing a restored cycle is then the strategy's own work: one that keeps its own
record of a trade has to rebuild it from `context.open_positions`, and one that
reads only `context.open_uxids` knows that a cycle exists and nothing more. See
[strategies](strategies.md#surviving-a-restart). A cycle whose record holds no
entry price, stop or size is an ERROR line on start, because no strategy can rebuild
it; its broker bracket or a `FLAT` is what closes it.

This is QTE's book and not the broker's. An order the broker refused, or a
position closed by hand in the terminal, is not in it.

Age does not close anything unless you ask it to:
`QTE_RUNNER__FLUSH_STALE_POSITIONS` is `off` by default, because a strategy
that holds a cycle until its own exit condition is met can be right to carry
one for days. Set it to `warn` to see what a `close` run would flatten, or
`close` with `QTE_RUNNER__STALE_POSITION_MAX_AGE` for the old age-gated
behaviour.

What *is* closed on start is the cycle your mapping table no longer claims —
a strategy dropped from a symbol's `strategies` list, or a symbol carrying
`enabled = false`. Nothing decides on those: no slot holds them, no bar reaches
them, and their size is still charged against the account on every later
sizing. `QTE_RUNNER__CLOSE_ORPHAN_POSITIONS` (default `close`) sends a `FLAT`
for each, recovering the timeframe the payload needs from the `signals` row
that opened the cycle. A pair the table *still* claims is reported and never
closed, however long its slot has been missing — that is a strategy that failed
to load or a repository that is not mounted, and a half-mounted
`__strategies__/` must not flatten the book. A refused delivery leaves the row
in place, so a `FLAT` the broker rejects over a closed weekend is retried at
the next start. Why these two are separate mechanisms:
[architecture notes](architecture.md).

A cycle whose stop or target the broker filled while the runner was down is
closed on start too, from the bars Redis still holds — nothing is sent, the
broker already filled it. Each such close, like every one inferred while
running, is a WARNING log line and an `engine_events` row `bracket_filled`
(`SELECT payload FROM engine_events WHERE event = 'bracket_filled' ORDER BY
created_at DESC`). A cycle older than the bars Redis holds is checked only from
the oldest one, and the log says so. `QTE_RUNNER__BRACKET_WATCH=off` stops the
inference; see [architecture notes](architecture.md#why-the-runner-infers-bracket-fills).

A short's target is booked only once the bar's low clears it by a spread margin.
When the log says a target "was reached by the bid … but not cleared", look at
the broker: it may or may not have filled. If a symbol's spread is wider than the
default margin (3 basis points of the price), give it its own price distance:

```
QTE_RUNNER__BRACKET_SHORT_MARGINS={"XAUUSD": 0.8, "USOIL": 0.08}
```

## When NATS is down

Closed candles are staged in Redis before they are published, and a staged
close is removed only once the NATS server has confirmed it — a publish nats-py
merely buffered while reconnecting does not count. While ingestion has no
connection, or while a confirmation times out, the closes stay staged and go
out, oldest first and in batches of up to 100 per round trip, when it returns.
A hold is logged when it starts, whenever its reason changes, and about once a
minute while it lasts — so an outbox that never drains cannot go quiet. A staged entry that can never be published — it does
not decode, or it belongs to another state namespace — is moved to the
`outbox:candles:dead` list with an `ERROR` instead of holding back every close
behind it; the list keeps the newest 1,000. `QTE_INGESTION__PUBLISH_CONFIRM_TIMEOUT`
(default `5` seconds) is how long a publish may wait for that confirmation.

A dropped connection comes back by itself. While it is away, each distinct error is
logged at `ERROR` once and again every five minutes, and at `WARNING` for the
attempts in between. When the server ends one with an error
instead (a login that was changed, a connection limit), each service logs
`NATS closed the connection for good name=… (reason)` at `ERROR` and opens a new
one, retrying every 30 seconds at most and repeating the `ERROR` every five
minutes until `NATS connection replaced` appears. Nothing has to be restarted
once the server accepts the login again. A **changed password** does need it: the
container still holds the old one, so recreate the service after editing `.env`.
While `qte-broker-sink` is the one named, no signal reaches the broker.

## When a delivery stays unknown

`Delivery id=… (FLAT) requires broker reconciliation` means a signal was sent, no
answer came, and the [resend window](broker-contract.md#when-the-answer-is-lost)
is over. The pair is blocked: its strategy is not asked again, so **QTE sends no
exit for a position it holds there**. Look the `signal_uxid` and the action up in
the broker's `signals` table to learn whether it was taken, and check the account.

## When Redis is down

The runner stops deciding and sending and logs `Runner ownership cannot be read`;
the stops and targets resting at the broker keep working. When Redis answers
within `QTE_RUNNER__OWNERSHIP_READ_GRACE` (60 seconds) it goes on where it stood
and logs `Runner ownership confirmed again`. Past that it stops, and the container
restarts it until Redis is back.

## One ingestion per namespace

Run exactly one `data-ingestion` against a Redis namespace — not two replicas,
and not a hand-started `qte-ingestion` beside the container. Two of them do not
share the load: they drain one candle outbox whose lock is process-local, and
they bind one durable MT5 consumer that gives each of them a different half of
the bars.

Ingestion enforces it the way the runner does, with a non-expiring
`data-ingestion:owner` claim taken before it touches any candle state. A second
process logs `Ingestion ownership is already held`, records an
`ownership_refused` event at `ERROR`, and restarts into the same refusal — so
alert on either. A restart of the *same* container reclaims its own stale claim
automatically (`QTE_INGESTION__RECLAIM_OWN_CLAIM`); a recreated container,
another host or a host process does not. `make owner-status` shows both claims
and their holders, and `make owner-check` — which `make start-prod` runs before
it builds — exits 1 on either claim that nothing answers for. After an unclean
exit, confirm no ingestion process is left on any host and then clear it:

```bash
make owner-clear SERVICE=ingestion YES=1
```

That refuses while any ingestion answers a ping, and deletes only the holder it
printed. `SERVICE=` is required to clear anything but the runner's claim.

A shutdown whose cleanup failed keeps the claim on purpose and logs
`Retaining the ingestion ownership claim` with an `ownership_retained` event —
that line is the explanation for a stale claim once the container is gone.

If a second writer does get in anyway, the drain refuses to acknowledge: it
logs `The candle outbox head changed under this drain` at `ERROR`, leaves the
batch staged and publishes it again next time. That message means two
ingestion processes, and nothing else.

## Where to look

Everything else the engine knows is a CLI command or a SQL query:

| Want | Do |
| --- | --- |
| Signal audit trail | `SELECT * FROM signals ORDER BY created_at DESC LIMIT 20` |
| One trade cycle end to end | `SELECT * FROM signals WHERE signal_uxid = '…' ORDER BY created_at` |
| What is open right now | `SELECT strategy, symbol, signal_uxid, remaining, updated_at FROM open_positions` |
| Stops and targets the broker filled | `SELECT created_at, payload FROM engine_events WHERE event = 'bracket_filled' ORDER BY created_at DESC` |
| What strategies are loaded | `make strategies` |
| Look at a report | `make chart REPORT=data/reports/….json`, then open the HTML |
| Rehearse the live path | `make sim`, then `qte-simulator replay …` (dev only) |

---

## Database

Alembic owns the schema. There is no init script — one would only ever run on an
empty volume, which is exactly the case a migration tool exists to outgrow.

```bash
make db-upgrade                     # apply everything pending
make db-current                     # where is this database?
make db-revision M="add a column"   # autogenerate from model changes
make db-check                       # fail if the models have drifted
make db-downgrade                   # back out one revision
```

**Each engine owns the tables it writes**, with its models and repositories in
its own `db/` package:

| Package | Tables |
| --- | --- |
| `qte_strategy_engine.db` | `signals` |
| `qte_backtest.db` | `backtest_runs`, `backtest_trades` |
| `qte_shared.db` | `engine_events` |

They all share one `DeclarativeBase`, because Alembic diffs the database against
`Base.metadata` and a model on a different base would be invisible to
autogenerate. For the same reason, adding an engine that owns tables means
adding its `models` import to `migrations/env.py`; `tests/test_db_layout.py`
enforces both. The schema needs no PostgreSQL extensions.
