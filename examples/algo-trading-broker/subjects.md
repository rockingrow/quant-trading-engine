# What QTE sends the broker

The same files, byte for byte, as in `algo-trading-broker`, which is where the subjects,
the fields and the worker side are described (`examples/nats/subjects.md`, `docs/nats.md`).

| Files here | Sent as | Files in `algo-trading-broker` |
| --- | --- | --- |
| `*.json` | body of `POST /secret/webhook`, or `{"payload": ...}` on `SIGNALS.<strategy>` | `examples/webhook/` |
| `nats/signals_demo.envelope.json` | `SIGNALS_DEMO.<strategy>`, the drill | `examples/nats/` |
| `nats/chart_entry.json`, `nats/chart_exit.json` | `CHARTS.<strategy>` | `examples/nats/` |
| `nats/chart_redraw.json` | request the broker sends QTE on `CHART_REDRAW` | `examples/nats/` |

`../nats/` holds the messages exchanged with `algo-trading-ingester`, the same as its
`examples/nats/`. `bar.closed.mt5.warmup.json` is QTE's own: the ingester has no such file.

Change a file in the repository that sends it, copy it here, then compare all of them:

```bash
ALGO_TRADING_BROKER_DIR=../algo-trading-broker \
ALGO_TRADING_INGESTER_DIR=../algo-trading-ingester \
  uv run pytest tests/test_message_contracts.py -q
```
