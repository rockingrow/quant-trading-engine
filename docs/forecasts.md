# Writing and running forecast models

`qte-forecast` runs private forecast models the way the strategy runner runs
private strategies: they are mounted in the git-ignored `__forecasts__/`, loaded
by path, and fed closed candles. It sends messages and never orders — it has no
path to the broker, owns no table and holds no position, so it can be stopped
and started at any moment.

## Switching it on

```ini
QTE_FORECAST__ENABLED=true   # .env
```

`make start` then builds and starts a `qte-forecast` container with the rest of the
stack. Off is the default, and nothing depends on the service: a stack without it, or one
whose forecasts have died, trades exactly the same.

| Command | What it does |
| --- | --- |
| `make forecast-config` | writes `config/forecast.toml` from the template |
| `make forecast-mount` | installs the mounted models' dependencies into this checkout, then runs the check |
| `make forecast-check` | loads the models and the configuration and prints what would run, connecting to nothing |
| `make forecast-restart` | recreates only this container, after a pull of the models or an edit of the configuration |

The models' dependencies come from their repositories' `pyproject.toml`, resolved against
the versions the engine is locked to and installed into this image alone. A package that
needs a system library the slim image lacks — LightGBM wants `libgomp1` — fails when the
model is imported, so run `make forecast-check` and watch the first start.

The container runs somebody's model beside a live book, so it gets 512 MB, one CPU, a
read-only mount and no credential it does not use: the broker, the bot, the vendor and
Postgres are blanked in `docker-compose.yml`. It does hold the NATS token and the
notification bot's, so mount only repositories you trust, as with strategies.

`make status` shows a line for it while it is switched on: a warning when it does not
answer, never a failure.

## Writing a model

A repository is cloned into its own folder under `__forecasts__/` and puts a
`manifest.py` at its root, exposing `load_all()`:

```python
# __forecasts__/my-forecasts/manifest.py
from mine.gaps import WeeklyGap


def load_all():
    return {"FVG": WeeklyGap}
```

The alias is the name the model runs under everywhere: in the configuration, in
Redis and in the chat. Only what a manifest publishes is loaded. Folders starting
with `_` or `.` are skipped.

```python
class WeeklyGap(ForecastBase):
    timeframes = ("H1",)                      # every timeframe it supports
    schedule = {"trigger": "weekly", "weekday": "MON", "time": "00:00"}
    parameters = ({"name": "min_gap_atr", "type": "float", "default": 0.25, "minimum": 0},)
    history_bars = 1000                       # most closed candles it is handed
    minimum_bars = 200                        # fewest it can answer on

    def forecast(self, candles, context):
        ...
        return ForecastReport(lines=(...))    # or None: nothing to say
```

- `candles` is an OHLCV frame indexed by **open time** in UTC. Its last row is the
  bar that closed at `context.as_of`; nothing later is ever in it.
- A new instance is built for every run, so nothing can be carried over. Cache a
  loaded model file at module level.
- The contract is structural: subclassing `qte_shared.forecasts.ForecastBase` is
  the easy way, and a class of the same shape works without importing the engine.
- A line that states a `probability` must state its `baseline`: the same number for
  any price level at the same distance. One without the other is refused.
- Do not name the repository's own package `qte_forecast`. That is this service.

`examples/__forecasts__/inside_bar/` is a complete one-file repository.

## When a model runs

Both schedules are driven by a closing candle, never by a timer.

| `trigger` | Runs |
| --- | --- |
| `candle_close` | on every close of its timeframe |
| `weekly` | on the first close **at or after** `weekday` + `time` in `timezone`, once a week |

A weekly run accepts being up to `grace_hours` late, 30 by default. That covers a
holiday Monday, whose first bar may close a day late, and a service that was down
at the moment: it catches up from Redis when it starts. Later than that, the week is
skipped. A `candle_close` run is dropped once the next bar has closed.

## Configuring

`config/forecast.toml` is git-ignored; start from `config/forecast.example.toml`.

- **No file:** every mounted model runs on its own defaults, on every symbol the feed
  carries at its timeframe.
- **With a file:** only the models it lists run. Every key overrides the model's own
  value, and `enabled = false` switches one off without deleting its settings.

A model needs its timeframe fed: list it for the symbol in
`config/data_providers/<provider>.toml`. With `mt5`, list it in the ingester's own market
file **first** and restart it, since it publishes only the timeframes it is told to. Adding
a timeframe changes no trading decision: each strategy listens to its own. `H4` bars line up
only when the ingester's `server_timezone` is right and the broker's day starts at 00:00 UTC. An unknown model, an unsupported timeframe or
candles the feed does not carry stop the service at start-up with the reason.

`QTE_FORECAST__*` in `.env.example` covers the paths, the chats, the time one run may
take and how long a close waits for the other symbols.

## What comes out

- **Telegram.** One message per model, timeframe and close, all symbols together. A
  symbol with nothing to report is left out, and a close with nothing at all sends
  nothing. It goes to `QTE_FORECAST__CHAT_IDS`, or to the private chats when that is
  empty, never to the broadcast one.
- **Redis.** The latest scheduled result of every model, symbol and timeframe, as a
  `ForecastResult` with the moment the next run replaces it (`valid_until`).
- **The trade's own message**, with `QTE_TELEGRAM__ATTACH_FORECASTS=true`. The private
  lifecycle message of a position ends with the forecasts in force on its symbol when it was
  opened, as much of them as the message has room for. They stay as they were at the entry,
  whatever the models say later, and the broadcast message never carries them. No model
  reaches a decision: this is for reading.

A model that raises, returns something unreadable or overruns its time logs an error and
costs the others nothing. A weekly model that failed is tried again after a restart.

## Asking by hand

From the [operator bot](telegram.md#steering-the-engine-from-telegram):

```text
/forecast                                 the models, their schedules and parameters
/forecast FVG XAUUSD                      on the configured parameters
/forecast FVG XAUUSD min_gap_atr=0.5      one parameter changed, for this run
/forecast CANDLE_PATTERN XAUUSD H1        on a timeframe the model supports
/forecast FVG all                         every symbol the model is configured for
```

The bot knows no model by itself: names, parameters and refusals all come from the service,
so a new model needs no change in it. Underneath, the service answers on the NATS subject
`Subjects.forecast_control()`, request/reply like the other control planes:

| `action` | Reply |
| --- | --- |
| `ping` | the service, its namespace and its models |
| `models` | every running model: schedule, symbols, timeframes, parameters |
| `run` | `{"result": …}` for `model`, `symbol`, and optional `timeframe` and `params`; `{"error": "…"}` when the request cannot be made |

A manual run works on any symbol fed at a timeframe the model supports. It does not
count as the scheduled run and does not replace the stored result.
