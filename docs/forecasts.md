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
| `make forecast-mount [FORECAST=<name>]` | installs the dependencies of one model repository (`__forecasts__/<name>`), or of every mounted one when `FORECAST` is unset, into this checkout, audits each and records its verdicts, then runs the check |
| `make forecast-audit FORECAST=<name>` | audits one repository and prints `true` or `false`; the record is left alone |
| `make forecast-check` | loads the models and the configuration and prints what would run, connecting to nothing; a model the mount record left out is listed as `Left out:` and does not fail it |
| `make restart` | recreates ingestion, the runner and, while `QTE_FORECAST__ENABLED=true`, this container, rebuilding its image from the models' frozen requirements |
| `make forecast-restart` | recreates only this container, when a model changed and the runner must not be touched |

Deploying a model repository is the same two steps as deploying a strategy repository:

```bash
make forecast-mount FORECAST=my-forecasts   # its dependencies, then the check
make restart                                # the new image and container
```

The models' dependencies come from their repositories' `pyproject.toml`, resolved against
the versions the engine is locked to and installed into this image alone. A package that
needs a system library the slim image lacks — LightGBM wants `libgomp1` — fails when the
model is imported, so run `make forecast-check` and watch the first start.

### The mount record

`make forecast-mount` audits each repository *after* installing its dependencies, the way
`make strategy-mount` does, and writes one verdict per published model to
`__forecasts__/forecasts.toml` — generated, never hand-edited, one table per repository and
one line per model:

```toml
[forecasts.my-forecasts]
FVG = true
HEAD_AND_SHOULDERS = false
```

A model passes when its manifest imports, it meets the contract (an alias that fits a chat
command, a concrete `forecast()`, supported timeframes, a schedule and parameters that
parse) and it can be built with its default parameters. What a deployment *configures* —
`config/forecast.toml`, the feed — is not judged there; `make forecast-check` answers that.

- `make forecast-requirements`, which `make start`, `make restart` and the rest run while
  the service is on, refuses to run without the file and freezes only the repositories that
  still have a passing model.
- The service leaves out a model recorded as failing, and does not import a repository with
  nothing left that passed. A configuration that names one is refused with the reason.
- A `manifest.py` that will not import (or whose `load_all()` raises) publishes no name to
  record a verdict under, so the table holds `"manifest.py" = false` instead of staying
  empty, which would read as a repository that publishes nothing. The service does not
  import it again on every start, `make forecast-requirements` freezes nothing for it, and
  `/models` says the manifest would not import.
- A repository the record has never seen loads as it always did, and so does every model
  when the file is missing or will not parse. Fix what the audit reported and mount again.

`python -m qte_forecast.mount --show` prints the record.

### Which build is deployed: `BUNDLE_VERSION.json`

Each model repository carries the stamp of its own build at its root, beside `manifest.py`,
in the shape [strategy repositories](strategies.md#which-build-is-deployed-bundle_versionjson)
use. The repository's build writes it and a deploy carries it along; the engine only reads
it, to answer [`/models`](telegram.md#steering-the-engine-from-telegram). The file is
optional, a broken one is flagged rather than skipped, and nothing is loaded or refused
because of it. [`examples/__forecasts__/inside_bar`](../examples/__forecasts__/inside_bar/BUNDLE_VERSION.json)
carries an example.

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
- A report may carry a `chart`, described below. The service draws it.
- Do not name the repository's own package `qte_forecast`. That is this service.

`examples/__forecasts__/inside_bar/` is a complete one-file repository.

### Asking for a chart

A model describes a picture and draws nothing, so its repository needs no plotting library:

```python
return {
    "lines": [...],
    "chart": {
        "title": "Inverse head and shoulders",
        "path": [{"time": opened, "price": 4480.3, "label": "Left shoulder"}, ...],
        "lines": [{"label": "Neckline", "points": [left_neck, right_neck]}],
        "scenarios": [
            {"label": "Completes", "price": 4560.2, "probability": 0.82, "baseline": 0.86},
            {"label": "Breaks", "price": 4453.4, "probability": 0.18, "baseline": 0.14},
        ],
    },
}
```

| Key | Drawn as |
| --- | --- |
| `path` | turning points joined in order, then joined to the last close |
| `lines` | dashed levels running on past now: one point makes a flat one, two give it a slope |
| `zones` | shaded price ranges, from `since` on |
| `scenarios` | two at most: an arrow from the last close to a price, with its chance and baseline |

The charts of one symbol share one picture, described under [What comes out](#what-comes-out).
Every `time` is the **open time** of a candle. The right-hand side is marked as hypothetical:
an arrow says where price could go, not by which path or when.

## When a model runs

Every schedule is driven by a closing candle, never by a timer.

| `trigger` | Runs |
| --- | --- |
| `candle_close` | on every close of its timeframe |
| `daily` | on the first close **at or after** `time` in `timezone`, once a day |
| `weekly` | on the first close **at or after** `weekday` + `time` in `timezone`, once a week |

A weekly run accepts being up to `grace_hours` late, 30 by default. That covers a
holiday Monday, whose first bar may close a day late, and a service that was down
at the moment: it catches up from Redis when it starts. Later than that, the week is
skipped. A daily run accepts 12 hours by default: the first close after a weekend comes 22
to 23 hours after Sunday's midnight, and would otherwise send Sunday's forecast just before
Monday's. A `candle_close` run is dropped once the next bar has closed.

A model may have several schedules, each for timeframes of its own. The model declares a
list, and the configuration replaces it whole:

```toml
[[models.FVG.schedules]]
timeframes = ["H1"]
trigger = "daily"
time = "00:00"

[[models.FVG.schedules]]
timeframes = ["H4"]
trigger = "weekly"
weekday = "MON"
time = "00:00"
```

A timeframe has one schedule at most. One schedule may leave `timeframes` out, and is then for
every timeframe the others do not name. Runs of one model that fall on the same moment share a
message, so on Monday the two above arrive as one.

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
take and how long a daily or weekly run waits for its other symbols and timeframes.

## What comes out

- **Telegram.** What one message holds depends on the schedule:

  | `trigger` | One message is |
  | --- | --- |
  | `candle_close` | one finding: one symbol, one timeframe, one picture, sent as soon as it is found |
  | `daily`, `weekly` | the whole run: every symbol and timeframe, with one picture per symbol |

  A run with nothing to report sends nothing, and in a daily or weekly one the quiet symbols are left
  out. A timeframe whose first bar of the day or week closes later than the others' comes in a
  message of its own. It goes to `QTE_FORECAST__CHAT_IDS`, or to the private chats when that
  is empty, never to the broadcast one.
- **One picture per symbol.** Each model is a column, in the order `config/forecast.toml` lists
  them, and each column runs from the longest timeframe down. A scheduled message is about one
  model, so it has one column; `/forecast all` puts every model side by side. One symbol's text
  is the caption of its picture; with more symbols the pictures follow the text as an album. A
  picture that cannot be drawn or sent is logged, and the text still goes out. What
  Telegram puts off is sent again, to the chat that lacks it, up to three times over two
  to three minutes; a message whose answer was lost is not, since the chat most likely
  has it.
- **Redis.** The latest scheduled result of every model, symbol and timeframe, as a
  `ForecastResult` with the moment the next run replaces it (`valid_until`).
- **The trade's own message**, with `QTE_TELEGRAM__ATTACH_FORECASTS=true`. The private
  lifecycle message of a position ends with the forecasts in force on its symbol when it was
  opened, as much of them as the message has room for. They stay as they were at the entry,
  whatever the models say later, and the broadcast message never carries them. No model
  reaches a decision: this is for reading.

A model that raises, returns something unreadable or overruns its time logs an error and
costs the others nothing. A daily or weekly model that failed is tried again after a restart.

## Asking by hand

From the [operator bot](telegram.md#steering-the-engine-from-telegram):

```text
/forecast                                 the models, their schedules and parameters
/forecast FVG XAUUSD                      on the configured parameters
/forecast FVG XAUUSD min_gap_atr=0.5      one parameter changed, for this run
/forecast FVG XAUUSD H4                   one timeframe the model supports
/forecast FVG all                         every symbol the model is configured for
/forecast all XAUUSD                      every model, in one picture
```

With no timeframe, a model runs on every one it is configured for. `all` in place of a model
takes no parameters, and with a timeframe it leaves out the models that do not support it.

The bot knows no model by itself: names, parameters and refusals all come from the service,
so a new model needs no change in it. Underneath, the service answers on the NATS subject
`Subjects.forecast_control()`, request/reply like the other control planes:

| `action` | Reply |
| --- | --- |
| `ping` | the service, its namespace and its models |
| `models` | every running model: schedule, symbols, timeframes, parameters |
| `run` | `{"results": […], "image_png": …}` for `model` (or `all`), `symbol`, and optional `timeframe` and `params`; `{"error": "…"}` when the request cannot be made |

`image_png` is the symbol's picture in base64, or `null`. The bot sends it after the text.

A manual run works on any symbol fed at a timeframe the model supports. It does not
count as the scheduled run and does not replace the stored result.
