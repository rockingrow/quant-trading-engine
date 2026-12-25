# Writing and running forecast models

`qte-forecast` runs private forecast models the way the strategy runner runs
private strategies: they are mounted in the git-ignored `__forecasts__/`, loaded
by path, and fed closed candles. It sends messages and never orders — it has no
path to the broker and holds no position, so it can be stopped and started at any
moment. What it forecast, and [how each one ended](#what-becomes-of-a-forecast), it
keeps in Postgres.

## Switching it on

```ini
QTE_FORECAST__ENABLED=true   # .env
```

`make start` then builds and starts a `qte-forecast` container with the rest of the
stack. Off is the default, and nothing depends on the service: a stack without it, or one
whose forecasts have died, trades exactly the same.

| Command | What it does |
| --- | --- |
| `make forecast-config` | creates `config/forecast.toml` from the template, leaving any existing file intact |
| `make forecast-mount [FORECAST=<name>]` | installs the dependencies of one model repository (`__forecasts__/<name>`), or of every mounted one when `FORECAST` is unset, into this checkout, audits each and records its verdicts, then runs the check |
| `make forecast-audit FORECAST=<name>` | audits one repository and prints `true` or `false`; the record is left alone |
| `make forecast-check` | loads the models and the configuration and prints what would run, connecting to nothing; a model the mount record left out is listed as `Left out:` and does not fail it |
| `make restart` | recreates ingestion, the runner and, while `QTE_FORECAST__ENABLED=true`, this container, rebuilding its image from the models' frozen requirements |
| `make forecast-restart` | recreates only this container, when a model changed and the runner must not be touched |

Deploying a model repository is the same two steps as deploying a strategy repository:

```bash
make forecast-mount FORECAST=my-forecasts   # its dependencies, then the check
make forecast-restart                       # only the forecast container on a running stack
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
read-only mount and no credential it does not use: the broker, the bot and the vendor are
blanked in `docker-compose.yml`. It does hold the NATS token, the notification bot's and
**the engine's own Postgres login**, which can read and write the trade tables as well as
the forecasts. So mount only repositories you trust, as with strategies.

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
    timeframes = ("H1",)  # every timeframe it supports
    schedule = {"trigger": "weekly", "weekday": "MON", "time": "00:00"}
    parameters = ({"name": "min_gap_atr", "type": "float", "default": 0.25, "minimum": 0},)
    history_bars = 1000  # most closed candles it is handed
    minimum_bars = 200  # fewest it can answer on

    def forecast(self, candles, context):
        ...
        return ForecastReport(lines=(...))  # or None: nothing to say
```

- `candles` is an OHLCV frame indexed by **open time** in UTC. Its last row is the
  bar that closed at `context.as_of`; nothing later is ever in it.
- A new instance is built for every run, so nothing can be carried over. Cache a
  loaded model file at module level.
- The contract is structural: subclassing `qte_shared.forecasts.ForecastBase` is
  the easy way, and a class of the same shape works without importing the engine.
- A line that states a `probability` must state its `baseline`: the same number for
  any price level at the same distance. One without the other is refused.
- A line may state its `target`, which is how it gets [graded](#what-becomes-of-a-forecast).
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
            {"label": "Breaks or expires", "price": 4453.4, "probability": 0.18, "baseline": 0.14},
        ],
    },
}
```

| Key | Drawn as |
| --- | --- |
| `path` | turning points joined in order, then joined to the last close |
| `lines` | dashed levels running on past now: one point makes a flat one, two give it a slope |
| `zones` | shaded price ranges, from `since` on; forty at most |
| `scenarios` | two at most: an arrow from the last close to a price, with its chance and baseline |

The charts of one symbol share one picture, described under [What comes out](#what-comes-out).
Every `time` is the **open time** of a candle. The right-hand side is marked as hypothetical:
an arrow says where price could go, not by which path or when.

**How far back the picture reaches.** The window follows what the model points at: ninety
candles when it points at something recent, and up to six hundred when its oldest `path`
point or `zone` is that far back. Past three hundred the picture is drawn wider rather than
with thinner candles, until it reaches the size Telegram scales a photo down to. So a model
that holds a long book of open levels gets a long chart by saying so in its `zones`, and a
model that found a short pattern still gets a close-up of it. A zone older than six hundred
candles starts at the left edge instead of pulling the window further.

Only a zone with a `label` is named on the picture. A model drawing many of them should
leave the label empty on the ones it is not reporting a number for: forty names stacked
against the right-hand edge hide the one the reader was meant to see.

**The price column.** The same one a position picture carries, at both edges. The axis
prices are written down the left edge and again down the right, so a level can be followed
from whichever side the eye is on. Over the right-hand ones sit coloured tags, one for every
level the chart drew: the window's highest and lowest price in grey, the last close in black,
and then each level in the colour it was drawn in — a `zone` the model named at its near
edge, a one-point `line`, and every `scenario` at the price its arrow points to. An arrow
pointing at a band takes that tag, because the arrow is what the picture is about. A band
with no `label` is not in the column, so the whole book of open levels can be drawn without
filling it. A tick the tags would print over goes blank on the right alone, and two levels a
few points apart are spread to one row each. Two levels at the same price are one tag.

**How a price is written.** Every price the engine draws on a chart — tags, ticks, a level's
name, an exit — follows one rule, `format_price` in `qte_shared.price_column`: a price of one
or more has two decimals (`3681.7349` is `3681.73`), and a price below one keeps its first two
digits past the leading zeros (`0.0123` is `0.012`, `0.00001234` is `0.000012`), so that a coin
priced in millionths still says something. The ticks of one axis share their places and gain
as many as it takes to tell them apart. The label a model writes itself, in `zones` or
`lines`, is its own text and is drawn as written.

## When a model runs

Every schedule is driven by a closing candle, never by a timer.
Both stored bars and announcements must be marked closed. The service allows five
seconds of clock skew for market data. The development simulator may run ahead.
A candle-close run expires exactly at the next close. Daily and weekly runs include
the last instant of their grace period.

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

Run `make forecast-config` once to copy the [template](../config/forecast.example.toml).
Edit the git-ignored `config/forecast.toml` file. Set
`QTE_FORECAST__CONFIG_FILE` to use a different path. With a file present, list every
model you want to run as `[models.<name>]`. An unknown enabled model or unsupported
timeframe fails validation. Keep at least one model enabled.

### Choosing symbols

Use one top-level `[symbols]` table for all models. Put it before the model tables.
This example enables two symbols for FVG and one for the pattern model.

```toml
[symbols]
XAUUSD = true
XAGUSD = true
US500 = false

[models.FVG]
enabled = true

[models.HEAD_AND_SHOULDERS]
symbols = ["XAUUSD"]
```

For a shorter equivalent, replace the whole table with
`symbols = ["XAUUSD", "XAGUSD"]` **before the first table**. Choose one form.
Names are trimmed, uppercased and deduplicated in file order. Quote a name containing
a dot. The keyword `all`, blank names, internal spaces, empty dotted segments,
`*`, `>`, `:` and `=` are invalid.

| Setting | Scheduled runs and manual requests |
| --- | --- |
| Top-level `symbols` | Only listed, enabled symbols can run. Changing a provider's list cannot add or remove a forecast symbol. |
| Optional `symbols` inside a model | With a global selection, only the intersection runs. A model cannot switch a disabled symbol back on. |
| `symbols = []` at the top or every switch false | Pause all symbols. The service still answers control requests. A model with an empty intersection is also idle. |
| `enabled = false` inside a model | Leave that model out of the service entirely. |
| No top-level `symbols` | Preserve provider-based selection. A model's own list limits scheduled runs and requires the listed candles in the provider plan. A manual request can name any fed symbol at a supported timeframe. |
| No configuration file | Every mounted model uses its defaults on available provider series. |

After editing, run `make forecast-check`. Check each model's symbols and timeframes,
then use `make forecast-restart` on the running stack. Verify the loaded selection
with `/forecast`. These switches leave ingestion, strategy mappings and training
unchanged. Existing stored results keep their original expiry.

### Where candles come from

An explicit selection subscribes to every selected symbol at the model's planned
timeframes. `make forecast-check` reports series outside the local feed as warnings.
The check reads configuration only. It cannot verify that closed candles are arriving.

Scheduled runs need close events on NATS and sufficient history in Redis in the
[same namespace](state-isolation.md). A manual request reads the stored window.
With too few candles it reports `WARMING_UP` and the count. If no producer publishes
a selected series, enabling the symbol alone cannot create its history. For
[MT5](mt5-ingester.md), check the ingester's market file, the timeframe in
`config/data_providers/mt5.toml` and the broker timezone for H4 alignment.
Switching off an already fed symbol for forecasts requires only the forecast file.

See `.env.example` for `QTE_FORECAST__*` paths, chat targets, model timeout and
the grouping window for daily and weekly runs.

## What comes out

- **Telegram.** What one message holds depends on the schedule:

  | `trigger` | One message is |
  | --- | --- |
  | `candle_close` | one finding: one symbol, one timeframe, one picture, sent as soon as it is found |
  | `daily`, `weekly` | the whole run: every symbol and timeframe, with one picture per symbol |

  A run with nothing to report sends nothing, and in a daily or weekly one the quiet symbols are left
  out. A timeframe whose first bar of the day or week closes later than the others' comes in a
  message of its own. It goes to `QTE_FORECAST__CHAT_IDS`, or to the private chats when that
  is empty, never to `QTE_TELEGRAM__BROADCAST_CHAT_IDS`, which is the runner's position audience.
  [Public channels](#broadcasting-to-public-channels) are a separate, opt-in list.
- **One picture per symbol.** Each model is a column, in the order `config/forecast.toml` lists
  them, and each column runs from the longest timeframe down. A scheduled message is about one
  model, so it has one column; `/forecast all` puts every model side by side. One symbol's text
  is the caption of its picture; with more symbols the pictures follow the text as an album. A
  picture that cannot be drawn or sent is logged, and the text still goes out. What
  Telegram puts off is sent again, to the chat that lacks it, up to three times over two
  to three minutes; a message whose answer was lost is not, since the chat most likely
  has it. When Telegram explicitly refuses an entire album, the service tries each
  picture separately. A missing or inconsistent receipt triggers a warning without
  repeating an upload that may have arrived.
- **Redis.** The latest scheduled result of every model, symbol and timeframe, as a
  `ForecastResult` with the moment the next run replaces it (`valid_until`).
  The flag `forecast:delivery:<model>:<symbol>:<timeframe>` records the latest
  occurrence, status, missing charts and per-destination receipts, including the
  IDs of album photos. Treat these records as private. A partial or uncertain
  delivery logs an error and suppresses duplicate sends across restarts. Only
  completed runs, including quiet runs and disabled notifications, advance the
  `forecast:answered` flag. Check the delivery status for positive confirmation.
- **The trade's own message**, with `QTE_TELEGRAM__ATTACH_FORECASTS=true`. The private
  lifecycle message of a position ends with the forecasts in force on its symbol when it was
  opened, as much of them as the message has room for. They stay as they were at the entry,
  whatever the models say later, and the broadcast message never carries them. No model
  reaches a decision: this is for reading.

A model that raises, returns something unreadable or overruns its time logs an error and
costs the others nothing. A daily or weekly model that failed is tried again after a restart.

## What becomes of a forecast

Every scheduled forecast with something to say is stored in the table `forecasts` before it
is sent. From then on each close of its timeframe grades it, until every line has an answer.
A `/forecast` asked by hand is not stored: its parameters are anybody's, and asking twice
would count twice.

### Saying what would make it true

Only the model knows the question it was trained on, so it states it with the line:

```python
{
    "label": "Double top",
    "direction": "DOWN",
    "probability": 0.60, "baseline": 0.58,
    "target": {
        "price": 3615.94,        # the level at the as_of bar
        "slope_per_bar": 0.0,    # what it gains with every later bar
        "basis": "close",        # "close" beyond it, or "touch" it
        "limit": 3704.78,        # traded beyond first: the answer is no
        "horizon_bars": 200,     # after this many bars: the answer is no
    },
    "features": {"log_neckline": -0.21},  # optional: what the model read
}
```

| Outcome | Meaning | Label |
| --- | --- | --- |
| `REACHED` | the target was met | 1 |
| `INVALIDATED` | the limit was traded beyond first; a bar that did both counts here, and is marked `is_ambiguous` | 0 |
| `EXPIRED` | neither, in `horizon_bars` | 0 |
| `LOST` | the candles that would tell are gone | none: leave it out |

Each line is graded on its own, so a forecast of two levels is `COMPLETED` when both have an
answer. A line with no `target` is never graded, and a forecast with none is `UNSCORED`. A
grade is worked out from the first bar after the forecast every time, so a restart, a repeated
close and a backfill all give the same one. Keep `QTE_REDIS__CANDLE_HISTORY` above the longest
horizon plus the window a chart shows. A forecast stays followed when its model is unmounted.

An answer is final, so it waits up to a day when bars before it look missing: the market traded
at that hour a week earlier, and the vendor may still fill the gap. After that the bars there
are decide, which is also how a holiday is graded.

### In the chat

When a line gets its answer the message that made it is edited, in the private chats and the
public channels alike. Nothing new is posted.

- The picture is drawn again with the candles that followed. The old arrows fade, a dot marks
  where each level was settled and a word says how.
- The text shrinks to a row for each level. The chances, the baselines and the note go. In a
  message about several symbols, those still open keep their findings.
- When Redis no longer holds the candle a forecast was made on, the picture stays as it was
  and only the text changes.

An edit Telegram puts off is tried again at a later close, at least ten minutes on and twelve
times at most; a deleted
message is left alone. With the database down forecasts still go out, and one that could not
be stored is logged as an error and never graded.

### On a trade's chart

The [position chart](telegram.md) draws the forecasts alive on its symbol faintly behind the
candles, whatever their timeframe: a level from the bar it was made on to the bar it was
settled on, or to the edge while it is open. The same level forecast day after day is one
line, and six are drawn at most, the newest first. Only what was known at the last bar of the
picture is on it. `QTE_CHART__SHOW_FORECASTS=false` switches it off.

That picture also goes to the broker and the broadcast chats. There it carries only the models
`/broadcast` posts publicly, and none while the switch is off.

### Training on it

```sql
SELECT model, symbol, timeframe, as_of,
       line ->> 'direction'                       AS direction,
       (line ->> 'probability')::float            AS probability,
       line -> 'features'                         AS features,
       (outcome ->> 'state' = 'REACHED')::int     AS answer,
       (outcome ->> 'settled_at')::timestamptz    AS settled_at,
       (outcome ->> 'bars')::int                  AS bars,
       (outcome ->> 'favourable')::float          AS favourable,
       (outcome ->> 'adverse')::float             AS adverse
FROM forecasts,
     jsonb_array_elements(result -> 'lines') WITH ORDINALITY AS lines (line, place),
     LATERAL (SELECT outcomes -> (place::int - 1) AS outcome) AS answers
WHERE namespace = 'prod:live:mt5'
  AND outcome ->> 'state' IN ('REACHED', 'INVALIDATED', 'EXPIRED');
```

Split by `settled_at`, not by `as_of`, or a fold is trained on answers it could not have had.
Two things to remember: a level forecast every day is several rows about one event, and a model
that reports only above a threshold (`min_probability`) leaves the rest out of the table.

## Broadcasting to public channels

A scheduled forecast can also be posted to public Telegram channels. It is off, and names no model
and no channel, until an operator sets it from the [bot](telegram.md#steering-the-engine-from-telegram):

```text
/broadcast                         the switch, the chosen models and the channels
/broadcast on | off                the master switch; off keeps the models and channels
/broadcast_models                  what is posted, and what stays private
/broadcast_models add FVG          post this model (add all: every model there is)
/broadcast_models remove FVG       stop posting it (remove all: none)
/broadcast_channels add -100123…   post here too; -100…_TOPIC and @channel also work
/broadcast_channels remove -100123…
```

- **Opt-in at every level.** A forecast is posted publicly only while the switch is on, its model is
  on the list and at least one channel is set. A model mounted later starts private. `add` takes only
  a name the mount or the running service knows, so a typo never reaches the list. `remove` takes any
  name on it, an unmounted model included.
- **The same message.** A channel gets what the private chats get — the text, and the picture — in
  the same shape and with the same resending. Manual `/forecast` replies stay with the operator that
  asked, and the position message never carries forecasts.
- **Kept in Redis**, as the flag `forecast_broadcast`, so a restart keeps the audience. The service
  reads it again before each message instead of being told: a change applies to the next message, and
  one already sent stays. A record that cannot be read or makes no sense is read as off.
- **Never repeated.** The flag `forecast:broadcast:<model>:<symbol>:<timeframe>` holds the latest
  occurrence a channel received. A private message Telegram refused is run again at the next close;
  its public twin is not sent a second time. A channel send that arrived nowhere is unmarked and is
  tried again with the next run, but one that failed after the private message arrived is not: the
  private record has closed that occurrence. Check the log line `broadcast to N channel(s)`.
- **The bot posting must be allowed there.** Posting uses `QTE_TELEGRAM__BOT_TOKEN`, the same bot as
  the private forecasts, so add it to each channel as an administrator that may post. A channel it
  cannot post to is logged as an error and costs the others nothing.

## Asking by hand

From the [operator bot](telegram.md#steering-the-engine-from-telegram):

`/forecast` offers buttons: all models or one, then all symbols or one, and the second press
runs it. Choosing a model shows its schedule, timeframes and parameters. Typed out:

```text
/forecast                                 pick a model, then a symbol
/forecast FVG                             one model: its parameters, and its symbols to pick
/forecast FVG XAUUSD                      on the configured parameters
/forecast FVG XAUUSD min_gap_atr=0.5      one parameter changed, for this run
/forecast FVG XAUUSD H4                   one timeframe the model supports
/forecast FVG all                         every symbol the model is configured for
/forecast all XAUUSD                      every model, in one picture
/forecast all all                         every enabled model and symbol pair
```

With no timeframe, a model runs on its configured timeframes. A named timeframe can
be any one the model supports. `all` in place of a model takes no parameters and
skips models that exclude the symbol or lack the requested timeframe. A request
outside the [symbol selection](#choosing-symbols) reports which symbols are enabled.

Manual replies show the data provider and close time. `STALE DATA` means the next
expected close is at least five seconds overdue. Crypto runs continuously. FX
skips the weekend from Friday 17:00 to Sunday 17:00 in New York, including the
daylight saving change. Without market metadata, the next UTC bucket is the expected
close. Broker holidays and maintenance windows can also produce warnings. A stale
snapshot remains available for inspection.

The bot knows no model by itself: names, parameters and refusals all come from the service,
so a new model needs no change in it. Underneath, the service answers on the NATS subject
`Subjects.forecast_control()`, request/reply like the other control planes:

| `action` | Reply |
| --- | --- |
| `ping` | the service, its namespace and its models |
| `models` | every running model: schedule, symbols, timeframes, parameters |
| `run` | `{"results": […], "image_png": …}` for `model` (or `all`), `symbol`, and optional `timeframe` and `params`; `{"error": "…"}` when the request cannot be made |

`image_png` is the symbol's picture in base64, or `null`. The bot sends it after the text.

A manual run leaves the scheduled occurrence and stored result unchanged.
