# The backtest report

`qte_backtest.report` writes a JSON artefact meant for an AI agent or a script,
a Markdown companion rendering the same object for a human, and an HTML
dashboard rendering it again as charts — all three by default. They are not a
summary and a detail view of different numbers: the Markdown is the JSON laid
out for reading, and the HTML is the JSON drawn.

```bash
uv run qte-backtest run --strategy MY_EDGE --symbol XAUUSD --timeframe M15 \
    --file data/parquet/tiingo/XAUUSD_M15.parquet --report
# → data/reports/MY_EDGE_XAUUSD_M15_20260823T150404Z.{json,md,html}

uv run qte-backtest run --strategy MY_EDGE --symbol XAUUSD --timeframe M15 \
    --file data/parquet/tiingo/XAUUSD_M15.parquet --report --report-format json
# → …json only
```

## What the JSON contains

| Block | Answers |
| --- | --- |
| `reading_guide` | The conventions an agent would otherwise have to guess — what R means, what the fill model assumes, why there is only ever one position. |
| `run` | Strategy, class, module, params, warm-up, starting equity and the pair's `risk_percent`. `dynamic_risk` says whether each entry was sized at the risk its strategy stated instead, and `max_risk_percent` gives the ceiling that applied (null when uncapped). |
| `data` | Bar count, first and last bar, decision-eligible bars including the warm-up boundary, gap count. |
| `market` | The OHLC window of the replayed history for drawing — normally the run's own bars — plus the buy-and-hold basis, the one thing the trades cannot re-derive. |
| `costs` | Spread, slippage, commission, contract size, derived round-trip cost — and where each came from: `profile` names the account type in `config/costs.toml` that priced the run, `profile_file` the file it was read from, and `sources` says per key whether it came from a `flag`, `profile.symbols`, `profile.defaults` or the `account` fallback. All three are null/empty for a run priced entirely from `QTE_ACCOUNT__*`. |
| `metrics` | Currency **and** R-multiple statistics, excursion averages, exit-reason counts (`TP1`, `TP2`, `TP`, `SL`, `R_SL`, `FLAT`, `END_OF_DATA`), direction split, exposure, streaks, equity curve. |
| `diagnostics` | Findings, most severe first, each with its threshold, its evidence and one concrete change. |
| `activity` | Trades taken, entries rejected, closes rejected, signals emitted. `rejected_entries` and `rejected_closes` are the intents the signal factory refused to build a payload from, counted apart because only the first has the entries that did fill to be read against. Neither counts anything refused for being a second position: nothing caps the cycles a pair stacks. |
| `trades` | Every trade — entry, exit, its levels (`sl`, `tp1`, `tp2`, or `tp` for a single-target trade), bars held, initial risk, the `risk_percent` it was sized at, R-multiple, MAE/MFE, and each partial leg. `exit_note` (also on each leg) is the strategy's own explanation for that close, taken verbatim from `SignalIntent.reason`; null on a bracket fill, since the strategy is never consulted when a TP/SL level is simply touched. |
| `signals` | Broker trading fields the run would have published; authentication token omitted. |

Two design choices to know about:

- **The JSON carries every trade, not a sample.** It is a file, not a context
  window; an agent can filter it, but a truncated file cannot be un-truncated.
  Pass `--no-report-signals` if the emitted payloads are not wanted.
- **`schema_version` is the first key.** A consumer that learned this shape can
  detect that it changed.
- **`market` is for drawing, never for computing.** Rows are
  `[t, o, h, l, c]` with `t` in **epoch seconds, UTC**, and they are the bars of
  the run's own timeframe: `base_timeframe` names it and `bucket_bars` is 1. A
  dashboard can roll those up to H1 or D1 itself, which it cannot do from bars
  that arrived pre-aggregated. There is no row ceiling: five years of M15 ships
  ~120k rows, a report and dashboard of about 6 MB each, and a slower page — the
  cost of a chart on which every trade can still be inspected. Only a caller
  that passes `sample_market` a `max_rows` gets the timeframe ladder —
  `base_timeframe` then names the coarser timeframe and `bucket_bars` says how
  many of the run's bars a row nominally covers, first open, highest high,
  lowest low, last close, bucketed on the calendar. Every
  metric in the report comes from the full series regardless; anything computed
  off these rows would be a coarser answer wearing the same name.
- **The rows are written one per line.** The rest of the document is indented;
  `market.rows` is not, because indenting fifteen thousand candles five values
  deep more than doubles the file and nobody reads a candle down a column.

## Reading it

Live and replay may first decide on the closed bar that completes `warmup`
bars of history (zero-based index `warmup - 1`). Exactly `warmup` input bars
therefore allow one decision. The benchmark starts on that same bar, and
`data.bars_after_warmup` includes it. Older reports used the following bar.
`run.warmup_bars` is the count the run actually used, which is the strategy's
own `warmup` unless the mapping table or `--param warmup=` set another — read
it rather than the strategy source when reproducing a result.
Cash and percentage maximum drawdown are tracked independently over realised
equity; their worst points need not be the same trade.

**`metrics.equity_curve` steps in the order the trades closed; `trades` is
listed in the order they opened.** The two are not index-parallel and must not
be zipped: nothing caps the cycles a pair stacks, so a later entry that closed
first moves the balance first. The curve is `starting_equity` followed by one
point per closed trade, so it is one longer than `trades`. To attribute P&L to
a trade, read `trades[].net_pnl`; to read the balance through time, read the
curve. `metrics.period_start` is the earliest entry and `period_end` the last
close of any trade — `period_end` also sets the trade frequency `sharpe` is
annualised from.

Everything risk-normalised is in **R** — profit divided by the risk taken at
entry (`|entry - initial_sl| × quantity × contract_size`). Read expectancy and
payoff in R and treat the currency figures as scale. A trade that reached the
market without a stop has `r_multiple: null` and is excluded from every R
statistic; `metrics.trades_without_stop` counts them, and a critical finding
fires if there are any.

**Position size is the engine's, not the strategy's.** Every entry is sized
`starting_equity × risk_percent / 100 / |entry − initial_sl| / contract_size`,
so a trade risks about `risk_percent` of the account when it stops out — which
is why `metrics.average_loss` usually lands close to that budget, and why it is
a red flag when it does not. Both figures are in the `run` block. The capital
does not compound during a run, so an early trade cannot resize the ones after
it and two runs stay comparable.

On a pair with `run.dynamic_risk`, each trade's own `risk_percent` replaces the
run's in that formula. It is the risk the strategy stated on the entry, capped
at `run.max_risk_percent`, so the budget differs from trade to trade. Compare
`average_loss` against those per-trade figures, not against `run.risk_percent`.
R-multiples are per unit and need no adjustment: a 2% trade and a 4% trade that
both stop out are both −1R.

`metrics.starting_equity`, `ending_equity` and `return_pct` are that account
before and after; `max_drawdown_pct` is measured against the running peak of the
same curve. Read `return_pct` rather than `net_pnl` when comparing runs sized
differently.

`initial_sl` is kept separately from `sl` on purpose. Moving a stop to breakeven
changes `sl`, and measuring R against the moved stop would make every trade's
risk appear to shrink after the fact and inflate the whole report.

**MAE/MFE** (`mae_r`, `mfe_r`) is how far price went against and for a trade
while it was open. The two comparisons that pay for themselves:

- high **MAE on winners** → the stop sits in the noise; losers are probably the
  same trade with slightly worse timing;
- high **MFE on losers** → the entries were right and the exits banked nothing.

Both have a diagnostic rule attached, so you do not have to spot them yourself.

## Diagnostics

`qte_backtest.diagnostics` runs a fixed set of rules over the finished run.
Every rule obeys the same three constraints, and one that cannot is not a
diagnostic but a vibe:

1. it fires on a **threshold stated in the finding**, so you can disagree with
   the threshold rather than reverse-engineer it;
2. it carries the **numbers that triggered it** in `evidence`, so the claim is
   checkable without re-running anything;
3. it proposes **one concrete change**, not a direction to think about.

Severity means: `critical` — the result is not trustworthy or the strategy is
broken; `warning` — real, act on it; `info` — worth knowing, not necessarily
wrong. `report.is_trustworthy` is false whenever anything critical fired, and
the CLI prints the findings after the summary so a report nobody opens still
gets read.

| Code | Fires when |
| --- | --- |
| `NO_TRADES` | Nothing was ever entered. |
| `SAMPLE_TOO_SMALL` | Fewer than 30 trades — no ratio means anything yet. |
| `WARMUP_DOMINATES` | Warm-up eats ≥25% of the history (critical at 50%). |
| `TRADES_WITHOUT_STOP` | Any trade reached the market with no stop. |
| `EXITS_NEVER_TRIGGER` | ≥50% of exits were the replay running out of bars — usually a units bug in the levels. |
| `ALL_EXITS_ARE_STOPS` | ≥90% stop-outs; targets are theoretical. |
| `TP2_NEVER_REACHED` | A second target was set and never hit. |
| `TP_NEVER_REACHED` | A single target (`tp`) was set and never hit. |
| `ENTRIES_REJECTED` | ≥30% of entry signals dropped because a position was open — the missing `context.open_uxid is None` guard. |
| `ONE_SIDED` | Every trade the same direction across a real sample. |
| `TRADES_LAST_ONE_BAR` | Average hold ≤1.5 bars, so intrabar path decides the result. |
| `STOP_INSIDE_COSTS` | Median risk under 3× the round-trip cost (critical under 1.5×). |
| `COSTS_EXCEED_EDGE` | Fees alone exceed gross profit. |
| `NEGATIVE_EXPECTANCY` | Expectancy below zero on a real sample. |
| `RESULT_CONCENTRATED` | One trade is ≥50% of the net result. |
| `DRAWDOWN_EXCEEDS_PROFIT` | Peak drawdown larger than the whole net profit. |
| `STOP_TOO_TIGHT` | Winners average ≥0.6R of adverse excursion first. |
| `LOSERS_WERE_WINNERS` | Losers averaged ≥1R in profit before dying. |
| `EXITS_LEAVE_MONEY` | Average MFE ≥2× what the average winner banks. |
| `ALWAYS_IN_MARKET` | ≥90% exposure — the entry filters are not binding. |
| `DATA_GAPS` | Consecutive bars further apart than one timeframe. |

Adding a rule is a function in `diagnostics.py` returning `Finding | None`,
registered in `_RULES`, plus a test that it fires on the fault and stays quiet
on a healthy run.

## Drawing it

`qte-backtest chart` turns a report into a single self-contained HTML page laid
out like a strategy tester — the layout every discretionary trader already
reads, so the numbers land without a legend.

```bash
uv run qte-backtest chart data/reports/MY_EDGE_XAUUSD_M15_20260823T150404Z.json
# → …20260823T150404Z.html

make chart REPORT=data/reports/MY_EDGE_XAUUSD_M15_20260823T150404Z.json
```

It takes the **JSON and nothing else**, which is the property worth protecting:
a report kept from a run three months ago still draws, on a machine with no
parquet history, no strategy installed and no engine. Rendering is a separate
command rather than a flag you had to have remembered — the replay is the
expensive part, and the file is the artefact.

| Panel | Shows |
| --- | --- |
| Key stats | Total P&L, max drawdown, profitable trades, profit factor. |
| Performance | Cumulative P&L against buy-and-hold, with per-trade excursion and the underwater band as toggles. |
| Strategy strength | Scorecard: 24 figures on edge, return for risk, risk and reliability, 21 of them judged against a printed threshold and three given as context. Robustness: the trades redrawn at random 1,000 times, and expectancy over a moving window. |
| Price and trades | The `market` window as candles, every entry marked and joined to its exit. |
| Performance analysis | Breakdown (gross profit/loss, P&L grouped by exit, direction, month, weekday or entry hour), Periodical (CAGR, Sharpe, Sortino, P&L by day/week/month/year), Monthly returns (year by month grid), Benchmarking (return against buy-and-hold, weekly, with correlation), Growth and decline (alternating run-ups and drawdowns, their durations). |
| Trades analysis | Distribution (returns histogram, winners/losers split), Streaks, and the full metric table split All / Long / Short. |
| Risk and excursion | MAE and MFE against realised R, and the R sequence trade by trade. |
| Diagnostics | Every finding, its evidence and its one concrete change. |
| List of trades | The whole trade list, sortable and filterable. |

Every section, and every tab inside one, ends in **How to read these numbers**:
what each figure measures, whether higher or lower is better, and what a high and
a low value tell you. The header button folds all of them, and the choice is
remembered. Printing lays out every tab, not only the open one.

The scorecard is computed from the trade list, so `qte-backtest chart` adds it to
a report written before it existed. It is on the page only, not in the JSON. Read
it with these conventions in mind:

- **Daily Sharpe and Sortino** use P&L over the starting capital (sizing does not
  compound), count every calendar day and annualise by √365. `metrics.sharpe` in
  the JSON is the older per-trade figure, shown as "Sharpe (from trades)"; the two
  differ, most of all when trades overlap.
- **Verdicts are rules of thumb**, printed beside each row. They cannot see how
  many parameter sets were tried before this one was kept, so a book picked from a
  search deserves less credit than its row says.
- **The bootstrap draws trades independently**, with a fixed seed. Losses that
  cluster in one market regime can go deeper than its 95% drawdown.

Three rules the page keeps:

- **Nothing is fetched when it opens.** The stylesheet, the script and the data
  are inlined; there is no CDN and no build step. A report is something you
  email, or open on a machine with no network.
- **Nothing is invented.** A statistic that needs data the replay never had —
  intrabar equity, margin, liquidation — is absent rather than approximated. A
  tester's margin panel has no honest equivalent here, so there is no margin
  panel.
- **Every aggregate is re-derivable.** The trade list is the source and the
  panels are views over it, so a reader who distrusts a number can recompute it
  from the same file.

The derivations live in `qte_backtest.visualize.view` and `strength.py`, and are
tested without a browser; `render.py` only inlines them into the page. The guide
text is in `guide.py`, and `tests/test_visualize_strength.py` fails when a figure
is added without its explanation.

## Pointing the strategy document at it

A reporting run also rewrites one block at the bottom of the replayed
strategy's concept document in the mounted strategy repository,
`__strategies__/<repo>/docs/concepts/<strategy>.md`:

```markdown
<!-- QTE-LATEST-ARTEFACTS:BEGIN -->
## Latest artefacts
...
| Replayed | `XAUUSD` M15, 2020-01-02 → 2026-09-30 |
| Run at   | 2026-10-17 10:11 UTC |
| Headline | 187 trades, 49.73% win rate, max losing run 8, net …, max drawdown … |
| Dashboard | [`data/reports/<session>/<stem>.html`](…) |
| Report    | [`data/reports/<session>/<stem>.md`](…) |
| JSON      | [`data/reports/<session>/<stem>.json`](…) |
| Audit     | [`data/audits/<date>-<topic>.md`](…) |
<!-- QTE-LATEST-ARTEFACTS:END -->
```

The concept document is written by hand; what it cannot state by hand is which
of the reports accumulating in `data/reports/` is the one its defaults are
standing on. So the engine owns that one block and nothing else:

- **Everything between the two markers is generated**, carries a visible "do
  not edit" notice, and is replaced wholesale by the next reporting run of that
  strategy. A hand edit inside it is lost; everything outside them is never
  read and never touched.
- **The document is found by the alias it opens with** — `# <ALIAS>` on its
  first line — not by a filename convention, so the engine needs to know
  nothing about a repository it cannot see.
- **The audit row is the newest file under `data/audits/` whose text names the
  alias.** Audits are filed by topic, so the alias in the text is the only
  honest link between the two.
- **Nothing here can fail a replay.** No mount, no document, a read-only file:
  logged and stepped over, with the report already on disk.

`--no-doc-reference` leaves the block alone for a run. The block is seeded into
a document that has never had one, or pointed at a report written before it
existed, with:

```bash
make doc-reference                                   # seed any document missing the block
make doc-reference REPORT=data/reports/….json        # fill it from a report written earlier
```

It lives in `qte_backtest.doc_reference`.

## Getting at it

The files are the interface. `data/reports/` holds one JSON and one Markdown per
run, named `<strategy>_<symbol>_<timeframe>_<timestamp>`, so runs accumulate side
by side and comparing this one against the last is a diff rather than an
archaeology exercise.

```bash
make reports                          # what has been written
uv run qte-backtest run … --report    # write another
make chart REPORT=data/reports/….json # draw one
```

An agent reads `data/reports/*.json` directly. There is no HTTP service in front
of it, and adding one would put a process to keep alive between an agent and a
file it can already open. The dashboard is a file for the same reason — opening
it needs a browser, not a server.

## What it does not do

The report describes one run of one strategy on one symbol. It does not compare
runs, sweep parameters, or walk forward. Those are separate jobs and putting
them here would make the schema mean different things in different files.
