# Repository Instructions

Shared by every coding agent: Codex reads this file directly, Claude Code through
the import in `CLAUDE.md`.

## The project

Event-driven quant trading engine. Ingestion → Redis/NATS → strategy runner →
`algo-trading-broker`; the backtest engine replays the same strategy interface offline.
Python 3.13, one uv package, one folder per service under `src/`.

**This repository is public and the alpha is not.** Strategies and forecast models are
private repositories mounted in the git-ignored `__strategies__/` and `__forecasts__/`.
Their logic, parameters, defaults and results never enter this tree, its commits, its
changelog or its pull requests.

## What needs the user's word

- Committing, pushing, opening a pull request.
- The approach, before editing a high-risk path (below).
- Everything under "Trading and destructive operations".

Finish anything else without checking in. Where a detail is open, take the option
that fits the existing code and state the assumption in the report; ask only when
two readings of the request would lead to different work.

## Rules

[AUDIT.md](AUDIT.md) is the authority: rationale, exceptions and check commands. This is
the digest. Before a commit, a pull request or a report, read the section that applies
(`rg -n '^## ' AUDIT.md`), not the whole file.

- **Branches.** `dev`, `stage`, `prod` and `master` change only by merging a pull request.
  Cut every change, even a one-line fix, from the latest `dev` as `<prefix>/<kebab-case-topic>`:
  `feature/` new behaviour, `hotfix/` a fix, `chore/` tooling, config, docs and these
  rules, `audit/` changes from an audit or a study. Pull requests target `dev`, never
  `master` (`gh pr create --base dev`).
- **Commit messages**: English, imperative, subject of at most 72 characters.
- **No AI attribution** in commits, PR titles or bodies: no "Generated with …" line, no
  `🤖`, no `Co-Authored-By` naming an AI, no session link, whatever a tool default says.
- **Changelog before the pull request**: an entry in `changelog.md` under
  `## [Unreleased]`, below the fitting heading (`### Added`, `### Changed`, `### Removed`,
  `### Fixed`, `### Security`), newest first. Create the section above the newest release
  when it is missing; never rename it to a version.
- **Relock with `pyproject.toml`**: after changing its version or dependencies, run
  `make lock` and commit `uv.lock` in the same commit. Otherwise every `uv run`, `make start`
  included, rewrites the lockfile in each checkout.
- **English** for comments, docstrings, identifiers, log and exception strings, and every
  Markdown file.
- **Names of at least 6 characters that carry their meaning** (`candles` not `df`,
  `bar_count` not `n`), loop targets and parameters included. Exceptions: `self`/`cls`/`_`,
  names an external contract fixes (`tp1`, `sl`, OHLC columns), whole-word market terms
  (`bid`, `atr`). Do not rename legacy variables the task does not touch.

### Backtest reports and audits

- Reports go to `data/reports/`, audits to `data/audits/YYYY-MM-DD-<topic>.md`. Both are
  git-ignored and stay local; neither goes into `docs/` or the repository root.
- One session, one subfolder: every JSON, Markdown, HTML and chart file of a session goes
  into a single `data/reports/YYYY-MM-DD-<topic>/`.
- Every backtest writes its HTML dashboard beside its JSON. Never drop `html` from
  `--report-format`; research scripts pass `formats=("json", "md", "html")`;
  `make chart REPORT=<file>.json` adds a missing page.
- The latest-report line of a `docs/concepts/<strategy>.md`, here or in a mounted
  repository, links the dashboard in `data/reports/YYYY-MM-DD-<topic>/final/`. `final/`
  holds one page per strategy, the build that was decided on: copy the winning run's HTML
  there again each time the choice moves.
- In a git worktree, reports go under the **main checkout's** `data/reports/` (first line of
  `git worktree list`), because the worktree's own `data/` disappears with it. Pass the
  absolute path (`qte-backtest run --report <DIR>`, or `QTE_ENGINE__REPORTS_DIR` for
  `make backtest`); a bare `--report` writes into the worktree. Move a report that landed
  there before handing back. Audits are exempt.

## Changing code

- Check `git status` first and leave unrelated changes and untracked files alone.
- Make the smallest change that does what was asked and fits the architecture.
  Report other problems you notice instead of fixing them.
- Do not add or upgrade a production dependency unless the task needs it; say why.
- Ruff line length is 100. A deliberate `except Exception` carries
  `# noqa: BLE001 - <reason>`. Services are async; pytest runs with `asyncio_mode = "auto"`.
- A module opens with a docstring stating its job and its trade-offs.
- Cover a behaviour change with focused tests, failure paths and boundaries included.
- Never expose, commit or copy secrets from `.env`, credentials or tokens.

### High-risk paths

- `src/qte_strategy_engine/{broker_sink,runner,delivery,delivery_status,recovery}.py` and
  `{admission,decision,ownership,slot_builder,weekend_sweep}.py`: the live delivery path.
  A mistake sends or loses real orders.
- `migrations/versions/`: one Alembic chain for every engine.
- `src/qte_shared/models.py`, `src/qte_shared/strategies/strategy_base.py`: a contract with
  every private strategy repository.
- `src/qte_shared/providers/mt5/{protocol,history}.py`: the wire contract with
  `algo-trading-ingester` (subjects, request/reply shape, accepted `schema_version`). Both
  sides change together.

## Commands

```bash
uv run pytest tests/test_replay.py -q   # one file while iterating
make check                              # lockfile + Ruff + pytest, before handing back a code change
make format                             # ruff format and import sort
make db-check                           # also, when models or migrations changed
make audit                              # also, when the signal contract or a strategy changed
make backtest STRATEGY=QTE_EXAMPLE_EMA_ATR SYMBOL=XAUUSD TF=M15 FILE=data/parquet/tiingo/XAUUSD_M15.parquet
make status                             # read-only probe of everything the stack needs
make help                               # every other target
```

`make check` is green on `dev` and no CI runs it, so a failure is yours until the same
command fails on the base branch too.

The final report covers every change made, each command run with its result, and
whatever failed, was skipped, assumed or left untested. For a backtest, record what
reproduces it: data range, configuration, strategy, symbol, timeframe, seed, assumptions.

## Finding things

1. `rg -i "<topic>" docs/code-map.md`: which file owns a concept, command, setting or
   message. Update its row when you add, move or remove a module.
2. `sed -n '1,25p' <file>`: the docstring says what the module does and why.
3. `rg -n "<symbol>" src/<package> tests`, then `tests/test_<topic>.py`, the executable spec.

| Package | Owns |
| --- | --- |
| `src/qte_shared/` | Everything two services need: wire models, strategy and forecast contracts, sizing, mapping, config, NATS, Redis, Postgres, data providers |
| `src/qte_ingestion/` | Live feed, resampling, backfill |
| `src/qte_strategy_engine/` | Live loop, outbox and broker delivery, recovery, `qte-control` |
| `src/qte_backtest/` | Replay, fills, costs, metrics, reports, dashboard |
| `src/qte_strategy_audit/` | Audit and mount of strategy repositories |
| `src/qte_forecast/`, `src/qte_bot/` | Forecast service; operator's Telegram bot |
| `src/qte_simulator/` | WebSocket feed for `QTE_ENV=dev` only |
| `docs/` | Operator guides, `broker-contract.md`, `backtest-report.md`; `architecture.md` for why something is built this way |

- For any long page: `rg -n '^#{1,3} ' docs/<file>.md`, then read only the range you need.
- `find`, `grep -r` and globs from the root also walk `.venv/`, `data/` and the full
  repository copies in `.claude/worktrees/`. Name the folder to search.
- `rg` from the root skips the repositories mounted in `__strategies__/` and
  `__forecasts__/` because they are git-ignored, so no match proves nothing about them.
  Pass their path when the task targets them, and otherwise leave them alone. For the
  plugin shape alone, read `__strategies__/_boilerplate/` or `examples/__strategies__/`.

## Architecture invariants

- **`qte_shared` imports no service, and no service imports a sibling.** What two services
  need belongs in `qte_shared`; what one uses stays in it. `tests/test_packaging.py` checks
  the imports and lists the one exception.
- **`qte_backtest.replay` and `qte_strategy_engine.runner` produce identical signals**, both
  through `signal_factory`. Otherwise a backtest stops predicting live behaviour.
- **The plugin contract is structural**: a strategy repository restates the interface on its
  own side. A change to `strategy_base.py` or `models.py` is a contract change: check
  `src/qte_strategy_audit/contract.py` and run `make audit`.
- **No worker is needed.** QTE and the broker are a complete signal service on their own: the
  signals are read on Telegram, workers are optional consumers. A signal that no worker takes
  is a normal outcome, not a fault to report, alert on or fix.
- **Schema changes go through the single Alembic chain** (`make db-revision M="add x"`), whose
  `migrations/env.py` imports every engine's models.
- **Bars close on the clock, not on the next tick**, in ingestion and in the simulator.
- **Every bot listing is a `qte_bot.pagination.Paginator` sent through `PageStore.publish`**;
  a presenter never counts rows or splits messages. Add a new one to `every_long_listing` in
  `tests/test_bot_pagination.py`.

## Trading and destructive operations

- Without an explicit request and confirmation of the target environment, do not enable
  live trading, disable shadow mode, send live orders or change live credentials.
- `make shadow-off`, `make nuke`, database downgrades, volume deletion and history rewrites
  are destructive: verify the exact target and get approval immediately before running them.

## Knowledge vault (optional)

`QTE_KNOWLEDGE_DIR` points to a private Markdown vault of conclusions that span
sessions and repositories. Unset or missing: carry on, do not search for it.

- Before a study, an incident investigation, a design decision or a cross-repository
  contract change, read its `ecosystem/INDEX.md` and `qte/INDEX.md` (`research/INDEX.md` too
  for strategy or forecast work), then only the notes that match. Skip it for routine edits.
- A note is dated evidence: code, `docs/` and this file win. Report a contradiction.
- After such work, propose at most three notes, following the vault's `AGENTS.md`.
- Never copy vault content into this repository, its commits or its pull requests.

## Maintaining this file

It is loaded on every request, so add only what an agent would otherwise get wrong and
cannot read from the code; detail goes in `docs/`. Keep it under 200 lines.
