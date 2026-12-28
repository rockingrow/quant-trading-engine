# AUDIT.md — Engineering rules

Binding on every contributor, human or agent. [AGENTS.md](AGENTS.md) carries a
digest of these rules into every session; this file is the authority. Read the
relevant rule before you commit, open a PR, or write out a report.

---

## 1. Commit messages

- **Commit only when asked.** Do not create commits, push branches or open a
  pull request unless the user requests that action. Leave the work in the
  tree and say what you would commit.
- **English only.** No exceptions, including WIP and fixup commits.
- Imperative mood, describing what the commit makes the system do:
  `Make live delivery and startup recoverable`, not `fixed stuff` or
  `updated files`. Match the existing history — `git log --oneline -20`.
- Summary line ≤ 72 characters, no trailing period. Body wrapped at 72, and
  only when the *why* is not obvious from the diff.
- **No generated-by footers of any kind.** Specifically forbidden anywhere in
  the message: `Generated with Claude Code`, `Co-Authored-By: Claude …`,
  `Assisted-by:`, `🤖`, and any URL pointing at a Claude / Codex / agent
  session. The commit is authored by the person who owns the change.

**Why:** this repository is public and its history is the only durable record
of intent. Tooling attribution ages badly, leaks session URLs that outlive
their context, and says nothing a reviewer can use.

**Check before committing:**

```bash
git log -1 --format=%B | grep -Eiq 'claude|anthropic|codex|generated with|co-authored-by|assisted-by' \
  && echo "FORBIDDEN FOOTER — amend the message" || echo "commit message ok"
```

---

## 2. Comments, identifiers and docs are always English

Applies to inline comments, docstrings, `TODO` / `FIXME` notes, identifiers
(variables, functions, classes, modules), log and exception message strings,
every committed Markdown file (`README.md`, `docs/`, PR bodies), and the
local audit write-ups under `data/audits/`.

Vietnamese belongs in chat and in PR *conversation*, never in the tree. If a
comment is worth writing in Vietnamese, it is worth translating before it is
staged.

**Why:** the engine is public and the docstrings are the primary API
documentation — every module here opens with one. A mixed-language tree makes
`grep` unreliable and splits the reader base.

**Check on staged changes** (a heuristic: it looks for Vietnamese tone marks,
and ignores the em dashes and arrows the docstrings already use):

```bash
git diff --cached -U0 | grep '^+' \
  | grep -iq '[ăâđêôơưàáảãạèéẻẽẹìíỉĩịòóỏõọùúủũụỳýỷỹỵ]' \
  && echo "NON-ENGLISH TEXT in the diff" || echo "language ok"
```

---

## 3. Variable names: explicit, and at least 6 characters

Every declared name — local variables, function parameters, instance
attributes, module constants, comprehension and loop targets — must be spelled
out well enough to carry its meaning alone, and must be **≥ 6 characters**.

```python
# no
df   = load(symbol)         # 2
n    = len(bars)            # 1
res  = auditor.run()        # 3
cfg  = settings.runner      # 3, and an abbreviation
for i, b in enumerate(bars) # 1, 1

# yes
candles      = load(symbol)
bar_count    = len(candles)
audit_result = auditor.run()
runner_setup = settings.runner
for bar_index, candle in enumerate(candles):
```

**The floor is not the point — clarity is.** `result`, `values`, `object`,
`data12` all clear six characters and still fail this rule. Name what the value
*is* in this domain: `closed_trades`, `entry_price`, `pending_signals`.

Never abbreviate by deleting vowels (`sgnl`, `stgy`, `msgbuf`).

**Narrow exceptions**, and nothing beyond them:

| Allowed | Because |
| --- | --- |
| `self`, `cls`, `_` (deliberately unused) | Python protocol |
| Names fixed by an external contract | The broker wire format owns `tp1`, `tp2`, `sl`, `r_sl`, `flat`; OHLC columns are `open`/`high`/`low`/`close`; a vendor field keeps the vendor's spelling |
| Standard market vocabulary used as a whole word | `bid`, `ask`, `pnl`, `atr`, `ema`, `rsi` — as the *complete* name of that quantity, never as a prefix hiding a longer one |

**Legacy names are not in scope.** Apply this rule to what you write. Do not
rename existing variables in code the task does not otherwise touch — a
rename-only diff buries the real change and breaks `git blame` for no gain.

**Why:** the same file is read in three modes here — as live trading code, as
backtest replay, and as an audit artefact. A name that needs its declaration
line to be understood costs a reader (and an agent) a file jump every time.

---

## 4. Work on a prefixed branch; pull requests always target `dev`

- **Never commit onto a long-lived branch.** `dev`, `stage`, `prod` and
  `master` change only by merging a pull request. No implementation — code,
  tests, docs, configuration, not even a one-line fix — is committed or pushed
  to them directly.
- **Branch off `dev`**, so the PR diff contains only your work, and name the
  branch `<prefix>/<kebab-case-topic>`, for example
  `feature/account-open-position-ceiling`:

  | Prefix | For |
  | --- | --- |
  | `feature/` | New behaviour or a new capability |
  | `hotfix/` | A fix for something broken |
  | `chore/` | Tooling, configuration, dependencies, docs and these rules |
  | `audit/` | Changes that come out of an audit or a backtest study |

- Started editing on one of the four by mistake? Create the branch before you
  commit: `git switch -c <prefix>/<topic>` carries the working tree across.
- **Base branch is `dev`.** Every PR, without exception:
  `gh pr create --base dev --head <your-branch>`.
- `master` receives changes only through a release merge from `dev`, performed
  by the maintainer. Never open a PR into `master`.
- Opening the PR is the user's call (rule 1); prepare the branch and wait.
- PR title and body follow rule 1 and rule 2: English, and no generated-by
  footer — no `Generated with Claude Code`, no `🤖`, no `Co-Authored-By:` line —
  and no session links. The body states what changed, why, and how it was
  verified — paste the `make check` result.

**Why:** `dev` is what every branch is cut from and `master` is what gets
released. A commit landed straight on either skips review and drags unrelated
work into the next branch's diff. The prefix tells a reviewer what kind of
change to expect before opening it.

**Check before committing, and after opening the PR:**

```bash
git branch --show-current | grep -Eq '^(dev|stage|prod|master)$' \
  && echo "PROTECTED BRANCH — git switch -c <prefix>/<topic>" || echo "branch ok"
gh pr view --json title,body -q '.title + "\n" + .body' \
  | grep -Eiq 'claude|anthropic|codex|generated with|co-authored-by|assisted-by|🤖' \
  && echo "FORBIDDEN FOOTER — edit the PR" || echo "PR text ok"
```

---

## 5. Where generated artefacts go

| Artefact | Directory | Tracked in git |
| --- | --- | --- |
| Backtest reports — JSON, Markdown, HTML dashboards | `data/reports/<YYYY-MM-DD-topic>/` | No, git-ignored: regenerated per run and timestamped |
| Audits, reviews, quality write-ups | `data/audits/` | No, git-ignored: a dated local snapshot, never pushed to GitHub |

- Generated artefacts live only on the machine that produced them. `data/reports/`
  and `data/audits/` both keep just their `.gitkeep`; everything else in them is
  ignored. Do not commit an audit, and do not force-add one past the ignore rule.
- Backtests are written there by the tooling already (`make backtest`,
  `make chart`); do not redirect them elsewhere and do not hand-edit them.
- **One session, one subfolder.** Every file a session generates under
  `data/reports/` — each JSON, its Markdown, its HTML dashboard and any chart
  asset — goes into a single subfolder named for that session,
  `data/reports/YYYY-MM-DD-<topic>/`, for example
  `data/reports/2026-10-09-gold-oil-entry-exit-study/`. Never leave generated
  files loose at the top of `data/reports/`, and never split one session's
  output across several subfolders: a study is reviewed as a set, and a loose
  HTML page nobody can tie back to its JSON is noise. Pass the subfolder as the
  output directory (`--report data/reports/<YYYY-MM-DD-topic>`, or the
  `directory` argument of `BacktestReport.write`) so the tooling writes there from the start instead of
  moving files afterwards.
- Audits are named `YYYY-MM-DD-<topic>.md` — for example
  `data/audits/2026-08-26-repository-audit.md`. One file per audit run; update
  the existing file when re-verifying the same scope rather than opening a
  second one.
- `docs/` is for durable design documents that stay true as the code moves
  (`architecture.md`, `broker-contract.md`). An audit is a dated snapshot, so
  it does not belong there. Never write either kind of artefact to the
  repository root.
- Scratch and intermediate files stay outside the repository entirely.

---

## 6. Every backtest writes its HTML dashboard

A backtest is not finished until its HTML dashboard sits beside its JSON. The
JSON is what a script reads, but the dashboard is where equity, drawdown, the
trade marks on price and the diagnostics get looked at, and a run that exists
only as JSON is one nobody reviews.

- `qte-backtest run --report` and `make backtest` write `json,md,html` by
  default. Do not narrow `--report-format` to a list that leaves `html` out.
- Research scripts that drive `BacktestEngine` themselves must write it too:
  `build_report(result).write(directory, formats=("json", "md", "html"))`, or
  the default of `BacktestReport.write`, which already includes it.
- A JSON report without its dashboard, from an older run or another machine,
  gets one without re-running anything:
  `make chart REPORT=data/reports/<file>.json` (or
  `uv run qte-backtest chart <file>.json`), which writes `<file>.html` beside it.
- The dashboard lands in the session's subfolder with the JSON it belongs to
  (rule 5), never loose in `data/reports/`.
- An audit that cites a backtest links the dashboard as well as the JSON.

---

## 7. Update the changelog before you open a pull request

Every pull request carries its own entry in [`changelog.md`](changelog.md),
committed on the same branch and written **before** the PR is opened — code,
configuration, documentation, tooling and these rules alike.

- The entry goes under `## [Unreleased]`, below the Keep a Changelog heading
  that fits it: `### Added`, `### Changed`, `### Removed`, `### Fixed` or
  `### Security`, newest entry first. Add to the heading when it is already
  there; add the heading when it is not.
- **No `## [Unreleased]` section yet?** Create it directly under the intro
  paragraph, above the newest release, with only the headings you need. Never
  rename it to a version or a date; that is what cutting a release does.
- Write it the way its neighbours are written: a bold lead sentence, then what
  changed, and why it matters to someone who runs the engine. Name every
  environment variable, mapping key, default and behaviour it touches
  exactly. Say what an operator has to do about it, if anything.
- English (rule 2), and no private strategy logic, defaults or results: the
  file is public.
- Opening the PR is still the user's call (rule 1). Preparing the entry is part
  of getting the branch ready for it.

**Why:** the changelog is the one place an operator reads to learn what a
release does differently. An entry written at release time is rebuilt from
commit subjects and loses the *why*; written with the branch, it sits next to
the diff and is reviewed with it.

**Check before opening the PR** (compares the tree to `dev`, so it sees
committed and uncommitted work alike):

```bash
git diff --name-only dev | grep -qx 'changelog.md' \
  && echo "changelog touched" || echo "NO CHANGELOG ENTRY — update changelog.md"
```

---

## 8. A strategy document's latest report points at `final/`

A strategy's concept document — `docs/concepts/<strategy>.md` here, or the same
file in a mounted strategy repository — is read months later, by someone asking
"what does this book do now?". Its latest-report line must therefore resolve to
one page that is still the current answer, not to whichever session folder
happened to be newest when the line was written.

- The link points at the HTML dashboard under
  `data/reports/YYYY-MM-DD-<topic>/final/`. Create `final/` when it is not
  there yet; it is a plain subfolder of the session folder from rule 5.
- `final/` holds one page per strategy — the build that was decided on. Name it
  after the strategy, not after the run.
- **Keep it current while the conversation is still choosing.** Every time the
  build moves — a re-tuned default, another option switched on, a different
  candidate picked — copy that run's HTML into `final/` again, overwriting the
  previous page. The file there is always the last decision.
- The per-run dashboards stay beside their own JSON (rules 5 and 6). `final/`
  is a copy of the winner, never a replacement for them.
- A document whose latest-report line points straight at a run file, or at a
  `final/` page from an earlier choice, is a wrong document.

**Why:** a session produces many dashboards and only one of them ends up being
the book. Without a fixed place for the winner, the document either links a run
that was later rejected or links nothing, and the next person re-runs the whole
study to find out which page mattered.

---

## 9. `pyproject.toml` and `uv.lock` change together

- After changing the version or a dependency in `pyproject.toml`, run `make lock`
  and commit `uv.lock` in the same commit. A release version bump counts too.
- Do not discard a `uv.lock` diff that `uv run` produced before reading it: it
  usually means the committed lockfile is stale.

**Why:** `uv run` relocks a stale lockfile by itself, so a missed relock shows up
as a modified `uv.lock` in every checkout that starts the stack.

**Check before committing:**

```bash
make lock-check
```

It must run before any `uv run`, which would repair the file and hide the problem.

---

## Before you call the work done

- [ ] `make check` passes (lockfile, Ruff, pytest)
- [ ] `uv.lock` is committed with any `pyproject.toml` version or dependency
      change (rule 9)
- [ ] Comments, docstrings and Markdown are English (rule 2)
- [ ] New names are explicit and ≥ 6 characters (rule 3)
- [ ] Reports in one `data/reports/YYYY-MM-DD-<topic>/` subfolder per session,
      audits in `data/audits/`, both git-ignored (rule 5)
- [ ] Every backtest has its HTML dashboard beside its JSON (rule 6)
- [ ] Commit message is English with no generated-by footer (rule 1)
- [ ] Work sits on a `feature/`, `hotfix/`, `chore/` or `audit/` branch cut
      from `dev` — nothing committed to `dev`, `stage`, `prod` or `master`
      (rule 4)
- [ ] PR base branch is `dev`, and its title and body carry no generated-by
      footer (rule 4)
- [ ] `changelog.md` has an entry under `## [Unreleased]`, created if it was
      missing, before the PR is opened (rule 7)
- [ ] Each strategy document's latest report links the HTML dashboard in the
      session's `final/`, refreshed whenever the chosen build changed (rule 8)
