"""Message bodies for every command.

Separated from the handlers for the same reason the broker's bot separates
them: a body is a pure function of what the engine answered, so it can be
asserted on in a test without a Telegram session, and a handler stays a few
lines of "ask, render, send".

A reply that lists anything is a :class:`~qte_bot.pagination.Paginator`, which
cuts it into screen-sized pages; nothing here counts rows or characters itself.
Tables go through :mod:`qte_bot.tables`, which escapes and pads them; anything
outside a table is escaped here. Timestamps render in the display zone the
notifications use, so one chat does not show two clocks.
"""

from __future__ import annotations

import hashlib
import html
from datetime import UTC, datetime
from typing import Any

from qte_bot.mounts import MountedForecastRepository, MountedRepository
from qte_bot.pagination import (
    BoxSection,
    Choice,
    ChoiceMenu,
    Paginator,
    Section,
    TableSection,
    TextSection,
    page_mark,
)
from qte_bot.tables import marked
from qte_shared import emoji_constants as em
from qte_shared.config import settings
from qte_shared.entry_gate import EntryGate
from qte_shared.forecasts import ForecastResult, ForecastState
from qte_shared.forecasts.broadcast import ForecastBroadcast
from qte_shared.forecasts.rendering import display_moment, finding_rows
from qte_shared.market_data_plan import MarketDataPlan
from qte_shared.notifications.telegram_sink import clipped
from qte_shared.strategies.mapping import SymbolMapping
from qte_strategy_engine.db import ClosedCycle
from qte_strategy_engine.demo_signal import DemoDelivery

NO_RUNNER = (
    f"{em.WARNING} No runner answered. It may be down, or wired to another book — "
    "this bot is on <code>{namespace}</code>."
)
NO_INGESTION = (
    f"{em.WARNING} Ingestion did not answer. It may be down, or wired to another book — "
    "this bot is on <code>{namespace}</code>."
)

NO_FORECAST = (
    f"{em.WARNING} No forecast service answered. It is optional: QTE_FORECAST__ENABLED=true in "
    ".env starts it with the stack. This bot is on <code>{namespace}</code>."
)


def escaped(value: Any) -> str:
    return html.escape(str(value), quote=False)


def moment(value: Any, *, full: bool = False) -> str:
    """A timestamp as the chat shows it, or an em dash when there is none.

    ``full`` adds the year, the seconds and the zone, the way a notification
    stamps an event — for a moment that has to be told apart from one a few
    minutes away, such as the second a build was made.
    """
    if value is None:
        return "—"
    if not isinstance(value, datetime):
        try:
            value = datetime.fromisoformat(str(value))
        except ValueError:
            return escaped(value)
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    pattern = "%Y-%m-%d %H:%M:%S %Z" if full else "%m-%d %H:%M"
    return value.astimezone(settings.telegram.display_zone).strftime(pattern)


def header(title: str, namespace: str) -> str:
    return f"<b>{escaped(title)}</b> · <code>{escaped(namespace)}</code>"


#: How much of an error a reply repeats; it is library text, not ours.
MAX_PROBLEM_CHARS = 160


def problem(failure: Any) -> str:
    """An error, or an operator's own words, as a reply repeats them.

    Put on one line, escaped, then cut: a pasted block would otherwise be as
    tall as it has lines, in a headline every page repeats.
    """
    one_line = " ".join(str(failure).split())
    return clipped(escaped(one_line), MAX_PROBLEM_CHARS, marker="…")


def _paused_names(gate_payload: dict[str, Any]) -> list[str]:
    return [*gate_payload.get("symbols", []), *gate_payload.get("strategies", [])]


def _paused_summary(gate_payload: dict[str, Any]) -> str:
    if gate_payload.get("everything"):
        return "everything"
    paused_names = _paused_names(gate_payload)
    return f"{len(paused_names)} name(s)" if paused_names else "nothing"


def _paused_section(gate_payload: dict[str, Any]) -> TextSection:
    """What the gate names, one a line; empty when it blocks everything or nothing."""
    paused_names = [] if gate_payload.get("everything") else _paused_names(gate_payload)
    return TextSection(
        [f"· <code>{escaped(paused_name)}</code>" for paused_name in paused_names],
        heading="<b>Paused</b>",
    )


# ── Look ──────────────────────────────────────────────────────────────────


def redis_windows(windows: list[dict[str, Any]], namespace: str, provider: str | None) -> Paginator:
    """``/redis``: how many bars each series holds, and how fresh they are."""
    heading_line = header("Redis warm-up", namespace)
    if not windows:
        return Paginator(
            f"{heading_line}\n\nNo series are planned. Check the data-provider file "
            "(<code>config/data_providers/</code>)."
        )
    rows = [
        (
            window["symbol"],
            window["timeframe"],
            "?" if window.get("error") else window.get("bars", 0),
            "?" if window.get("error") else moment(window.get("newest_bar")),
        )
        for window in windows
    ]
    table = TableSection(
        ("Symbol", "TF", "Bars", "Newest"),
        rows,
        aligns=("l", "l", "r", "l"),
        max_widths=(12, 5, 6, 12),
    )
    written_by = f"Written by: <code>{escaped(provider)}</code>" if provider else ""
    return Paginator(heading_line, [table], footer=written_by)


def runner_status(status: dict[str, Any]) -> Paginator:
    """``/runner``: every strategy, and whether it can decide on the next bar."""
    strategies = status.get("strategies") or []
    title = header("Runner", str(status.get("namespace", "?")))

    gate = status.get("gate") or {}
    overview = (
        "Mode: <code>{mode}</code> · Delivery: {delivery} · Transport: <code>{transport}</code>"
        "\nPaused: <code>{paused}</code> · Up since: {since}".format(
            mode=escaped(status.get("execution_mode", "?")),
            delivery="PAUSED" if status.get("delivery_paused") else "live",
            transport=escaped(status.get("transport", "?")),
            paused=escaped(_paused_summary(gate)),
            since=moment(status.get("started_at")),
        )
    )
    entry_gate = EntryGate.from_payload(status.get("entry_gate"))
    if entry_gate.weekend:
        overview += f"\n{em.PAUSED} Weekend mode is ON: no new positions — <code>/weekend</code>"
    sections: list[Section] = [
        TextSection([overview]),
        _paused_section(gate),
        TextSection(
            [f"· <code>{escaped(name)}</code>" for name in sorted(entry_gate.strategies)],
            heading="<b>No new positions</b> (<code>/entries</code>)",
        ),
    ]

    if not strategies:
        sections.append(TextSection(["\nNo strategies are loaded."]))
        return Paginator(title, sections)

    rows = [
        (
            row.get("symbol"),
            row.get("timeframe"),
            row.get("strategy"),
            f"{row.get('bars', 0)}/{row.get('warmup', 0)}",
            marked(bool(row.get("ready"))),
            len(row.get("open_cycles") or []),
        )
        for row in strategies
    ]
    sections.append(
        TableSection(
            ("Symbol", "TF", "Strategy", "Bars", "Go", "Open"),
            rows,
            aligns=("l", "l", "l", "r", "l", "r"),
            max_widths=(10, 5, 22, 9, 2, 4),
        )
    )
    # "Go" is one character wide on purpose, so the reason it is not set has to
    # be spelled out underneath rather than guessed from the table.
    sections.append(
        TextSection(
            [
                f"· {escaped(row.get('symbol'))} {escaped(row.get('strategy'))}: "
                f"{escaped(_why_not_ready(row, status))}"
                for row in strategies
                if not row.get("ready")
            ],
            heading="<b>Not ready</b>",
        )
    )
    return Paginator(title, sections)


def _why_not_ready(row: dict[str, Any], status: dict[str, Any]) -> str:
    if not row.get("warm"):
        return f"still warming ({row.get('bars', 0)}/{row.get('warmup', 0)} bars)"
    if row.get("gated"):
        return "paused by /prevent"
    if row.get("uncertain"):
        return "an unreconciled delivery is blocking the pair"
    if status.get("delivery_paused"):
        return "live delivery is paused (shadow mode)"
    # Last: the promise about open positions holds only when nothing above does.
    if row.get("entries_blocked"):
        return "no new positions (/entries or /weekend); open ones are still managed"
    return "unknown"


#: The rule between a box's sections, the same one a position notification uses.
BOX_DIVIDER = "-----------"


def _bundle_lines(repository: MountedRepository | MountedForecastRepository) -> list[str]:
    """The build a repository's ``BUNDLE_VERSION.json`` describes, one fact a line.

    A folder with no stamp keeps one honest line rather than a column of
    blanks: a checkout that was never built has no version, and that is a fact
    about it, not a gap in the message.
    """
    stamp = repository.bundle
    if stamp is None:
        if repository.bundle_problem:
            reason = problem(repository.bundle_problem)
            return [f"{em.WARNING} BUNDLE_VERSION.json unreadable: {reason}"]
        return ["Version: — (no BUNDLE_VERSION.json)"]

    def text(key: str) -> str:
        value = stamp.get(key)
        return escaped(value) if value not in (None, "") else "—"

    tree = stamp.get("tree")
    dirty = stamp.get("dirty")
    if dirty is None:
        dirty_text = "—"
    else:
        dirty_text = f"{em.WARNING} yes" if dirty else "no"
    return [
        f"Version: {text('version')}",
        f"Built: {moment(stamp.get('built_at') or None, full=True)}",
        f"Branch: {text('branch')} | Commit: {text('commit')}",
        # The full tree hash is forty characters and the version token already
        # carries its first eight; a phone shows the same eight here.
        f"Tree: {escaped(str(tree)[:8]) if tree else '—'} | Content: {text('content')}",
        f"Mode: {text('mode')} | Dirty: {dirty_text}",
    ]


def _strategy_lines(repository: MountedRepository) -> list[str]:
    """What the repository publishes, from the mount record."""
    if not repository.recorded:
        return ["Strategies: not in strategies.toml", "Run: make strategy-mount"]
    if not repository.strategies:
        return ["Strategies: none published"]
    names = sorted(repository.strategies)
    lines = [f"Strategies ({len(names)}):"]
    for name in names:
        if repository.strategies[name]:
            lines.append(f"{em.FLAG_ON} {escaped(name)}")
        else:
            lines.append(f"{em.FLAG_OFF} {escaped(name)} (failed audit)")
    return lines


def strategy_box(repository: MountedRepository) -> BoxSection:
    """One mounted repository as one box: its build, then what it publishes."""
    return BoxSection(
        f"[{em.PACKAGE} {escaped(repository.name)}]",
        [
            BOX_DIVIDER,
            *_bundle_lines(repository),
            BOX_DIVIDER,
            *_strategy_lines(repository),
            BOX_DIVIDER,
        ],
    )


def _published_model_lines(repository: MountedForecastRepository) -> list[str]:
    """What the repository publishes, from the mount record."""
    if not repository.recorded:
        return ["Models: not in forecasts.toml", "Run: make forecast-mount"]
    if repository.manifest_failed:
        # Not "none published": the repository is broken, and an operator who read
        # it as empty would look for a model that was never going to load.
        return [
            f"{em.FLAG_OFF} manifest.py would not import",
            "Fix it, then run: make forecast-mount",
        ]
    published = repository.published
    if not published:
        return ["Models: none published"]
    model_names = sorted(published)
    model_lines = [f"Models ({len(model_names)}):"]
    for model_name in model_names:
        if published[model_name]:
            model_lines.append(f"{em.FLAG_ON} {escaped(model_name)}")
        else:
            model_lines.append(f"{em.FLAG_OFF} {escaped(model_name)} (failed audit)")
    return model_lines


def forecast_box(repository: MountedForecastRepository) -> BoxSection:
    """One mounted model repository as one box: its build, then what it publishes."""
    return BoxSection(
        f"[{em.PACKAGE} {escaped(repository.name)}]",
        [
            BOX_DIVIDER,
            *_bundle_lines(repository),
            BOX_DIVIDER,
            *_published_model_lines(repository),
            BOX_DIVIDER,
        ],
    )


def forecast_bundles(repositories: list[MountedForecastRepository], namespace: str) -> Paginator:
    """``/models``: one box per mounted forecast model repository.

    The disk again, for the reason ``/strategies`` reads it: the service holds
    the build it imported before a deploy until it restarts, and ``/forecast``
    bare is its own account of what it loaded.
    """
    heading = header("Forecast models", namespace)
    if not repositories:
        return Paginator(
            f"{heading}\n\nNo model repository is mounted in <code>__forecasts__/</code>. "
            "Clone one in and run <code>make forecast-mount</code>."
        )
    repository_count = len(repositories)
    footer = (
        f"{repository_count} {'repository' if repository_count == 1 else 'repositories'} · "
        "read from disk — <code>/forecast</code> shows what runs"
    )
    return Paginator(
        heading, [forecast_box(repository) for repository in repositories], footer=footer
    )


def strategy_bundles(repositories: list[MountedRepository], namespace: str) -> Paginator:
    """``/strategies``: one box per mounted repository.

    What is read is the disk — ``/runner`` is the process's own account of what
    it loaded — and the footer says so.
    """
    title = header("Strategies", namespace)
    if not repositories:
        return Paginator(
            f"{title}\n\nNo strategy repository is mounted in <code>__strategies__/</code>. "
            "Clone one in and run <code>make strategy-mount</code>."
        )
    count = len(repositories)
    footer = (
        f"{count} {'repository' if count == 1 else 'repositories'} · read from disk — "
        "<code>/runner</code> shows what is loaded"
    )
    return Paginator(
        title, [strategy_box(repository) for repository in repositories], footer=footer
    )


def open_positions(positions: list[dict[str, Any]], namespace: str) -> Paginator:
    """``/positions``: the whole book, one row per cycle."""
    title = header("Open positions", namespace)
    if not positions:
        return Paginator(f"{title}\n\nFlat — nothing is open.")
    rows = [
        (
            position.get("symbol"),
            position.get("timeframe") or "—",
            position.get("strategy"),
            position.get("signal_uxid"),
            moment(position.get("opened_at")),
        )
        for position in positions
    ]
    table = TableSection(
        ("Symbol", "TF", "Strategy", "Signal", "Opened"),
        rows,
        max_widths=(10, 5, 18, 16, 12),
    )
    return Paginator(title, [table], footer=f"{len(positions)} open")


#: Rows of ``/closed`` asked of the database at a time: one screen of the widest
#: row that table can draw.
CLOSED_PER_PAGE = 8


def closed_cycles(
    cycles: list[ClosedCycle], namespace: str, *, number: int, page_count: int, closed_total: int
) -> Paginator:
    """``/closed``: one database page of finished cycles, newest close first."""
    title = header("Closed positions", namespace)
    if not cycles:
        return Paginator(f"{title}\n\nNothing has closed in this book yet.")
    rows = [
        (
            cycle.symbol,
            cycle.timeframe,
            cycle.strategy,
            cycle.closed_by,
            moment(cycle.opened_at),
            moment(cycle.closed_at),
        )
        for cycle in cycles
    ]
    table = TableSection(
        ("Symbol", "TF", "Strategy", "By", "Opened", "Closed"),
        rows,
        max_widths=(10, 5, 16, 5, 12, 12),
    )
    footer = f"{page_mark(number, page_count)} · {closed_total} closed"
    return Paginator(title, [table], footer=footer)


# ── Act ───────────────────────────────────────────────────────────────────


def scope_text(scope: dict[str, Any]) -> str:
    """How a scope reads in a message: the words the operator typed."""
    if scope.get("everything"):
        return "<b>everything</b>"
    if scope.get("symbol"):
        return f"symbol <code>{escaped(scope['symbol'])}</code>"
    return f"strategy <code>{escaped(scope.get('strategy'))}</code>"


def flat_confirmation(
    scope: dict[str, Any], namespace: str, open_count: int, wider_count: int | None = 0
) -> str:
    """*wider_count* is ``None`` when it could not be read."""
    wider = ""
    if wider_count is None:
        wider = "Closed trades that workers on a wider risk level may still hold: unknown.\n"
    elif wider_count:
        wider = (
            f"Also {wider_count} closed trade(s) that workers on a wider risk level may "
            "still hold.\n"
        )
    return (
        f"{em.WARNING} Close {open_count} position(s) on {scope_text(scope)}?\n"
        f"{wider}"
        f"Book: <code>{escaped(namespace)}</code>\n\n"
        "This sends a FLAT through the broker, the same as any other exit."
    )


FLAT_UNCONFIRMED = (
    f"{em.WARNING} The runner did not report on the FLAT in time, so some positions may still "
    "be open. Check <code>/positions</code> before sending <code>/flat</code>."
)


def flat_result(reply: dict[str, Any], scope: dict[str, Any]) -> Paginator:
    """What the runner refused and why, then what it managed.

    Refusals come first, and the footer counts them on every page: a position
    still open must not wait behind a Next button.
    """
    if reply.get("error"):
        return Paginator(f"{em.WARNING} {problem(reply['error'])}")
    closed = reply.get("closed") or []
    refused = reply.get("refused") or []
    if not closed and not refused:
        return Paginator(f"Nothing was open on {scope_text(scope)}.")
    return Paginator(
        sections=[
            TextSection(
                [
                    f"· {escaped(row.get('symbol'))} {escaped(row.get('strategy'))}: "
                    f"{problem(row.get('reason'))}"
                    for row in refused
                ],
                heading=f"{em.WARNING} Not closed ({len(refused)}):",
            ),
            TextSection(
                [
                    f"· {escaped(row.get('symbol'))} {escaped(row.get('strategy'))} "
                    f"<code>{escaped(row.get('signal_uxid'))}</code>"
                    for row in closed
                ],
                heading=f"{em.CONFIRM} Closed {len(closed)}:",
            ),
        ],
        footer=f"{em.WARNING} {len(refused)} NOT closed · {len(closed)} closed" if refused else "",
    )


def gate_result(
    gate_payload: dict[str, Any], *, blocking: bool, announced: bool, namespace: str
) -> Paginator:
    """What the gate now blocks, and whether the running runner knows yet."""
    headline = f"{em.PAUSED} Not deciding on" if blocking else f"{em.RESUMED} Deciding again"
    reach = (
        "Applied now."
        if announced
        else "Stored, but no runner answered — it will pick this up on its next bar or restart."
    )
    return Paginator(
        f"{headline} — now paused: <code>{escaped(_paused_summary(gate_payload))}</code>",
        [_paused_section(gate_payload)],
        footer=f"Book: <code>{escaped(namespace)}</code>\n{reach}",
    )


# ── Stopping new positions ────────────────────────────────────────────────

NO_ENTRY_GATE = (
    f"{em.WARNING} Could not read or store the setting in Redis, so nothing was changed "
    "and nothing was closed."
)
#: The promise both commands make, said wherever a block is offered or confirmed.
OPEN_POSITIONS_STAY = "Open positions are still managed to their own exit."


def name_token(name: str) -> str:
    """A name as a button carries it: callback data is capped at 64 bytes.

    Derived from the name, so a button pressed after the list has changed finds
    the same strategy, model or symbol, or nothing at all.
    """
    return hashlib.sha256(name.encode()).hexdigest()[:12]


def entry_menu(
    names: list[str], gate: EntryGate, namespace: str, *, runner_answered: bool, refusal: str = ""
) -> Paginator:
    """``/entries``: every strategy as a button, marked with whether it may open."""
    listed = sorted({*names, *gate.strategies})
    title = header("New positions", namespace)
    notes = [refusal] if refusal else []
    if not listed:
        return Paginator(title, [TextSection([*notes, "No strategy is loaded or mounted."])])
    if gate.weekend:
        notes.append(f"{em.PAUSED} Weekend mode is ON, so none of them opens anything.")
    if not runner_answered:
        notes.append(f"{em.WARNING} The runner is not answering; these are the mounted ones.")
    notes.append(f"{em.FLAG_ON} may open · {em.FLAG_OFF} blocked. Pick one to change it.")
    return ChoiceMenu(
        title,
        [TextSection(notes)],
        choices=[
            Choice(
                f"{em.FLAG_OFF if name in gate.strategies else em.FLAG_ON} {name}",
                f"ent:ask:{name_token(name)}",
            )
            for name in listed
        ],
        footer=f"{len(gate.strategies)} of {len(listed)} blocked",
    )


def _open_count_line(open_count: int) -> str:
    # The read answers empty when Postgres is down, so "none" is not a promise.
    return f"Open now: {open_count}" if open_count else "Open now: none recorded"


def _block_choices(prefix: str, open_count: int, *, suffix: str = "") -> list[Choice]:
    counted = f" ({open_count})" if open_count else ""
    return [
        Choice(f"{em.PAUSED} Block, keep open positions", f"{prefix}:block{suffix}"),
        Choice(f"{em.FLAT} Block + FLAT open positions{counted}", f"{prefix}:flat{suffix}"),
    ]


def entry_question(strategy: str, gate: EntryGate, namespace: str, open_count: int) -> Paginator:
    """The card one strategy opens: block it, block it and go flat, or allow it."""
    blocked = strategy in gate.strategies
    suffix = f":{name_token(strategy)}"
    notes = [
        f"Strategy: <code>{escaped(strategy)}</code>",
        f"New positions: {'<b>blocked</b>' if blocked else '<b>allowed</b>'}",
        _open_count_line(open_count),
        OPEN_POSITIONS_STAY if blocked else f"Blocking covers every symbol. {OPEN_POSITIONS_STAY}",
    ]
    choices = (
        [Choice(f"{em.RESUMED} Allow new positions", f"ent:allow{suffix}")]
        if blocked
        else _block_choices("ent", open_count, suffix=suffix)
    )
    return ChoiceMenu(
        header("New positions", namespace),
        [TextSection(notes)],
        choices=[*choices, Choice(f"{em.CANCEL} Cancel", "ent:list")],
    )


def weekend_question(gate: EntryGate, namespace: str, open_count: int) -> Paginator:
    """``/weekend``: the switch as it stands, and what pressing it would do."""
    notes = [
        f"Weekend mode: {'<b>ON</b>' if gate.weekend else '<b>OFF</b>'}",
        _open_count_line(open_count),
        "On, no strategy opens a position on any symbol, crypto included, until you turn "
        f"it off here. {OPEN_POSITIONS_STAY}",
    ]
    choices = (
        [Choice(f"{em.RESUMED} Turn weekend mode off", "wknd:allow")]
        if gate.weekend
        else _block_choices("wknd", open_count)
    )
    return ChoiceMenu(
        header("Weekend mode", namespace),
        [TextSection(notes)],
        choices=[*choices, Choice(f"{em.CANCEL} Cancel", "wknd:no")],
    )


def entry_gate_result(
    gate: EntryGate,
    namespace: str,
    *,
    strategy: str | None,
    blocked: bool,
    announced: bool,
    flat_asked: bool,
) -> Paginator:
    """What the change did. *strategy* is ``None`` for weekend mode."""
    if strategy is not None:
        subject = f"<code>{escaped(strategy)}</code>"
        headline = (
            f"{em.PAUSED} New positions blocked on {subject}."
            if blocked
            else f"{em.RESUMED} {subject} may open positions again."
        )
    else:
        headline = (
            f"{em.PAUSED} Weekend mode is ON: no new positions."
            if blocked
            else f"{em.RESUMED} Weekend mode is OFF."
        )
    notes = []
    if not announced:
        notes.append(
            f"{em.WARNING} Stored, but no runner confirmed it. A running one reads it before its "
            "next entry, a stopped one when it starts; a build older than this command ignores it."
        )
    if blocked and flat_asked:
        notes.append(
            "Closing the open positions…"
            if announced
            else f"{em.WARNING} Nothing was closed. Use <code>/flat</code> once it answers."
        )
    elif blocked:
        notes.append(OPEN_POSITIONS_STAY)
    elif strategy is not None and gate.weekend:
        notes.append(f"{em.WARNING} Weekend mode is still ON, so it opens nothing yet.")
    elif strategy is None and gate.strategies:
        notes.append(f"{len(gate.strategies)} strategy(s) still blocked by <code>/entries</code>.")
    notes.append(f"Book: <code>{escaped(namespace)}</code>")
    sections = [TextSection(notes)]
    if strategy is None:
        return Paginator(headline, sections)
    return ChoiceMenu(headline, sections, choices=[Choice("◀ All strategies", "ent:list")])


def warmup_result(reply: dict[str, Any], namespace: str) -> Paginator:
    """``/warmup``: what failed, then what each series holds now."""
    warmed = reply.get("warmed") or []
    unknown = reply.get("unknown") or []
    if not warmed:
        return Paginator(
            f"Nothing to warm up on <code>{escaped(namespace)}</code>.{_unknown_line(unknown)}"
        )
    rows = [
        (
            row.get("symbol"),
            row.get("timeframe"),
            row.get("bars_before", "—") if "error" not in row else "—",
            row.get("bars", "—") if "error" not in row else "err",
        )
        for row in warmed
    ]
    table = TableSection(
        ("Symbol", "TF", "Before", "Now"),
        rows,
        aligns=("l", "l", "r", "r"),
        max_widths=(10, 5, 7, 7),
    )
    failures = TextSection(
        [
            f"{em.WARNING} {escaped(row.get('symbol'))} {escaped(row.get('timeframe'))}: "
            f"{problem(row.get('error'))}"
            for row in warmed
            if row.get("error")
        ]
    )
    footer = _unknown_line(unknown)
    if failures.entries:
        footer = f"{em.WARNING} {len(failures.entries)} series failed{footer}"
    return Paginator(
        header("Warm-up requested", namespace),
        [failures, table],
        footer=footer.lstrip("\n"),
    )


def flush_result(reply: dict[str, Any], namespace: str) -> Paginator:
    """``/flush``: what was dropped."""
    flushed = reply.get("flushed") or []
    unknown = reply.get("unknown") or []
    if not flushed:
        return Paginator(
            f"Nothing was flushed on <code>{escaped(namespace)}</code>.{_unknown_line(unknown)}"
        )
    rows = [(row.get("symbol"), row.get("timeframe"), row.get("dropped", 0)) for row in flushed]
    table = TableSection(
        ("Symbol", "TF", "Dropped"), rows, aligns=("l", "l", "r"), max_widths=(10, 5, 8)
    )
    return Paginator(
        header("Warm-up flushed", namespace),
        [table],
        footer=f"Each window is owed again; /warmup asks for it now.{_unknown_line(unknown)}",
    )


def _unknown_line(unknown: list[str]) -> str:
    if not unknown:
        return ""
    return f"\n{em.WARNING} Not fed here: <code>" + escaped(", ".join(unknown)) + "</code>"


# ── Configuration, read back from the files an operator edits ─────────────

#: Parameters spelled out beside a pair before the rest is counted instead.
MAX_PARAMS_PER_ROW = 6


def _params_text(params: dict[str, Any]) -> str:
    """One pair's overrides as ``key=value``, in the file's own order."""
    if not params:
        return "—"
    items = list(params.items())
    rendered = " ".join(f"{key}={value}" for key, value in items[:MAX_PARAMS_PER_ROW])
    if len(items) > MAX_PARAMS_PER_ROW:
        rendered += f" +{len(items) - MAX_PARAMS_PER_ROW}"
    return rendered


def strategy_mapping(mapping: SymbolMapping, namespace: str) -> Paginator:
    """``/mapping``: the symbol → strategy table, as the file states it.

    The absent file and the empty one are told apart, because they are two
    different instructions: no table at all means every strategy keeps the
    symbols it declares on itself, while a table that maps nothing means trade
    nothing. They differ by a deploy, so a message that collapsed them would be
    the one an operator reads on the quiet weekend that was not meant to be
    quiet.
    """
    title = header("Strategies mapping", namespace)
    if not mapping:
        return Paginator(
            f"{title}\n\nNo mapping table is deployed "
            f"(<code>{escaped(settings.engine.mapping_file.name)}</code>), so every strategy "
            "keeps the symbols it declares on itself."
        )
    source = f"File: <code>{escaped(mapping.source.name if mapping.source else '—')}</code>"
    if not mapping.pairings:
        return Paginator(
            f"{title}\n{source}\n\n⚠️ The table maps no pairs, so nothing is traded. "
            "A symbol switched off keeps its entry with <code>enabled = false</code>."
        )

    # Grouped under each symbol rather than tabulated, for the reason the
    # drill's report is not a table either: these names run past thirty
    # characters and a pair's long and short variant differ by a suffix, so a
    # column wide enough to tell them apart is wider than a phone.
    sections: list[Section] = [
        TextSection(
            [
                f"· <code>{escaped(pairing.strategy)}</code> — "
                f"{escaped(_params_text(pairing.params))}"
                for pairing in mapping.pairings
                if pairing.symbol == symbol
            ],
            heading=f"<b>{escaped(symbol)}</b>",
        )
        for symbol in mapping.symbols
    ]
    sections.append(
        TextSection(
            [
                f"· <code>{escaped(name)}</code>: {escaped(_params_text(values))}"
                for name, values in sorted(mapping.strategy_defaults.items())
            ],
            heading="<b>Per-strategy defaults</b> (a pair's own params win over these)",
        )
    )
    footer = (
        f"{len(mapping.pairings)} pair(s) · {len(mapping.symbols)} symbol(s)\n"
        "Read from the file — <code>/runner</code> shows what is loaded."
    )
    return Paginator(f"{title}\n{source}", sections, footer=footer)


def data_providers(plans: dict[str, MarketDataPlan], namespace: str) -> Paginator:
    """``/provider``: each provider's plan — its symbols, and its own knobs.

    Each provider starts a page of its own, because each reads its own
    ``config/data_providers/<provider>.toml`` and a merged view would lose the
    ``[provider]`` table that half the question is about. No credential can
    appear here: the parser drops every credential-shaped key as it reads the
    file, and the vendor key lives in ``.env`` instead.
    """
    title = header("Data providers", namespace)
    if not plans:
        return Paginator(
            f"{title}\n\nNo provider is configured (<code>QTE_MARKET_DATA__PROVIDER</code>)."
        )

    sections: list[Section] = []
    for provider, plan in plans.items():
        provider_label = f"<b>{escaped(provider)}</b>"
        if not plan:
            sections.append(
                TextSection(
                    [
                        "No plan file is deployed, so the <code>QTE_ENGINE__*</code> defaults "
                        "decide what is subscribed."
                    ],
                    heading=provider_label,
                    starts_page=True,
                )
            )
            continue
        plan_notes = [f"File: <code>{escaped(plan.source.name if plan.source else '—')}</code>"]
        if not plan.feeds:
            plan_notes.append("⚠️ The plan enables no symbol, so nothing is subscribed.")
        sections.append(TextSection(plan_notes, heading=provider_label, starts_page=True))
        sections.append(
            TableSection(
                ("Symbol", "Market", "Timeframes"),
                [(feed.symbol, feed.market, ", ".join(feed.timeframes)) for feed in plan.feeds],
                max_widths=(12, 8, 24),
                heading=f"<b>Symbols</b> · {escaped(provider)}",
            )
        )
        sections.append(
            TextSection(
                [
                    f"· <code>{escaped(key)}</code> = <code>{escaped(value)}</code>"
                    for key, value in sorted(plan.options.items())
                ],
                heading=f"<b>Vendor options</b> · {escaped(provider)}",
            )
        )

    footer = (
        f"Deciding on: <code>{escaped(settings.engine.signal_timeframe)}</code> · "
        "read from the files — <code>/redis</code> shows what is held."
    )
    return Paginator(title, sections, footer=footer)


# ── The drill ─────────────────────────────────────────────────────────────

DEMO_RUNNING = (
    "⏳ A demo drill is already running on <code>{namespace}</code>. It fires one open cycle "
    "per strategy and takes a few seconds each; wait for its report rather than starting a "
    "second one."
)


def demo_started(target: str, namespace: str) -> str:
    """The holding message the drill's own report replaces when it is done."""
    return (
        f"⏳ Firing a demo signal for {target} on <code>{escaped(namespace)}</code>…\n"
        "Driving each strategy over ideal candles, which takes a few seconds per pair."
    )


def demo_result(
    deliveries: list[DemoDelivery], failures: list[str], namespace: str, target: str
) -> Paginator:
    """``/demo``: what each strategy decided, and whether its envelope left.

    Three outcomes are kept apart because they mean different things. An
    envelope that did not leave is a transport fault. A strategy that *raised*
    while being driven is the drill's own finding — it would raise on a live
    bar too. A strategy that merely declined every regime is neither: the
    payload went out as a synthetic fallback, and what is proven is the path
    rather than the edge.
    """
    title = header("Demo signal", namespace)
    if not deliveries and not failures:
        return Paginator(
            f"{title}\n\nNothing to fire for {target}: no mounted strategy is mapped to a "
            "symbol. <code>/mapping</code> shows the table, <code>/strategies</code> the mount."
        )

    # One entry per delivery rather than a table: a strategy name runs well past
    # thirty characters here, and the two that differ only by a suffix — a
    # pair's long variant and its short one — would truncate into the same row
    # and the report would say nothing about which of them fired.
    fired_entries = []
    for delivery in deliveries:
        signal = delivery.demo.signal
        mark = "✅" if delivery.delivered else "❌"
        fired_entries.append(
            f"{mark} <code>{escaped(signal.strategy)}</code>\n"
            f"   {escaped(signal.symbol)} {escaped(signal.position.action.value)} · "
            f"{escaped(delivery.demo.source)} data"
        )
    problems = [
        f"⚠️ {escaped(delivery.demo.signal.strategy)} not delivered: {problem(delivery.error)}"
        for delivery in deliveries
        if not delivery.delivered
    ]
    problems.extend(
        f"🔴 {escaped(delivery.demo.signal.strategy)} raised while being driven: "
        f"<code>{problem(delivery.demo.strategy_error)}</code> — it would raise on a "
        "live bar too."
        for delivery in deliveries
        if delivery.demo.strategy_error
    )
    problems.extend(f"🔴 No payload could be built for {problem(failure)}" for failure in failures)

    closing_notes = [
        f"Published on <code>{escaped(settings.broker.demo_subject_prefix)}.*</code>. The "
        "broker answers each with a Telegram card and forwards nothing to a worker."
    ]
    synthetic = [delivery for delivery in deliveries if not delivery.demo.from_strategy]
    if synthetic:
        closing_notes.append(
            f"<i>{len(synthetic)} payload(s) are a synthetic fallback: the strategy entered on "
            "none of the four regimes, which is ordinary — the transport is what was tested.</i>"
        )
    delivered = sum(1 for delivery in deliveries if delivery.delivered)
    footer = f"{delivered} of {len(deliveries) + len(failures)} fired"
    if problems:
        footer += f" · {em.WARNING} {len(problems)} problem(s)"
    # Problems lead, so a clean-looking first page means a clean drill.
    return Paginator(
        title,
        [TextSection(problems), TextSection(fired_entries), TextSection(closing_notes)],
        footer=footer,
    )


# ── Forecasts ─────────────────────────────────────────────────────────────


#: What a forecast button carries in place of a name's token.
EVERY_CHOICE = "all"
#: Symbol buttons side by side.
SYMBOL_COLUMNS = 3


def forecast_model_menu(
    models: list[dict[str, Any]], namespace: str, *, refusal: str = ""
) -> Paginator:
    """The first step of ``/forecast``: every model, or one of them."""
    title = header("Forecast models", namespace)
    if not models:
        return Paginator(title, [TextSection(["The service is running no model."])])
    model_rows = [
        f"· <b>{escaped(described.get('name'))}</b> — "
        + (
            escaped(described.get("schedule"))
            if described.get("symbols")
            else "No forecast symbols enabled."
        )
        for described in models
    ]
    return ChoiceMenu(
        f"{title}\n\n{refusal}" if refusal else title,
        [TextSection(model_rows)],
        pinned=[Choice("All models", f"fc:model:{EVERY_CHOICE}")],
        choices=[
            Choice(str(described["name"]), f"fc:model:{name_token(str(described['name']))}")
            for described in models
        ],
        footer="Pick a model, then a symbol.",
    )


def forecast_symbol_menu(
    chosen: list[dict[str, Any]], namespace: str, *, every_model: bool, refusal: str = ""
) -> Paginator:
    """The second step: every symbol of the selection, or one of them.

    One model also shows what it takes, straight from what it declares, for a
    request typed with parameters.
    """
    symbols = forecast_symbols(chosen)
    if every_model:
        title = header("Every model", namespace)
        details = [
            f"· <b>{escaped(described.get('name'))}</b>: "
            + (escaped(", ".join(described.get("symbols") or [])) or "none")
            for described in chosen
        ]
        model_part = EVERY_CHOICE
    else:
        model_name = str(chosen[0]["name"])
        title = header(model_name, namespace)
        details = _model_lines(chosen[0])
        model_part = name_token(model_name)
    headline = f"{title}\n\n{refusal}" if refusal else title
    back = Choice("◀ Models", "fc:list")
    if not symbols:
        return ChoiceMenu(headline, [TextSection(details)], choices=[back])
    return ChoiceMenu(
        headline,
        [TextSection(details)],
        pinned=[back, Choice("All symbols", f"fc:run:{model_part}:{EVERY_CHOICE}")],
        choices=[Choice(symbol, f"fc:run:{model_part}:{name_token(symbol)}") for symbol in symbols],
        columns=SYMBOL_COLUMNS,
        footer="Pick a symbol to run it now.",
    )


def forecast_symbols(chosen: list[dict[str, Any]]) -> list[str]:
    """Every symbol enabled for the chosen models, each once, in their own order."""
    return list(
        dict.fromkeys(
            str(symbol) for described in chosen for symbol in described.get("symbols") or []
        )
    )


def _model_lines(described: dict[str, Any]) -> list[str]:
    symbols = described.get("symbols") or []
    if not symbols:
        return ["No forecast symbols enabled."]
    example = f"/forecast {described.get('name')} {symbols[0]}"
    lines = [
        f"Runs: {escaped(described.get('schedule'))}",
        f"On: {escaped(', '.join(symbols))}",
        f"Timeframes: {escaped(', '.join(described.get('supported_timeframes') or []))}",
        f"<code>{escaped(example)}</code>",
    ]
    configured = described.get("params") or {}
    for parameter in described.get("parameters") or []:
        label = parameter.get("name")
        notes = [str(parameter.get("type"))]
        if parameter.get("choices"):
            notes.append("one of " + ", ".join(str(choice) for choice in parameter["choices"]))
        for bound, word in (("minimum", "from"), ("maximum", "to")):
            if parameter.get(bound) is not None:
                notes.append(f"{word} {parameter[bound]}")
        if parameter.get("description"):
            notes.append(str(parameter["description"]))
        lines.append(
            f"· <code>{escaped(label)}={escaped(configured.get(label))}</code> "
            f"{escaped(', '.join(notes))}"
        )
    return lines


def forecast_results(
    title: str,
    results: list[ForecastResult],
    problems: list[str],
    namespace: str,
) -> Paginator:
    """The answers of one ``/forecast``, a section each. *problems* are escaped lines."""
    is_one_model = len({result.model for result in results}) <= 1
    sections: list[Section] = []
    for result in results:
        if result.state is not ForecastState.READY:
            state_text = result.state.value.replace("_", " ").lower()
            problems = [
                *problems,
                f"· {escaped(result.symbol)} {escaped(_asked_series(result, is_one_model))}: "
                f"{state_text} — <code>{problem(result.reason)}</code>",
            ]
            continue
        sections.append(
            TextSection(
                finding_rows(result) or ["Nothing to report."],
                heading=(
                    f"<b>{escaped(result.symbol)}</b> "
                    f"{escaped(_asked_series(result, is_one_model))} · "
                    f"{display_moment(result.as_of)}"
                    + (f" · {escaped(result.provider)}" if result.provider else "")
                    + (" · STALE DATA" if result.stale else "")
                ),
            )
        )
    footer = ""
    if is_one_model and results and results[0].params:
        footer = f"<code>{escaped(_params_text(results[0].params))}</code>"
    return Paginator(
        header(title, namespace),
        [TextSection(problems, heading=f"{em.WARNING} <b>No forecast</b>"), *sections],
        footer=footer,
    )


def _asked_series(result: ForecastResult, is_one_model: bool) -> str:
    """The timeframe, after the model's name where the title does not hold it."""
    return result.timeframe if is_one_model else f"{result.model} {result.timeframe}"


# ── The forecast broadcast ────────────────────────────────────────────────

NO_BROADCAST_SETTING = (
    f"{em.WARNING} Could not read or store the forecast broadcast setting in Redis, so "
    "nothing was changed."
)
#: Said under every answer, because it is what an operator is really asking about.
BROADCAST_TIMING = "Takes effect with the next forecast message; ones already sent stay."


def _broadcast_headline(title: str, namespace: str, *, notice: str = "", refusal: str = "") -> str:
    lines = [header(title, namespace)]
    if refusal:
        lines.append(f"\n{refusal}")
    if notice:
        lines.append(f"\n{notice}")
    return "".join(lines)


def _broadcast_warning(broadcast: ForecastBroadcast) -> str:
    """Why the switch, as it stands, would post nothing — empty when it would."""
    missing = [
        label
        for label, named in (
            ("no model is chosen", broadcast.models),
            ("no channel", broadcast.channels),
        )
        if not named
    ]
    if not broadcast.enabled or not missing:
        return ""
    return f"{em.WARNING} The switch is on but {' and '.join(missing)}, so nothing is posted."


def forecast_broadcast_status(
    broadcast: ForecastBroadcast, namespace: str, *, notice: str = "", refusal: str = ""
) -> Paginator:
    """``/broadcast``: the switch, and what it would post and where."""
    state = f"{em.CONFIRM} <b>ON</b>" if broadcast.enabled else f"{em.CANCEL} <b>OFF</b>"
    sections: list[Section] = [
        TextSection(
            [
                f"Broadcast is {state}",
                "Forecasts of the chosen models are posted to the public channels"
                if broadcast.enabled
                else "No forecast is posted to the public channels",
            ]
        ),
        TextSection(
            [f"· <code>{escaped(name)}</code>" for name in broadcast.models]
            or ["None — see <code>/broadcast_models</code>"],
            heading=f"<b>Models</b> ({len(broadcast.models)})",
        ),
        TextSection(
            [f"· <code>{escaped(channel)}</code>" for channel in broadcast.channels]
            or ["None — see <code>/broadcast_channels</code>"],
            heading=f"<b>Channels</b> ({len(broadcast.channels)})",
        ),
    ]
    caveat = _broadcast_warning(broadcast)
    footer = "\n".join(
        line
        for line in (
            caveat,
            "<code>/broadcast on</code> · <code>/broadcast off</code>",
            BROADCAST_TIMING if notice else "",
        )
        if line
    )
    return Paginator(
        _broadcast_headline("Forecast broadcast", namespace, notice=notice, refusal=refusal),
        sections,
        footer=footer,
    )


def broadcast_models(
    broadcast: ForecastBroadcast,
    known: list[str],
    namespace: str,
    *,
    notice: str = "",
    refusal: str = "",
) -> Paginator:
    """``/broadcast_models``: which models are posted, and which could be."""
    chosen = {name.lower() for name in broadcast.models}
    mounted = {name.lower() for name in known}
    posted = [
        f"· <code>{escaped(name)}</code>"
        + ("" if name.lower() in mounted else " — not mounted or running")
        + f"\n   <code>/broadcast_models remove {escaped(name)}</code>"
        for name in broadcast.models
    ]
    waiting = [
        f"· <code>/broadcast_models add {escaped(name)}</code>"
        for name in known
        if name.lower() not in chosen
    ]
    sections: list[Section] = [
        TextSection(posted or ["None"], heading=f"<b>Broadcast</b> ({len(broadcast.models)})"),
        TextSection(waiting or ["None left"], heading="<b>Private only</b>"),
    ]
    footer = "\n".join(
        line
        for line in (
            "<code>/broadcast_models add all</code> · <code>/broadcast_models remove all</code>",
            ""
            if broadcast.enabled
            else f"{em.WARNING} Broadcast is OFF — <code>/broadcast on</code>",
            BROADCAST_TIMING if notice else "",
        )
        if line
    )
    return Paginator(
        _broadcast_headline("Broadcast models", namespace, notice=notice, refusal=refusal),
        sections,
        footer=footer,
    )


def broadcast_channels(
    broadcast: ForecastBroadcast, namespace: str, *, notice: str = "", refusal: str = ""
) -> Paginator:
    """``/broadcast_channels``: where the broadcast goes, and how to change it."""
    sections: list[Section] = [
        TextSection(
            [
                f"· <code>{escaped(channel)}</code>\n   "
                f"<code>/broadcast_channels remove {escaped(channel)}</code>"
                for channel in broadcast.channels
            ]
            or ["None"],
            heading=f"<b>Channels</b> ({len(broadcast.channels)})",
        )
    ]
    footer = "\n".join(
        line
        for line in (
            "<code>/broadcast_channels add CHAT_ID</code> — or <code>CHAT_ID_TOPIC_ID</code>, "
            "<code>@channel</code>",
            "The forecast bot must be able to post there.",
            ""
            if broadcast.enabled
            else f"{em.WARNING} Broadcast is OFF — <code>/broadcast on</code>",
            BROADCAST_TIMING if notice else "",
        )
        if line
    )
    return Paginator(
        _broadcast_headline("Broadcast channels", namespace, notice=notice, refusal=refusal),
        sections,
        footer=footer,
    )


def usage(
    command: str,
    choices: list[str],
    *,
    include_all: bool = True,
    runner_answered: bool = True,
    refusal: str = "",
) -> Paginator:
    """What to type, with the values this book actually has.

    *refusal* is why the last attempt was turned down, said above the list.
    When the runner did not answer, the strategy names are missing from the
    list rather than wrong — so the caveat is printed instead of letting the
    operator read "these are your options" off an incomplete list.
    """
    options = (["all"] if include_all else []) + choices
    caveat = (
        ""
        if runner_answered
        else f"{em.WARNING} The runner is not answering, so strategy names"
        " are missing from this list."
    )
    headline = "Name what to act on:"
    return Paginator(
        f"{refusal}\n\n{headline}" if refusal else headline,
        [TextSection([f"· <code>/{command} {escaped(option)}</code>" for option in options])],
        footer=caveat,
    )
