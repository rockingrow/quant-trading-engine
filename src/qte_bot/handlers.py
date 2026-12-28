"""Every command handler, behind one operator gate.

Each one is the same three lines of work — ask the engine, render, send — with
the rendering in :mod:`qte_bot.presenters` and the asking in
:mod:`qte_bot.engine_client`. What is left here is the part that is genuinely
about Telegram: parsing an argument, turning a page, and the confirmation step
that stands in front of anything that closes or stops a trade.

Every reply that lists something is sent as ``page_store.publish(...)``, so it is
paged the same way whatever the command.

Callback data, and its 64-byte budget:

* ``pg:{token}:{page}`` — turn the page of a listing
* ``closed:{offset}`` — page the closed-cycle table, asked of Postgres again
* ``flat:ok:a`` / ``flat:ok:s:{SYMBOL}`` / ``flat:ok:t:{STRATEGY}`` — confirmed
  FLAT, carrying the scope rather than an index into something remembered
  server-side: a button pressed ten minutes later must still act on exactly
  what the message it is attached to says it will.
* ``flat:no`` — cancel
* ``ent:list``, ``ent:{ask|block|flat|allow}:{name token}`` — new positions of one
  strategy; ``wknd:{block|flat|allow|no}`` — weekend mode
* ``fc:list``, ``fc:model:{token}``, ``fc:run:{token}:{token}`` — the two steps of
  ``/forecast``; a token is ``all`` or :func:`qte_bot.presenters.name_token`

``/broadcast``, ``/broadcast_models`` and ``/broadcast_channels`` carry no
callback: each is ``VERB ARGUMENT`` typed out, and answers with the setting as it
stands after the change.

The scope words are deliberately the same three everywhere: ``all``, a symbol,
or a strategy. A name that is neither is refused with the list of what this
book actually has, which is also what a bare ``/flat`` prints.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from aiogram import F, Router
from aiogram.exceptions import TelegramAPIError, TelegramBadRequest
from aiogram.filters import Command, CommandObject
from aiogram.types import (
    BufferedInputFile,
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    InputMediaPhoto,
    Message,
)

from qte_bot import presenters
from qte_bot.access import IsOperator
from qte_bot.commands import HELP
from qte_bot.engine_client import EngineClient
from qte_bot.pagination import CALLBACK_PREFIX, PageStore, page_keyboard
from qte_shared import emoji_constants as em
from qte_shared.entry_gate import EntryGate
from qte_shared.forecasts import SymbolForecast
from qte_shared.forecasts.broadcast import ForecastBroadcast, parse_channel
from qte_shared.logging_setup import get_logger

log = get_logger(__name__)

#: Most pictures Telegram takes in one album.
ALBUM_LIMIT = 10
#: What ``/forecast`` takes in place of a model, and the service with it.
EVERY_MODEL = presenters.EVERY_CHOICE

router = Router(name="qte-bot")
router.message.filter(IsOperator())
router.callback_query.filter(IsOperator())


async def _safe_edit(message: Message, text: str, reply_markup=None) -> None:
    """Edit a message, swallowing the "not modified" Telegram raises on a double tap."""
    try:
        await message.edit_text(text, reply_markup=reply_markup)
    except TelegramBadRequest as refusal:
        if "message is not modified" not in str(refusal).lower():
            raise


async def _pressed_message(call: CallbackQuery) -> Message | None:
    """Acknowledge a press, and the message to answer in.

    Acknowledged first: Telegram drops an answer that comes after a slow action.
    ``None`` when the message is too old to edit. Nothing may be done then, since
    its outcome could not be shown.
    """
    if isinstance(call.message, Message):
        await call.answer()
        return call.message
    await call.answer(STALE_BUTTON, show_alert=True)
    return None


#: Said when a button names something that is no longer on offer.
STALE_BUTTON = "This button is out of date — send the command again."


# ── Look ──────────────────────────────────────────────────────────────────


@router.message(Command("start"))
@router.message(Command("help"))
async def show_help(message: Message, engine: EngineClient) -> None:
    await message.answer(HELP.format(namespace=engine.namespace))


@router.message(Command("redis"))
async def show_redis(message: Message, engine: EngineClient, page_store: PageStore) -> None:
    windows = await engine.candle_windows()
    provider = await engine.history_provider()
    listing = presenters.redis_windows(windows, engine.namespace, provider)
    await message.answer(**page_store.publish(listing))


@router.message(Command("runner"))
async def show_runner(message: Message, engine: EngineClient, page_store: PageStore) -> None:
    status = await engine.runner_status()
    if status is None:
        await message.answer(presenters.NO_RUNNER.format(namespace=engine.namespace))
        return
    await message.answer(**page_store.publish(presenters.runner_status(status)))


@router.message(Command("strategies"))
async def show_strategies(message: Message, engine: EngineClient, page_store: PageStore) -> None:
    repositories = await engine.mounted_repositories()
    listing = presenters.strategy_bundles(repositories, engine.namespace)
    await message.answer(**page_store.publish(listing))


@router.message(Command("models"))
async def show_models(message: Message, engine: EngineClient, page_store: PageStore) -> None:
    repositories = await engine.mounted_forecasts()
    listing = presenters.forecast_bundles(repositories, engine.namespace)
    await message.answer(**page_store.publish(listing))


@router.message(Command("positions"))
async def show_positions(message: Message, engine: EngineClient, page_store: PageStore) -> None:
    positions = await engine.open_positions()
    listing = presenters.open_positions(positions, engine.namespace)
    await message.answer(**page_store.publish(listing))


@router.message(Command("closed"))
async def show_closed(message: Message, engine: EngineClient) -> None:
    await message.answer(**await _closed_page(engine, offset=0))


@router.callback_query(F.data.startswith("closed:"))
async def page_closed(call: CallbackQuery, engine: EngineClient) -> None:
    try:
        offset = int(call.data.split(":", 1)[1])
    except (IndexError, ValueError):
        await call.answer()
        return
    rendered = await _closed_page(engine, offset=max(0, offset))
    if isinstance(call.message, Message):
        await _safe_edit(call.message, **rendered)
    await call.answer()


async def _closed_page(engine: EngineClient, *, offset: int) -> dict[str, Any]:
    per_page = presenters.CLOSED_PER_PAGE
    # A button sent by an earlier build may carry an offset between two pages.
    number = offset // per_page
    cycles, total = await engine.closed_cycles(limit=per_page, offset=number * per_page)
    page_count = max(1, -(-total // per_page))
    listing = presenters.closed_cycles(
        cycles, engine.namespace, number=number, page_count=page_count, closed_total=total
    )
    return {
        "text": listing.render_whole(),
        "reply_markup": page_keyboard(
            number, page_count, lambda target: f"closed:{target * per_page}"
        ),
    }


@router.callback_query(F.data.startswith(f"{CALLBACK_PREFIX}:"))
async def turn_page(callback: CallbackQuery, page_store: PageStore) -> None:
    rendered = page_store.turn(callback.data or "")
    if rendered is None:
        await callback.answer("This list has expired — send the command again.", show_alert=True)
        return
    if isinstance(callback.message, Message):
        await _safe_edit(callback.message, **rendered)
    await callback.answer()


@router.message(Command("mapping"))
async def show_mapping(message: Message, engine: EngineClient, page_store: PageStore) -> None:
    mapping = await engine.strategy_mapping()
    listing = presenters.strategy_mapping(mapping, engine.namespace)
    await message.answer(**page_store.publish(listing))


@router.message(Command("provider"))
async def show_providers(message: Message, engine: EngineClient, page_store: PageStore) -> None:
    listing = presenters.data_providers(engine.provider_plans(), engine.namespace)
    await message.answer(**page_store.publish(listing))


# ── Act: the drill ────────────────────────────────────────────────────────


def _matching_strategy(argument: str, names: list[str]) -> str | None:
    """One mounted strategy by name, case-insensitively; ``None`` when none matches.

    The drill is addressed by strategy and never by symbol, unlike the three
    scope words elsewhere in this module: a demo fires one open cycle *per
    strategy*, and a symbol two strategies share would fire two.
    """
    wanted = argument.strip()
    return next((name for name in names if name.lower() == wanted.lower()), None)


@router.message(Command("demo"))
async def fire_demo(
    message: Message, command: CommandObject, engine: EngineClient, page_store: PageStore
) -> None:
    """Fire the demo drill, and report it in the message that announced it.

    The strategy names come from the mount and not from the runner, because the
    drill loads the strategies off disk itself: a runner that is down, or still
    holding the build it imported before the last deploy, would answer a
    different list from the one this command can actually fire.
    """
    names = await engine.mounted_strategy_names()
    argument = (command.args or "").strip()
    if not argument:
        await message.answer(**page_store.publish(presenters.usage("demo", names)))
        return

    wanted: str | None = None
    if argument.lower() != "all":
        wanted = _matching_strategy(argument, names)
        if wanted is None:
            refusal = f"<code>{presenters.problem(argument)}</code> is not a strategy in the mount."
            await message.answer(
                **page_store.publish(presenters.usage("demo", names, refusal=refusal))
            )
            return

    # Two /demo in the same second both pass this check; the lock behind
    # fire_demo_signals still runs them one after the other, so the worst case
    # is a second report rather than two drills driving the same strategies at
    # once.
    if engine.demo_running:
        await message.answer(presenters.DEMO_RUNNING.format(namespace=engine.namespace))
        return

    target = (
        "every mounted strategy" if wanted is None else f"<code>{presenters.escaped(wanted)}</code>"
    )
    log.warning("Operator %s asked for a demo signal on %s", message.from_user.id, wanted or "all")
    announced = await message.answer(presenters.demo_started(target, engine.namespace))
    try:
        deliveries, failures = await engine.fire_demo_signals(wanted)
    except Exception as failure:
        # A drill that cannot even start is the configuration it was run to
        # check, so the reason goes into the chat rather than only the log.
        log.exception("The demo drill could not run")
        await _safe_edit(
            announced,
            f"⚠️ The drill could not run: <code>{presenters.problem(failure)}</code>",
        )
        return
    # The report replaces the message that announced the drill.
    report = presenters.demo_result(deliveries, failures, engine.namespace, target)
    await _safe_edit(announced, **page_store.publish(report))


# ── Act: a forecast by hand ───────────────────────────────────────────────


def _forecast_request(
    argument: str,
) -> tuple[str, str, str | None, dict[str, str]]:
    """``MODEL SYMBOL [TIMEFRAME] [name=value …]``, in any order around the pairs.

    Either of the first two may be ``all``.
    """
    words: list[str] = []
    params: dict[str, str] = {}
    for word in argument.split():
        label, separator, supplied = word.partition("=")
        if not separator:
            words.append(word)
        elif label in params:
            raise ValueError(f"{label} is given twice")
        else:
            params[label] = supplied
    if len(words) < 2:
        raise ValueError("name a symbol after the model, or all")
    if len(words) > 3:
        raise ValueError(f"unexpected {words[3]}; a parameter is written name=value")
    return words[0], words[1], words[2] if len(words) > 2 else None, params


@router.message(Command("forecast"))
async def run_forecast(
    message: Message, command: CommandObject, engine: EngineClient, page_store: PageStore
) -> None:
    """Run a forecast model now, or offer the choices a request left open.

    Everything about a model comes from the service: its name, its symbols and
    the parameters it takes. The scheduled runs are not touched by this one.
    """
    models = await engine.forecast_models()
    if models is None:
        await message.answer(presenters.NO_FORECAST.format(namespace=engine.namespace))
        return

    argument = (command.args or "").strip()
    if not argument:
        menu = presenters.forecast_model_menu(models, engine.namespace)
        await message.answer(**page_store.publish(menu))
        return
    requested = argument.split()[0]
    chosen = [
        entry
        for entry in models
        if requested.lower() in (EVERY_MODEL, str(entry.get("name")).lower())
    ]
    if not chosen:
        refusal = f"<code>{presenters.problem(requested)}</code> is not a running model."
        menu = presenters.forecast_model_menu(models, engine.namespace, refusal=refusal)
        await message.answer(**page_store.publish(menu))
        return
    is_every_model = requested.lower() == EVERY_MODEL

    async def show_symbols(refusal: str = "") -> None:
        menu = presenters.forecast_symbol_menu(
            chosen, engine.namespace, every_model=is_every_model, refusal=refusal
        )
        await message.answer(**page_store.publish(menu))

    if argument == requested:
        await show_symbols()
        return
    try:
        _, wanted_symbol, timeframe, params = _forecast_request(argument)
    except ValueError as refusal:
        await show_symbols(presenters.problem(refusal))
        return

    symbols = (
        presenters.forecast_symbols(chosen)
        if wanted_symbol.lower() == "all"
        else [wanted_symbol.upper()]
    )
    if not symbols:
        await show_symbols("No forecast symbols are enabled for this selection.")
        return
    model_name = EVERY_MODEL if is_every_model else str(chosen[0]["name"])
    announced = await message.answer(_running_forecast(model_name))
    answered = await _report_forecasts(
        announced, engine, page_store, model_name, symbols, timeframe=timeframe, params=params
    )
    await _send_pictures(message, answered)


def _forecast_title(model_name: str) -> str:
    return "Every model" if model_name == EVERY_MODEL else model_name


def _running_forecast(model_name: str) -> str:
    return f"Running <code>{presenters.escaped(_forecast_title(model_name))}</code>…"


@router.callback_query(F.data.startswith("fc:"))
async def choose_forecast(call: CallbackQuery, engine: EngineClient, page_store: PageStore) -> None:
    """The buttons of ``/forecast``: a model, then a symbol, then the run.

    The models are asked for again on each press, so a button left from before a
    restart of the service runs what it says or nothing.
    """
    message = await _pressed_message(call)
    if message is None:
        return
    models = await engine.forecast_models()
    if models is None:
        await _safe_edit(message, presenters.NO_FORECAST.format(namespace=engine.namespace))
        return
    _, step, *tokens = (call.data or "").split(":")
    if step == "list":
        menu = presenters.forecast_model_menu(models, engine.namespace)
        await _safe_edit(message, **page_store.publish(menu))
        return
    model_token = tokens[0] if tokens else ""
    is_every_model = model_token == EVERY_MODEL
    chosen = [
        entry
        for entry in models
        if is_every_model or presenters.name_token(str(entry["name"])) == model_token
    ]
    if not chosen:
        await _safe_edit(message, STALE_BUTTON)
        return
    if step == "model":
        menu = presenters.forecast_symbol_menu(chosen, engine.namespace, every_model=is_every_model)
        await _safe_edit(message, **page_store.publish(menu))
        return
    symbol_token = tokens[1] if len(tokens) > 1 else ""
    symbols = [
        symbol
        for symbol in presenters.forecast_symbols(chosen)
        if symbol_token in (presenters.EVERY_CHOICE, presenters.name_token(symbol))
    ]
    if step != "run" or not symbols:
        await _safe_edit(message, STALE_BUTTON)
        return
    model_name = EVERY_MODEL if is_every_model else str(chosen[0]["name"])
    await _safe_edit(message, _running_forecast(model_name))
    answered = await _report_forecasts(message, engine, page_store, model_name, symbols)
    await _send_pictures(message, answered)


async def _report_forecasts(
    announced: Message,
    engine: EngineClient,
    page_store: PageStore,
    model_name: str,
    symbols: list[str],
    *,
    timeframe: str | None = None,
    params: dict[str, str] | None = None,
) -> list[SymbolForecast]:
    """Run the selection, and put the answers where *announced* said it was running."""
    answered: list[SymbolForecast] = []
    problems: list[str] = []
    for symbol in symbols:
        answer = await engine.run_forecast(model_name, symbol, timeframe, params or {})
        if isinstance(answer, SymbolForecast):
            answered.append(answer)
            continue
        reason = "no answer in time" if answer is None else answer
        problems.append(
            f"· {presenters.escaped(symbol)}: <code>{presenters.problem(reason)}</code>"
        )
        if answer is None:
            # A silent service stays silent: asking for each remaining symbol
            # would only add one timeout after another.
            break
    report = presenters.forecast_results(
        _forecast_title(model_name),
        [result for forecast in answered for result in forecast.results],
        problems,
        engine.namespace,
    )
    await _safe_edit(announced, **page_store.publish(report))
    return answered


async def _send_pictures(message: Message, forecasts: list[SymbolForecast]) -> None:
    """The picture of each symbol after the text, in as few messages as Telegram allows."""
    pictures = [
        InputMediaPhoto(
            media=BufferedInputFile(forecast.image_png, "chart.png"),
            caption=presenters.escaped(forecast.symbol),
        )
        for forecast in forecasts
        if forecast.image_png is not None
    ]
    for begins in range(0, len(pictures), ALBUM_LIMIT):
        album = pictures[begins : begins + ALBUM_LIMIT]
        if len(album) > 1:
            try:
                received = await message.answer_media_group(album)
            except TelegramBadRequest:
                # A definite rejection lets us isolate an invalid photo below.
                log.warning("Forecast album rejected, trying its photos separately")
            except TelegramAPIError as refusal:
                log.error("Forecast album delivery uncertain: %s", refusal)
                continue
            else:
                if len(received) != len(album):
                    log.error("Incomplete forecast album receipt, skipping duplicate upload")
                continue
        for picture in album:
            try:
                await message.answer_photo(picture.media, caption=picture.caption)
            except TelegramAPIError as refusal:
                log.error("Could not send forecast chart for %s: %s", picture.caption, refusal)


# ── Act: the forecast broadcast ───────────────────────────────────────────


def _coded(value: Any) -> str:
    """*value* as an operator's own words, escaped, cut and in a code span."""
    return f"<code>{presenters.problem(value)}</code>"


_ADD_OR_REMOVE = "is not <code>add</code> or <code>remove</code>."


def _verb_and_name(argument: str) -> tuple[str, str]:
    """``add NAME`` as ``("add", "NAME")``; the verb alone as ``("remove", "")``."""
    verb, _, name = argument.strip().partition(" ")
    return verb.lower(), name.strip()


@router.message(Command("broadcast"))
async def switch_broadcast(
    message: Message, command: CommandObject, engine: EngineClient, page_store: PageStore
) -> None:
    """Show the public forecast feed, or switch it ``on`` or ``off``.

    The master switch only: the models and the channels it acts on are kept when
    it goes off, so turning it back on needs nothing re-entered.
    """
    argument = (command.args or "").strip().lower()
    refusal = ""
    notice = ""
    if argument in ("on", "off"):
        log.warning(
            "Operator %s switched the forecast broadcast %s", message.from_user.id, argument
        )
        broadcast, changed = await engine.change_forecast_broadcast(
            lambda stored: stored.switch(enabled=argument == "on")
        )
        if broadcast is None:
            await message.answer(presenters.NO_BROADCAST_SETTING)
            return
        verdict = "ON" if argument == "on" else "OFF"
        notice = (
            f"{em.CONFIRM} Broadcast is now {verdict}."
            if changed
            else f"Broadcast was already {verdict}."
        )
    else:
        broadcast = await engine.read_forecast_broadcast()
        if broadcast is None:
            await message.answer(presenters.NO_BROADCAST_SETTING)
            return
        if argument:
            refusal = f"{_coded(argument)} is not <code>on</code> or <code>off</code>."
    listing = presenters.forecast_broadcast_status(
        broadcast, engine.namespace, notice=notice, refusal=refusal
    )
    await message.answer(**page_store.publish(listing))


@router.message(Command("broadcast_models"))
async def choose_broadcast_models(
    message: Message, command: CommandObject, engine: EngineClient, page_store: PageStore
) -> None:
    """Which models are posted to the public channels: ``add``, ``remove``, or ``all``.

    A model is added by a name the mount or the service knows, so a typo cannot
    put a name on a public list that nothing would ever match. Removing takes any
    name already on the list, a model that has since been unmounted included.
    """
    broadcast = await engine.read_forecast_broadcast()
    if broadcast is None:
        await message.answer(presenters.NO_BROADCAST_SETTING)
        return
    known = await engine.forecast_model_names()
    verb, name = _verb_and_name(command.args or "")
    refusal = ""
    notice = ""
    change: Callable[[ForecastBroadcast], bool] | None = None
    if verb and verb not in ("add", "remove"):
        refusal = f"{_coded(verb)} {_ADD_OR_REMOVE}"
    elif verb and not name:
        refusal = f"Name a model after <code>{verb}</code>, or <code>all</code>."
    elif verb == "add":
        if name.lower() == EVERY_MODEL:
            wanted = known
            if not wanted:
                refusal = "No model is mounted or running."
        else:
            wanted = [model for model in known if model.lower() == name.lower()]
            if not wanted:
                refusal = f"{_coded(name)} is not a model in the mount."
        if wanted and not refusal:
            names = list(wanted)

            def change(stored: ForecastBroadcast) -> bool:
                return any([stored.add_model(model) for model in names])

            listed = ", ".join(_coded(model) for model in names)
            notice = f"{em.CONFIRM} Broadcasting {listed}."
    elif verb == "remove":
        if name.lower() == EVERY_MODEL:
            change = ForecastBroadcast.clear_models
            notice = f"{em.CONFIRM} No model is broadcast now."
        elif not any(stored.lower() == name.lower() for stored in broadcast.models):
            refusal = f"{_coded(name)} is not being broadcast."
        else:

            def change(stored: ForecastBroadcast) -> bool:
                return stored.remove_model(name)

            notice = f"{em.CONFIRM} {_coded(name)} stays private."
    if change is not None:
        log.warning(
            "Operator %s changed the broadcast models: %s %r",
            message.from_user.id,
            verb,
            name[:80],
        )
        updated, changed = await engine.change_forecast_broadcast(change)
        if updated is None:
            await message.answer(presenters.NO_BROADCAST_SETTING)
            return
        broadcast = updated
        if not changed:
            notice = "Nothing changed — it was already so."
    listing = presenters.broadcast_models(
        broadcast, known, engine.namespace, notice=notice, refusal=refusal
    )
    await message.answer(**page_store.publish(listing))


@router.message(Command("broadcast_channels"))
async def choose_broadcast_channels(
    message: Message, command: CommandObject, engine: EngineClient, page_store: PageStore
) -> None:
    """Where the public forecasts are posted: ``add`` or ``remove`` a chat.

    A chat is written as the other chat lists write it — ``-100…``, ``@channel`` or
    ``-100…_TOPIC`` — and exactly one at a time: this list is a public audience, so
    what it takes is read back rather than guessed at.
    """
    broadcast = await engine.read_forecast_broadcast()
    if broadcast is None:
        await message.answer(presenters.NO_BROADCAST_SETTING)
        return
    verb, name = _verb_and_name(command.args or "")
    refusal = ""
    notice = ""
    change: Callable[[ForecastBroadcast], bool] | None = None
    target = parse_channel(name) if name else None
    if verb and verb not in ("add", "remove"):
        refusal = f"{_coded(verb)} {_ADD_OR_REMOVE}"
    elif verb and target is None:
        refusal = (
            f"{_coded(name)} is not one chat: write "
            "<code>-100…</code>, <code>@channel</code> or <code>-100…_TOPIC</code>."
            if name
            else f"Name a chat after <code>{verb}</code>."
        )
    elif verb == "add" and target is not None:
        chosen = target

        def change(stored: ForecastBroadcast) -> bool:
            return stored.add_channel(chosen)

        notice = f"{em.CONFIRM} Posting to {_coded(target.stored_key)}."
    elif verb == "remove" and target is not None:
        chosen = target
        if target.stored_key not in broadcast.channels:
            refusal = f"{_coded(name)} is not a broadcast channel."
        else:

            def change(stored: ForecastBroadcast) -> bool:
                return stored.remove_channel(chosen)

            notice = f"{em.CONFIRM} No longer posting to {_coded(target.stored_key)}."
    if change is not None:
        log.warning(
            "Operator %s changed the broadcast channels: %s %r",
            message.from_user.id,
            verb,
            name[:80],
        )
        updated, changed = await engine.change_forecast_broadcast(change)
        if updated is None:
            await message.answer(presenters.NO_BROADCAST_SETTING)
            return
        broadcast = updated
        if not changed:
            notice = "Nothing changed — it was already so."
    listing = presenters.broadcast_channels(
        broadcast, engine.namespace, notice=notice, refusal=refusal
    )
    await message.answer(**page_store.publish(listing))


# ── Scope parsing ─────────────────────────────────────────────────────────


async def _known_names(engine: EngineClient) -> tuple[list[str], list[str], bool]:
    """The symbols and strategies this book has, and whether the runner answered.

    Symbols come from the data-provider plan, which is the file an operator
    edits; strategies can only come from the running runner, since what is
    loaded is decided by a private repository this one cannot see. So when the
    runner is silent the strategy half of the list is empty — and a refusal has
    to say that, rather than claiming a perfectly good name does not exist.
    """
    symbols = engine.planned_symbols()
    status = await engine.runner_status()
    strategies = sorted(
        {
            str(row.get("strategy"))
            for row in (status or {}).get("strategies", [])
            if row.get("strategy")
        }
    )
    return symbols, strategies, status is not None


def _as_scope(argument: str, symbols: list[str], strategies: list[str]) -> dict[str, Any] | None:
    """``all``, a symbol or a strategy — or ``None`` when it is none of them."""
    wanted = argument.strip()
    if wanted.lower() == "all":
        return {"everything": True, "symbol": None, "strategy": None}
    if wanted.upper() in {name.upper() for name in symbols}:
        return {"everything": False, "symbol": wanted.upper(), "strategy": None}
    for name in strategies:
        if name.lower() == wanted.lower():
            return {"everything": False, "symbol": None, "strategy": name}
    return None


async def _resolve_scope(
    message: Message,
    command: CommandObject,
    engine: EngineClient,
    page_store: PageStore,
    *,
    verb: str,
) -> dict[str, Any] | None:
    """Parse the argument, or answer with what the operator could have typed."""
    symbols, strategies, runner_answered = await _known_names(engine)
    argument = (command.args or "").strip()
    scope = _as_scope(argument, symbols, strategies) if argument else None
    if scope is not None:
        return scope
    refusal = (
        f"<code>{presenters.problem(argument)}</code> is not a symbol or a strategy in this book."
        if argument
        else ""
    )
    listing = presenters.usage(
        verb, symbols + strategies, runner_answered=runner_answered, refusal=refusal
    )
    await message.answer(**page_store.publish(listing))
    return None


# ── Act: FLAT, behind a confirmation ──────────────────────────────────────


def _flat_keyboard(scope: dict[str, Any]) -> InlineKeyboardMarkup:
    if scope.get("everything"):
        encoded = "flat:ok:a"
    elif scope.get("symbol"):
        encoded = f"flat:ok:s:{scope['symbol']}"
    else:
        encoded = f"flat:ok:t:{scope['strategy']}"
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text=f"{em.CONFIRM} Close them", callback_data=encoded),
                InlineKeyboardButton(text=f"{em.CANCEL} Cancel", callback_data="flat:no"),
            ]
        ]
    )


def _scope_from_callback(encoded: str) -> dict[str, Any] | None:
    """Read back a scope a confirm button is carrying."""
    parts = encoded.split(":", 3)
    if len(parts) < 3:
        return None
    if parts[2] == "a":
        return {"everything": True, "symbol": None, "strategy": None}
    if len(parts) < 4 or not parts[3]:
        return None
    if parts[2] == "s":
        return {"everything": False, "symbol": parts[3].upper(), "strategy": None}
    if parts[2] == "t":
        return {"everything": False, "symbol": None, "strategy": parts[3]}
    return None


@router.message(Command("flat"))
async def ask_flat(
    message: Message, command: CommandObject, engine: EngineClient, page_store: PageStore
) -> None:
    scope = await _resolve_scope(message, command, engine, page_store, verb="flat")
    if scope is None:
        return
    positions = await engine.open_positions()
    matching = [row for row in positions if _matches(row, scope)]
    wider = await engine.wider_level_cycles()
    wider_count = None if wider is None else sum(_matches(row, scope) for row in wider)
    if not matching and wider_count == 0:
        await message.answer(f"Nothing is open on {presenters.scope_text(scope)}.")
        return
    await message.answer(
        presenters.flat_confirmation(scope, engine.namespace, len(matching), wider_count),
        reply_markup=_flat_keyboard(scope),
    )


def _matches(position: dict[str, Any], scope: dict[str, Any]) -> bool:
    if scope.get("everything"):
        return True
    if scope.get("symbol"):
        return str(position.get("symbol", "")).upper() == scope["symbol"]
    return position.get("strategy") == scope.get("strategy")


@router.callback_query(F.data == "flat:no")
async def cancel_flat(call: CallbackQuery) -> None:
    if isinstance(call.message, Message):
        await _safe_edit(call.message, "Cancelled — nothing was closed.")
    await call.answer()


@router.callback_query(F.data.startswith("flat:ok:"))
async def confirm_flat(call: CallbackQuery, engine: EngineClient, page_store: PageStore) -> None:
    scope = _scope_from_callback(call.data or "")
    if scope is None:
        await call.answer("Unreadable scope", show_alert=True)
        return
    log.warning("Operator %s asked for FLAT on %s", call.from_user.id, scope)
    reply = await engine.flat(
        everything=bool(scope.get("everything")),
        symbol=scope.get("symbol"),
        strategy=scope.get("strategy"),
    )
    if isinstance(call.message, Message):
        if reply is None:
            await _safe_edit(call.message, presenters.NO_RUNNER.format(namespace=engine.namespace))
        else:
            await _safe_edit(
                call.message, **page_store.publish(presenters.flat_result(reply, scope))
            )
    await call.answer()


# ── Act: the bar gate ─────────────────────────────────────────────────────


@router.message(Command("prevent"))
async def prevent_bars(
    message: Message, command: CommandObject, engine: EngineClient, page_store: PageStore
) -> None:
    await _change_gate(message, command, engine, page_store, blocking=True, verb="prevent")


@router.message(Command("allow"))
async def allow_bars(
    message: Message, command: CommandObject, engine: EngineClient, page_store: PageStore
) -> None:
    await _change_gate(message, command, engine, page_store, blocking=False, verb="allow")


async def _change_gate(
    message: Message,
    command: CommandObject,
    engine: EngineClient,
    page_store: PageStore,
    *,
    blocking: bool,
    verb: str,
) -> None:
    scope = await _resolve_scope(message, command, engine, page_store, verb=verb)
    if scope is None:
        return
    log.warning("Operator %s asked to %s deciding on %s", message.from_user.id, verb, scope)
    gate, announced = await engine.change_gate(
        blocking=blocking,
        everything=bool(scope.get("everything")),
        symbol=scope.get("symbol"),
        strategy=scope.get("strategy"),
    )
    if gate is None:
        await message.answer(
            f"{em.WARNING} Could not store the change in Redis, so nothing was changed — "
            "a pause that "
            "is not stored would be lost by the next restart."
        )
        return
    listing = presenters.gate_result(
        gate.to_payload(),
        blocking=blocking,
        announced=announced,
        namespace=engine.namespace,
    )
    await message.answer(**page_store.publish(listing))


# ── Act: no new positions ─────────────────────────────────────────────────


async def _entry_menu(engine: EngineClient, page_store: PageStore, refusal: str = "") -> dict:
    gate = await engine.read_entry_gate()
    if gate is None:
        return {"text": presenters.NO_ENTRY_GATE}
    names, runner_answered = await engine.strategy_names()
    menu = presenters.entry_menu(
        names, gate, engine.namespace, runner_answered=runner_answered, refusal=refusal
    )
    return page_store.publish(menu)


async def _entry_question(engine: EngineClient, page_store: PageStore, strategy: str) -> dict:
    gate = await engine.read_entry_gate()
    if gate is None:
        return {"text": presenters.NO_ENTRY_GATE}
    positions = await engine.open_positions()
    open_count = sum(position.get("strategy") == strategy for position in positions)
    return page_store.publish(
        presenters.entry_question(strategy, gate, engine.namespace, open_count)
    )


async def _entry_names(engine: EngineClient) -> list[str]:
    """Every strategy ``/entries`` offers, one that is blocked but gone included."""
    names, _ = await engine.strategy_names()
    gate = await engine.read_entry_gate()
    return sorted({*names, *(gate.strategies if gate else ())})


@router.message(Command("entries"))
async def ask_entries(
    message: Message, command: CommandObject, engine: EngineClient, page_store: PageStore
) -> None:
    """Pick a strategy and stop, or resume, its new positions."""
    argument = (command.args or "").strip()
    if not argument:
        await message.answer(**await _entry_menu(engine, page_store))
        return
    strategy = _matching_strategy(argument, await _entry_names(engine))
    if strategy is None:
        refusal = f"{_coded(argument)} is not a strategy in this book."
        await message.answer(**await _entry_menu(engine, page_store, refusal))
        return
    await message.answer(**await _entry_question(engine, page_store, strategy))


@router.callback_query(F.data.startswith("ent:"))
async def choose_entries(call: CallbackQuery, engine: EngineClient, page_store: PageStore) -> None:
    message = await _pressed_message(call)
    if message is None:
        return
    _, step, *tokens = (call.data or "").split(":")
    if step == "list":
        await _safe_edit(message, **await _entry_menu(engine, page_store))
        return
    names = await _entry_names(engine)
    strategy = next((name for name in names if [presenters.name_token(name)] == tokens), None)
    if strategy is None:
        await _safe_edit(message, STALE_BUTTON)
    elif step == "ask":
        await _safe_edit(message, **await _entry_question(engine, page_store, strategy))
    elif step in ("block", "flat", "allow"):
        await _switch_entries(call, message, engine, page_store, step, strategy)


@router.message(Command("weekend"))
async def ask_weekend(message: Message, engine: EngineClient, page_store: PageStore) -> None:
    """Show weekend mode, and offer to switch it."""
    gate = await engine.read_entry_gate()
    if gate is None:
        await message.answer(presenters.NO_ENTRY_GATE)
        return
    open_count = len(await engine.open_positions())
    question = presenters.weekend_question(gate, engine.namespace, open_count)
    await message.answer(**page_store.publish(question))


@router.callback_query(F.data.startswith("wknd:"))
async def choose_weekend(call: CallbackQuery, engine: EngineClient, page_store: PageStore) -> None:
    message = await _pressed_message(call)
    if message is None:
        return
    step = (call.data or "").split(":")[1]
    if step == "no":
        await _safe_edit(message, "Cancelled — nothing was changed.")
    elif step in ("block", "flat", "allow"):
        await _switch_entries(call, message, engine, page_store, step, None)


async def _switch_entries(
    call: CallbackQuery,
    message: Message,
    engine: EngineClient,
    page_store: PageStore,
    step: str,
    strategy: str | None,
) -> None:
    """Store the change for *strategy*, or weekend mode for ``None``, then go flat if asked.

    The block comes first, and the FLAT is sent only once the running runner has
    confirmed it: closing a position its strategy may reopen on the next bar is
    not what was asked for.
    """
    blocked = step != "allow"
    log.warning(
        "Operator %s chose %s for new positions on %s",
        call.from_user.id,
        step,
        strategy or "every strategy (weekend mode)",
    )

    def change(gate: EntryGate) -> bool:
        if strategy is None:
            return gate.switch_weekend(enabled=blocked)
        return gate.switch_strategy(strategy, blocked=blocked)

    gate, announced = await engine.change_entry_gate(change)
    if gate is None:
        await _safe_edit(message, presenters.NO_ENTRY_GATE)
        return
    outcome = presenters.entry_gate_result(
        gate,
        engine.namespace,
        strategy=strategy,
        blocked=blocked,
        announced=announced,
        flat_asked=step == "flat",
    )
    try:
        await _safe_edit(message, **page_store.publish(outcome))
    except TelegramAPIError as refusal:
        # A progress note that did not arrive must not cost the operator the FLAT.
        log.error("Could not show the outcome of an entry block: %s", refusal)
    if step != "flat" or not announced:
        return
    scope = {"everything": strategy is None, "symbol": None, "strategy": strategy}
    reply = await engine.flat(everything=strategy is None, strategy=strategy)
    if reply is None:
        # The runner may still be closing them, so this must not read as a refusal.
        await message.answer(presenters.FLAT_UNCONFIRMED)
        return
    await message.answer(**page_store.publish(presenters.flat_result(reply, scope)))


# ── Act: the warm-up windows ──────────────────────────────────────────────


@router.message(Command("warmup"))
async def request_warmup(
    message: Message, command: CommandObject, engine: EngineClient, page_store: PageStore
) -> None:
    symbols = await _resolve_symbols(message, command, engine, page_store, verb="warmup")
    if symbols is _REFUSED:
        return
    reply = await engine.warmup(symbols)
    if reply is None:
        await message.answer(presenters.NO_INGESTION.format(namespace=engine.namespace))
        return
    await message.answer(**page_store.publish(presenters.warmup_result(reply, engine.namespace)))


@router.message(Command("flush"))
async def request_flush(
    message: Message, command: CommandObject, engine: EngineClient, page_store: PageStore
) -> None:
    symbols = await _resolve_symbols(message, command, engine, page_store, verb="flush")
    if symbols is _REFUSED:
        return
    reply = await engine.flush(symbols)
    if reply is None:
        await message.answer(presenters.NO_INGESTION.format(namespace=engine.namespace))
        return
    await message.answer(**page_store.publish(presenters.flush_result(reply, engine.namespace)))


#: Sentinel for "the argument was refused and the operator has been told", kept
#: distinct from ``None``, which these two commands use for "every symbol".
_REFUSED: Any = object()


async def _resolve_symbols(
    message: Message,
    command: CommandObject,
    engine: EngineClient,
    page_store: PageStore,
    *,
    verb: str,
) -> list[str] | None | Any:
    """``all`` → ``None`` (every planned symbol), a name → ``[name]``.

    Only symbols here, never strategies: both commands act on a vendor's
    series, and a strategy is not one — two strategies can share a symbol, so
    "flush this strategy" has no meaning in Redis.
    """
    symbols = engine.planned_symbols()
    argument = (command.args or "").strip()
    if argument.lower() == "all":
        return None
    if argument.upper() in {name.upper() for name in symbols}:
        return [argument.upper()]
    refusal = (
        f"<code>{presenters.problem(argument)}</code> is not a symbol this book feeds."
        if argument
        else ""
    )
    await message.answer(**page_store.publish(presenters.usage(verb, symbols, refusal=refusal)))
    return _REFUSED
