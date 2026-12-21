"""The public forecast feed: the record, the service that obeys it, the bot that sets it.

Three halves pinned to each other. :class:`~qte_shared.forecasts.broadcast.ForecastBroadcast`
is the contract in Redis; ``qte-forecast`` reads it before each delivery; ``/broadcast``,
``/broadcast_models`` and ``/broadcast_channels`` write it. The service tests run a real
:class:`~qte_forecast.service.ForecastService` against a notifier that records who was
addressed, and the bot tests run the real handlers against a fake Redis.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest
from fakeredis.aioredis import FakeRedis
from nats.errors import NoRespondersError
from test_forecast_service import (
    HOUR,
    MONDAY,
    ClockedService,
    FakeNotifier,
    FakeSink,
    bar,
    drawn,
    model_class,
    store,
)

from qte_bot import handlers, presenters
from qte_bot.commands import COMMANDS, HELP
from qte_bot.engine_client import EngineClient
from qte_bot.pagination import PageStore
from qte_forecast.telegram import ForecastDelivery, ForecastNotifier
from qte_shared.cache import RedisState
from qte_shared.forecasts.broadcast import (
    FORECAST_BROADCAST_FLAG,
    ForecastBroadcast,
    parse_channel,
)
from qte_shared.notifications import ChatTarget

CHANNEL = "-1001111111111"


def public(*models: str, channels=(CHANNEL,), enabled=True) -> dict:
    return ForecastBroadcast(
        enabled=enabled, models=list(models), channels=list(channels)
    ).to_payload()


@pytest.fixture
def state() -> RedisState:
    redis_state = RedisState()
    redis_state._client = FakeRedis(decode_responses=True)
    return redis_state


# ── The record ────────────────────────────────────────────────────────────


def test_a_fresh_record_broadcasts_nothing():
    broadcast = ForecastBroadcast()
    assert not broadcast.enabled and not broadcast.allows("FVG")
    assert broadcast.targets == [] and not broadcast.is_ready


def test_a_model_is_allowed_only_while_the_switch_is_on_and_matched_without_case():
    broadcast = ForecastBroadcast(models=["FVG"], channels=[CHANNEL])
    assert not broadcast.allows("FVG")
    broadcast.switch(enabled=True)
    assert broadcast.allows("fvg") and broadcast.allows(" FVG ")
    assert not broadcast.allows("HEAD_AND_SHOULDERS")


def test_every_change_says_whether_it_changed_anything():
    broadcast = ForecastBroadcast()
    assert broadcast.switch(enabled=True) and not broadcast.switch(enabled=True)
    assert broadcast.add_model("FVG") and not broadcast.add_model("fvg")
    assert broadcast.remove_model("Fvg") and not broadcast.remove_model("FVG")
    target = ChatTarget(CHANNEL)
    assert broadcast.add_channel(target) and not broadcast.add_channel(target)
    assert broadcast.remove_channel(target) and not broadcast.remove_channel(target)
    assert not broadcast.clear_models()
    broadcast.add_model("FVG")
    assert broadcast.clear_models() and broadcast.models == []


def test_a_topic_is_kept_as_the_chat_lists_spell_it():
    broadcast = ForecastBroadcast(channels=[CHANNEL, "-1002173777783_924584"])
    assert [target.message_thread_id for target in broadcast.targets] == [None, 924584]


@pytest.mark.parametrize("entry", ["", "  ", "-", "-100,-200"])
def test_an_entry_that_is_not_exactly_one_chat_is_refused(entry):
    assert parse_channel(entry) is None


def test_a_handle_is_one_channel_whatever_its_case():
    broadcast = ForecastBroadcast()
    assert broadcast.add_channel(parse_channel("@MyFeed"))
    assert not broadcast.add_channel(parse_channel("@myfeed"))
    assert broadcast.channels == ["@myfeed"]


def test_a_stored_record_reads_back_as_it_was_written():
    written = ForecastBroadcast(enabled=True, models=["FVG", "HNS"], channels=[CHANNEL, "@news"])
    assert ForecastBroadcast.from_payload(written.to_payload()) == written


@pytest.mark.parametrize("stored", [None, "on", 7, [], {"enabled": "yes"}])
def test_a_record_that_makes_no_sense_reads_as_off(stored):
    broadcast = ForecastBroadcast.from_payload(stored)
    assert not broadcast.enabled and broadcast.models == [] and broadcast.channels == []


def test_what_cannot_be_read_is_dropped_and_the_rest_kept():
    broadcast = ForecastBroadcast.from_payload(
        {"enabled": True, "models": ["FVG", "", 5, "fvg"], "channels": [CHANNEL, "a,b", "-"]}
    )
    assert broadcast.models == ["FVG"] and broadcast.channels == [CHANNEL]


# ── The service ───────────────────────────────────────────────────────────


class AddressedNotifier(FakeNotifier):
    """Records which chats each delivery was addressed to."""

    can_send = True

    def __init__(self, *, broadcast_status: str = "confirmed", **members) -> None:
        super().__init__(**members)
        self.broadcast_status = broadcast_status
        self.broadcasts: list[tuple[list[str], list[str]]] = []

    async def send(self, forecasts, *, stopping=None, targets=None):
        if targets is None:
            return await super().send(forecasts, stopping=stopping)
        self.broadcasts.append(
            (
                [target.stored_key for target in targets],
                [result.model for forecast in forecasts for result in forecast.results],
            )
        )
        return ForecastDelivery(self.broadcast_status)


async def monday_service(state, setting, notifier=None, **members):
    """A weekly model on Monday's first close, with *setting* stored for the broadcast."""
    await store(state, MONDAY - HOUR)
    if setting is not None:
        await state.set_flag(FORECAST_BROADCAST_FLAG, setting)
    notifier = notifier or AddressedNotifier()
    return ClockedService(state, model_class(**members), notifier=notifier), notifier


async def test_nothing_is_broadcast_until_somebody_switches_it_on(state):
    service, notifier = await monday_service(state, None)
    await service.close_bar(bar(MONDAY))
    assert len(notifier.groups) == 1 and notifier.broadcasts == []


async def test_a_chosen_model_is_posted_to_every_public_channel_as_well(state):
    setting = public("FVG", channels=(CHANNEL, "-1002173777783_924584"))
    service, notifier = await monday_service(state, setting)
    await service.close_bar(bar(MONDAY))
    assert len(notifier.groups) == 1
    assert notifier.broadcasts == [([CHANNEL, "-1002173777783_924584"], ["FVG"])]


@pytest.mark.parametrize(
    "setting",
    [
        public("OTHER"),
        public(),
        public("FVG", enabled=False),
        public("FVG", channels=()),
        "garbled",
    ],
    ids=["model not named", "no model", "switched off", "no channel", "unreadable"],
)
async def test_every_missing_piece_keeps_the_forecast_private(state, setting):
    service, notifier = await monday_service(state, setting)
    await service.close_bar(bar(MONDAY))
    assert len(notifier.groups) == 1 and notifier.broadcasts == []


async def test_a_deployment_with_no_private_chat_can_still_broadcast(state):
    notifier = AddressedNotifier(active=False)
    service, notifier = await monday_service(state, public("FVG"), notifier)
    await service.close_bar(bar(MONDAY))
    assert notifier.broadcasts == [([CHANNEL], ["FVG"])]


async def test_a_deployment_without_a_bot_token_posts_nowhere(state):
    notifier = AddressedNotifier()
    notifier.can_send = False
    service, notifier = await monday_service(state, public("FVG"), notifier)
    await service.close_bar(bar(MONDAY))
    assert notifier.broadcasts == []


async def test_the_switch_is_read_again_for_every_message(state):
    service, notifier = await monday_service(
        state, public("FVG"), schedule={"trigger": "candle_close"}
    )
    await service.close_bar(bar(MONDAY))
    await state.set_flag(FORECAST_BROADCAST_FLAG, public("FVG", enabled=False))
    service.now = MONDAY + HOUR
    await service.close_bar(bar(MONDAY + HOUR))
    assert len(notifier.groups) == 2 and len(notifier.broadcasts) == 1


async def test_an_unreadable_setting_costs_the_forecast_nothing(state, monkeypatch):
    service, notifier = await monday_service(state, public("FVG"))

    async def refuse(name, default=None):
        if name == FORECAST_BROADCAST_FLAG:
            raise ConnectionError("redis is away")
        return None

    monkeypatch.setattr(state, "get_flag", refuse)
    await service.close_bar(bar(MONDAY))
    assert len(notifier.groups) == 1 and notifier.broadcasts == []


async def test_a_broadcast_that_raises_does_not_unsend_the_private_forecast(state):
    class Broken(AddressedNotifier):
        async def send(self, forecasts, *, stopping=None, targets=None):
            if targets is not None:
                raise RuntimeError("channel is gone")
            return await super().send(forecasts, stopping=stopping)

    service, notifier = await monday_service(state, public("FVG"), Broken())
    await service.close_bar(bar(MONDAY))
    assert len(notifier.groups) == 1
    assert await state.get_flag("forecast:answered:FVG:XAUUSD:H1") is not None


async def test_a_private_message_sent_again_is_not_posted_again_to_the_channels(state):
    """Telegram refused the private chat, so the next close runs it again."""
    notifier = AddressedNotifier(delivers=False)
    service, notifier = await monday_service(state, public("FVG"), notifier)
    await service.close_bar(bar(MONDAY))
    notifier.delivers = True
    for hours in (1, 2):
        service.now = MONDAY + hours * HOUR
        await service.close_bar(bar(service.now))
    assert len(notifier.groups) == 2
    assert len(notifier.broadcasts) == 1


async def test_a_broadcast_nothing_arrived_for_is_tried_again_with_the_next_run(state):
    notifier = AddressedNotifier(delivers=False, broadcast_status="failed")
    service, notifier = await monday_service(state, public("FVG"), notifier)
    await service.close_bar(bar(MONDAY))
    notifier.delivers = True
    notifier.broadcast_status = "confirmed"
    service.now = MONDAY + HOUR
    await service.close_bar(bar(service.now))
    assert len(notifier.broadcasts) == 2


async def test_a_partly_delivered_broadcast_is_not_marked_as_sent(state):
    notifier = AddressedNotifier(broadcast_status="partial")
    service, notifier = await monday_service(state, public("FVG"), notifier)
    await service.close_bar(bar(MONDAY))
    assert await state.get_flag("forecast:broadcast:FVG:XAUUSD:H1") is None


@pytest.mark.parametrize("mark", ["not a time", "2026-01-05T09:00:00"])
async def test_a_broadcast_mark_that_is_not_a_timestamp_costs_the_private_forecast_nothing(
    state, mark
):
    service, notifier = await monday_service(state, public("FVG"))
    await state.set_flag("forecast:broadcast:FVG:XAUUSD:H1", mark)
    await service.close_bar(bar(MONDAY))
    assert len(notifier.groups) == 1 and len(notifier.broadcasts) == 1


# ── The notifier ──────────────────────────────────────────────────────────


async def test_a_delivery_to_named_chats_reaches_those_and_not_the_private_ones():
    sink = FakeSink()
    delivery = await ForecastNotifier("7", sink).send(
        [drawn("XAUUSD")], targets=[ChatTarget(CHANNEL)]
    )
    assert delivery and {posted[-1] for posted in sink.sent} == {CHANNEL}


async def test_named_chats_need_no_private_chat_to_be_configured():
    sink = FakeSink()
    notifier = ForecastNotifier("", sink)
    assert not notifier.active and notifier.can_send
    assert await notifier.send([drawn("XAUUSD")], targets=[ChatTarget(CHANNEL)])
    assert sink.sent


async def test_no_named_chat_is_a_delivery_nobody_waits_for():
    sink = FakeSink()
    delivery = await ForecastNotifier("7", sink).send([drawn("XAUUSD")], targets=[])
    assert delivery.status == "disabled" and sink.sent == []


# ── The bot ───────────────────────────────────────────────────────────────


class FakeMessage:
    def __init__(self) -> None:
        self.from_user = SimpleNamespace(id=1)
        self.answers: list[str] = []

    async def answer(self, text, reply_markup=None):
        self.answers.append(text)


class FakeBus:
    """A forecast service that runs the models it is given, or none at all."""

    def __init__(self, *names: str) -> None:
        self.names = names

    async def request(self, subject, payload, timeout):
        if not self.names:
            raise NoRespondersError
        return {"models": [{"name": name} for name in self.names]}


def make_engine(state, *names: str, mounted=()) -> EngineClient:
    engine = EngineClient(bus=FakeBus(*names), state=state, signals=object(), positions=object())

    async def on_disk():
        return list(mounted)

    engine.mounted_forecasts = on_disk
    return engine


async def say(handler, engine, argument: str | None = None) -> str:
    """What the chat shows once the command has been answered."""
    message = FakeMessage()
    await handler(message, SimpleNamespace(args=argument), engine, PageStore())
    [shown] = message.answers
    return shown


async def stored(state) -> ForecastBroadcast:
    return ForecastBroadcast.from_payload(await state.get_flag(FORECAST_BROADCAST_FLAG, None))


async def test_bare_it_shows_the_switch_off_and_nothing_chosen(state):
    shown = await say(handlers.switch_broadcast, make_engine(state))
    assert "OFF" in shown and "None — see <code>/broadcast_models</code>" in shown
    assert "/broadcast_channels" in shown
    assert await state.get_flag(FORECAST_BROADCAST_FLAG, None) is None


async def test_it_switches_on_and_says_when_nothing_would_be_posted(state):
    shown = await say(handlers.switch_broadcast, make_engine(state), "ON")
    assert "Broadcast is now ON" in shown
    assert "no model is chosen and no channel, so nothing is posted" in shown
    assert (await stored(state)).enabled


async def test_it_does_not_warn_once_there_is_something_to_post(state):
    await state.set_flag(FORECAST_BROADCAST_FLAG, public("FVG", enabled=False))
    shown = await say(handlers.switch_broadcast, make_engine(state), "on")
    assert "nothing is posted" not in shown and "next forecast message" in shown


async def test_switching_off_keeps_the_models_and_the_channels(state):
    await state.set_flag(FORECAST_BROADCAST_FLAG, public("FVG"))
    shown = await say(handlers.switch_broadcast, make_engine(state), "off")
    assert "Broadcast is now OFF" in shown
    kept = await stored(state)
    assert not kept.enabled and kept.models == ["FVG"] and kept.channels == [CHANNEL]


async def test_a_switch_already_in_that_state_says_so_and_writes_nothing(state):
    shown = await say(handlers.switch_broadcast, make_engine(state), "off")
    assert "already OFF" in shown
    assert await state.get_flag(FORECAST_BROADCAST_FLAG, None) is None


async def test_a_word_that_is_not_on_or_off_changes_nothing(state):
    shown = await say(handlers.switch_broadcast, make_engine(state), "maybe <b>")
    assert "is not <code>on</code> or <code>off</code>" in shown and "&lt;b&gt;" in shown
    assert await state.get_flag(FORECAST_BROADCAST_FLAG, None) is None


async def test_an_unreadable_setting_is_reported_and_never_overwritten(state, monkeypatch):
    async def refuse(name, default=None):
        raise ConnectionError("redis is away")

    wrote: list[str] = []

    async def record(name, value):
        wrote.append(name)

    monkeypatch.setattr(state, "get_flag", refuse)
    monkeypatch.setattr(state, "set_flag", record)
    engine = make_engine(state, "FVG")
    for handler, argument in (
        (handlers.switch_broadcast, "on"),
        (handlers.choose_broadcast_models, "add FVG"),
        (handlers.choose_broadcast_channels, f"add {CHANNEL}"),
    ):
        assert await say(handler, engine, argument) == presenters.NO_BROADCAST_SETTING
    assert wrote == []


async def test_a_setting_that_cannot_be_stored_is_reported(state, monkeypatch):
    async def refuse(name, value):
        raise ConnectionError("redis is away")

    monkeypatch.setattr(state, "set_flag", refuse)
    shown = await say(handlers.switch_broadcast, make_engine(state), "on")
    assert shown == presenters.NO_BROADCAST_SETTING


# ── /broadcast_models ─────────────────────────────────────────────────────


async def test_bare_it_lists_what_is_posted_and_what_stays_private(state):
    await state.set_flag(FORECAST_BROADCAST_FLAG, public("FVG", "GONE"))
    shown = await say(handlers.choose_broadcast_models, make_engine(state, "FVG", "HNS"))
    assert "/broadcast_models remove FVG" in shown
    assert "<code>GONE</code> — not mounted or running" in shown
    assert "/broadcast_models add HNS" in shown and "/broadcast_models add FVG<" not in shown


async def test_a_model_the_service_is_not_running_is_still_offered_from_the_mount(state):
    from qte_bot.mounts import MountedForecastRepository

    mounted = [
        MountedForecastRepository(
            name="real", models={"FVG": True, "BROKEN": False, "manifest.py": True}
        )
    ]
    shown = await say(handlers.choose_broadcast_models, make_engine(state, mounted=mounted))
    assert "/broadcast_models add FVG" in shown
    assert "BROKEN" not in shown and "manifest.py" not in shown


async def test_adding_a_model_stores_it_as_the_model_spells_it(state):
    shown = await say(handlers.choose_broadcast_models, make_engine(state, "FVG"), "add fvg")
    assert "Broadcasting <code>FVG</code>" in shown
    assert (await stored(state)).models == ["FVG"]


async def test_a_name_no_model_has_is_refused_and_never_stored(state):
    shown = await say(handlers.choose_broadcast_models, make_engine(state, "FVG"), "add FVX")
    assert "<code>FVX</code> is not a model in the mount" in shown
    assert await state.get_flag(FORECAST_BROADCAST_FLAG, None) is None


async def test_adding_the_same_model_twice_changes_nothing(state):
    engine = make_engine(state, "FVG")
    await say(handlers.choose_broadcast_models, engine, "add FVG")
    assert "Nothing changed" in await say(handlers.choose_broadcast_models, engine, "add FVG")


async def test_all_adds_every_model_there_is_and_remove_all_empties_the_list(state):
    engine = make_engine(state, "FVG", "HNS")
    await say(handlers.choose_broadcast_models, engine, "add all")
    assert (await stored(state)).models == ["FVG", "HNS"]
    shown = await say(handlers.choose_broadcast_models, engine, "remove all")
    assert "No model is broadcast now" in shown and (await stored(state)).models == []


async def test_all_with_no_model_to_add_is_refused(state):
    shown = await say(handlers.choose_broadcast_models, make_engine(state), "add all")
    assert "No model is mounted or running" in shown


async def test_a_model_that_is_gone_can_still_be_taken_off_the_list(state):
    await state.set_flag(FORECAST_BROADCAST_FLAG, public("FVG", "GONE"))
    shown = await say(handlers.choose_broadcast_models, make_engine(state, "FVG"), "remove gone")
    assert "stays private" in shown and (await stored(state)).models == ["FVG"]


async def test_removing_a_model_that_is_not_posted_is_refused(state):
    shown = await say(handlers.choose_broadcast_models, make_engine(state, "FVG"), "remove FVG")
    assert "is not being broadcast" in shown


@pytest.mark.parametrize(
    ("argument", "reason"),
    [("drop FVG", "is not <code>add</code> or <code>remove</code>"), ("add", "Name a model")],
)
async def test_an_unreadable_request_is_explained_and_changes_nothing(state, argument, reason):
    shown = await say(handlers.choose_broadcast_models, make_engine(state, "FVG"), argument)
    assert reason in shown and await state.get_flag(FORECAST_BROADCAST_FLAG, None) is None


# ── /broadcast_channels ───────────────────────────────────────────────────


async def test_a_channel_is_added_listed_and_removed(state):
    engine = make_engine(state)
    shown = await say(handlers.choose_broadcast_channels, engine, f"add {CHANNEL}")
    assert f"Posting to <code>{CHANNEL}</code>" in shown
    assert f"/broadcast_channels remove {CHANNEL}" in shown
    assert (await stored(state)).channels == [CHANNEL]
    shown = await say(handlers.choose_broadcast_channels, engine, f"remove {CHANNEL}")
    assert "No longer posting" in shown and (await stored(state)).channels == []


async def test_a_topic_and_a_handle_are_accepted_as_the_chat_lists_take_them(state):
    engine = make_engine(state)
    await say(handlers.choose_broadcast_channels, engine, "add -1002173777783_924584")
    await say(handlers.choose_broadcast_channels, engine, "add @public_channel")
    assert (await stored(state)).channels == ["-1002173777783_924584", "@public_channel"]


@pytest.mark.parametrize("argument", [f"add {CHANNEL},-1002", "add", "remove", "forget -100"])
async def test_what_is_not_one_chat_is_refused_and_changes_nothing(state, argument):
    shown = await say(handlers.choose_broadcast_channels, make_engine(state), argument)
    assert "is not one chat" in shown or "Name a chat" in shown or "add</code> or" in shown
    assert await state.get_flag(FORECAST_BROADCAST_FLAG, None) is None


async def test_adding_a_channel_twice_and_removing_a_stranger_are_both_harmless(state):
    engine = make_engine(state)
    await say(handlers.choose_broadcast_channels, engine, f"add {CHANNEL}")
    assert "Nothing changed" in await say(
        handlers.choose_broadcast_channels, engine, f"add {CHANNEL}"
    )
    shown = await say(handlers.choose_broadcast_channels, engine, "remove -999")
    assert "is not a broadcast channel" in shown and (await stored(state)).channels == [CHANNEL]


async def test_the_channel_list_says_when_the_switch_is_off(state):
    shown = await say(handlers.choose_broadcast_channels, make_engine(state))
    assert "Broadcast is OFF" in shown


# ── The menu ──────────────────────────────────────────────────────────────


def test_the_three_commands_are_in_the_menu_and_the_help_fits_one_message():
    menu = {command.command for command in COMMANDS}
    for name in ("broadcast", "broadcast_models", "broadcast_channels"):
        assert name in menu and f"/{name}" in HELP
    assert len(HELP) < 4096
    assert all(len(command.description) <= 256 for command in COMMANDS)
