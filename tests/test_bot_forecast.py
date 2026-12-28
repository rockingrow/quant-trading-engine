"""``/forecast``: a model run from the chat.

The bot knows nothing about any model: names, symbols and parameters all come
from the service. So the requests here are answered by a real
:class:`~qte_forecast.service.ForecastService` behind a fake bus, which is what
pins the two halves to each other.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from aiogram.exceptions import TelegramBadRequest, TelegramNetworkError
from fakeredis.aioredis import FakeRedis
from nats.errors import NoRespondersError

from qte_bot import handlers, presenters
from qte_bot.commands import COMMANDS, HELP
from qte_bot.engine_client import EngineClient
from qte_bot.pagination import PageStore
from qte_forecast.forecast_loader import ForecastModel
from qte_forecast.forecast_plan import load_forecast_plan
from qte_forecast.service import ForecastService
from qte_shared.cache import RedisState
from qte_shared.config import settings
from qte_shared.forecasts import ForecastResult, ForecastState, ForecastTrigger, SymbolForecast
from qte_shared.market_data_plan import SymbolFeed
from qte_shared.models import Candle

MONDAY = datetime(2026, 12, 21, tzinfo=UTC)
FEEDS = [
    SymbolFeed(symbol="XAUUSD", market="fx", timeframes=("H1",)),
    SymbolFeed(symbol="US500", market="fx", timeframes=("H1",)),
]


class GapModel:
    timeframes = ("H1",)
    schedule = {"trigger": "weekly", "weekday": "MON", "time": "00:00"}
    parameters = (
        {"name": "min_gap_atr", "default": 0.25, "minimum": 0, "description": "in <ATR>"},
        {"name": "side", "type": "str", "default": "both", "choices": ["both", "up"]},
    )
    history_bars = 10
    minimum_bars = 3

    def __init__(self, params):
        self.params = params

    def forecast(self, candles, context):
        return {
            "lines": [{"label": "Gap <1>", "price_low": 4010.2, "price_high": 4015.7}],
            "note": f"gap {self.params['min_gap_atr']} side {self.params['side']}",
            "chart": {
                "title": "Gap",
                "zones": [{"since": candles.index[-2], "price_low": 102, "price_high": 103}],
            },
        }


class ServiceBus:
    """The bot's bus, answered by the service's own control plane."""

    def __init__(self, service: ForecastService | None) -> None:
        self.service = service
        self.asked: list[dict] = []
        self.silent_on: set[str] = set()

    async def request(self, subject, payload, timeout):
        self.asked.append(payload)
        if self.service is None or payload.get("symbol") in self.silent_on:
            raise NoRespondersError
        assert subject.endswith(".forecast.control")
        replies: list[dict] = []

        async def publish(_, encoded):
            replies.append(json.loads(encoded))

        wire_message = SimpleNamespace(data=json.dumps(payload).encode(), reply="INBOX")
        reply_bus = SimpleNamespace(nc=SimpleNamespace(publish=publish))
        await self.service._router.dispatch(wire_message, reply_bus=reply_bus)
        return replies[0]


class FakeMessage:
    """One chat message, and every message answered to it."""

    def __init__(self, text: str = "") -> None:
        self.text = text
        self.answers: list[FakeMessage] = []
        self.pictures: list[list[str]] = []
        self.buttons: dict[str, str] = {}

    def _show(self, text, reply_markup):
        self.text = text
        rows = reply_markup.inline_keyboard if reply_markup else []
        self.buttons = {button.text: button.callback_data for row in rows for button in row}

    async def answer(self, text, reply_markup=None):
        self.answers.append(FakeMessage())
        self.answers[-1]._show(text, reply_markup)
        return self.answers[-1]

    async def edit_text(self, text, reply_markup=None):
        self._show(text, reply_markup)

    async def answer_photo(self, photo, caption):
        assert photo.data.startswith(b"\x89PNG")
        self.pictures.append([caption])

    async def answer_media_group(self, media):
        self.pictures.append([entry.caption for entry in media])
        return [FakeMessage() for _ in media]


@pytest.fixture
async def bus() -> ServiceBus:
    state = RedisState()
    state._client = FakeRedis(decode_responses=True)
    for hours_back in reversed(range(6)):
        await state.push_candle(
            Candle(
                symbol="XAUUSD",
                timeframe="H1",
                open_time=MONDAY - timedelta(hours=hours_back + 1),
                open=100.0,
                high=101.0,
                low=99.0,
                close=100.0,
                origin=settings.state_scope.origin(),
            )
        )
    planned = load_forecast_plan(
        Path("absent.toml"),
        {"FVG": ForecastModel.read("FVG", GapModel, Path("manifest.py"))},
        FEEDS,
    )
    service = ForecastService(planned=planned, feeds=FEEDS, state=state, clock=lambda: MONDAY)
    return ServiceBus(service)


async def ask(bus: ServiceBus, argument: str, message: FakeMessage | None = None) -> str:
    """What the chat shows once ``/forecast <argument>`` has been answered."""
    message = message or FakeMessage()
    engine = EngineClient(bus=bus, state=SimpleNamespace(), signals=object(), positions=object())
    await handlers.run_forecast(
        message, SimpleNamespace(args=argument or None), engine, PageStore()
    )
    [answer] = message.answers
    return answer.text


async def test_bare_it_offers_the_models_and_a_model_shows_what_it_takes(bus):
    offered = await ask(bus, "")
    assert "<b>FVG</b>" in offered and "weekly, MON 00:00 UTC" in offered
    shown = await ask(bus, "FVG")
    assert "<b>FVG</b>" in shown and "weekly, MON 00:00 UTC" in shown
    assert "/forecast FVG XAUUSD" in shown
    assert "min_gap_atr=0.25" in shown and "from 0" in shown and "in &lt;ATR&gt;" in shown
    assert "one of both, up" in shown


async def test_the_example_shown_is_a_command_the_service_accepts():
    feeds = [SymbolFeed(symbol="XAUUSD", market="fx", timeframes=("M15", "H1"))]
    patterns = type("PatternModel", (GapModel,), {"timeframes": ("M15", "H1"), "schedule": {}})
    planned = load_forecast_plan(
        Path("absent.toml"),
        {"PATTERN": ForecastModel.read("PATTERN", patterns, Path("manifest.py"))},
        feeds,
    )
    state = RedisState()
    state._client = FakeRedis(decode_responses=True)
    service = ForecastService(planned=planned, feeds=feeds, state=state, clock=lambda: MONDAY)
    listed = await ask(ServiceBus(service), "PATTERN")
    assert "/forecast PATTERN XAUUSD</code>" in listed
    # Nothing is stored, so each timeframe says it is warming up, and neither was refused.
    shown = await ask(ServiceBus(service), "PATTERN XAUUSD")
    assert "XAUUSD M15: warming up" in shown and "XAUUSD H1: warming up" in shown


async def test_a_run_shows_what_the_model_said_and_the_parameters_it_had(bus):
    shown = await ask(bus, "fvg xauusd min_gap_atr=0.5 side=up")
    assert "Gap &lt;1&gt;  4010.2–4015.7" in shown
    assert "gap 0.5 side up" in shown and "2026-12-21 00:00 UTC" in shown
    assert "min_gap_atr=0.5 side=up" in shown
    assert settings.state_scope.origin().provider in shown and "STALE DATA" not in shown


async def test_manual_forecasts_show_the_source_and_warn_about_missing_closes(bus):
    bus.service._clock = lambda: MONDAY + timedelta(hours=2)
    shown = await ask(bus, "FVG XAUUSD")
    assert "STALE DATA" in shown and "2026-12-21 00:00 UTC" in shown
    assert settings.state_scope.origin().provider in shown


async def test_the_charts_follow_the_text_as_one_message(bus):
    message = FakeMessage()
    await ask(bus, "FVG XAUUSD", message)
    assert message.pictures == [["XAUUSD"]]

    for hours_back in reversed(range(4)):
        opened = MONDAY - timedelta(hours=hours_back + 1)
        prices = {"open": 100.0, "high": 101.0, "low": 99.0, "close": 100.0}
        origin = settings.state_scope.origin()
        await bus.service.state.push_candle(
            Candle(symbol="US500", timeframe="H1", open_time=opened, origin=origin, **prices)
        )
    message = FakeMessage()
    await ask(bus, "FVG all", message)
    assert message.pictures == [["XAUUSD", "US500"]]


@pytest.mark.parametrize("ambiguous", [True, False])
async def test_album_failure_does_not_lose_later_pictures_or_repeat_uncertain_ones(ambiguous):
    class FailingAlbum(FakeMessage):
        async def answer_media_group(self, media):
            failure = TelegramNetworkError if ambiguous else TelegramBadRequest
            raise failure(method=None, message="failed album")

        async def answer_photo(self, photo, caption):
            if caption == "SYMBOL1":
                raise TelegramBadRequest(method=None, message="bad photo")
            await super().answer_photo(photo, caption)

    message = FailingAlbum()
    forecasts = [SymbolForecast(f"SYMBOL{number}", (), b"\x89PNG") for number in range(11)]
    await handlers._send_pictures(message, forecasts)
    expected = [10] if ambiguous else [0, *range(2, 11)]
    assert message.pictures == [[f"SYMBOL{number}"] for number in expected]


async def test_all_runs_every_configured_symbol_and_names_the_one_with_no_answer(bus):
    shown = await ask(bus, "FVG all")
    assert [asked["symbol"] for asked in bus.asked if asked["action"] == "run"] == [
        "XAUUSD",
        "US500",
    ]
    assert "<b>XAUUSD</b>" in shown
    assert "US500 H1: warming up" in shown and "0 of 3 closed candles" in shown


async def test_all_respects_global_switches_and_model_subsets(bus, tmp_path):
    config_file = tmp_path / "forecast.toml"
    config_file.write_text(
        "[symbols]\nUS500 = false\nXAUUSD = true\n[models.FVG]\n"
        '[models.SHAPES]\nsymbols = ["US500"]',
        encoding="utf-8",
    )
    models = {
        "FVG": bus.service.planned[0].model,
        "SHAPES": ForecastModel.read("SHAPES", GapModel, Path("manifest.py")),
    }
    bus.service.planned = load_forecast_plan(config_file, models, FEEDS)
    listing = await ask(bus, "")
    assert "On: XAUUSD" in await ask(bus, "FVG")
    assert "No forecast symbols enabled" in listing
    assert "No forecast symbols are enabled" in await ask(bus, "SHAPES all")
    shown = await ask(bus, "all all")
    assert "Gap &lt;1&gt;" in shown and "SHAPES" not in shown and "US500" not in shown
    assert [asked["symbol"] for asked in bus.asked if asked["action"] == "run"] == ["XAUUSD"]
    assert "not enabled for FVG" in await ask(bus, "FVG US500")


async def test_every_model_answers_in_one_text_and_one_picture_per_symbol(bus):
    shapes = ForecastModel.read("SHAPES", type("Shapes", (GapModel,), {}), Path("manifest.py"))
    models = {"FVG": bus.service.planned[0].model, "SHAPES": shapes}
    bus.service.planned = load_forecast_plan(Path("absent.toml"), models, FEEDS)
    message = FakeMessage()
    shown = await ask(bus, "all all", message)
    assert [asked["symbol"] for asked in bus.asked if asked["action"] == "run"] == [
        "XAUUSD",
        "US500",
    ]
    assert "<b>Every model</b>" in shown
    assert "<b>XAUUSD</b> FVG H1" in shown and "<b>XAUUSD</b> SHAPES H1" in shown
    assert "US500 SHAPES H1: warming up" in shown
    # US500 has no candles, so nothing to draw.
    assert message.pictures == [["XAUUSD"]]
    assert "<b>SHAPES</b>" in await ask(bus, "all")


# ── The buttons ───────────────────────────────────────────────────────────


async def press(monkeypatch, bus: ServiceBus, message: FakeMessage, callback_data: str) -> None:
    monkeypatch.setattr(handlers, "Message", FakeMessage)

    async def acknowledge(*_arguments, **_keywords):
        return None

    call = SimpleNamespace(data=callback_data, message=message, answer=acknowledge)
    engine = EngineClient(bus=bus, state=SimpleNamespace(), signals=object(), positions=object())
    await handlers.choose_forecast(call, engine, PageStore())


async def offered_menu(bus: ServiceBus) -> FakeMessage:
    asked = FakeMessage()
    await ask(bus, "", asked)
    return asked.answers[0]


def runs_of(bus: ServiceBus) -> list[tuple[str, str]]:
    return [(entry["model"], entry["symbol"]) for entry in bus.asked if entry["action"] == "run"]


async def test_a_model_and_a_symbol_are_picked_with_two_presses(monkeypatch, bus):
    menu = await offered_menu(bus)
    assert list(menu.buttons) == ["All models", "FVG"]
    await press(monkeypatch, bus, menu, menu.buttons["FVG"])
    assert list(menu.buttons) == ["◀ Models", "All symbols", "XAUUSD", "US500"]
    assert "min_gap_atr=0.25" in menu.text and runs_of(bus) == []
    await press(monkeypatch, bus, menu, menu.buttons["XAUUSD"])
    assert runs_of(bus) == [("FVG", "XAUUSD")]
    assert "Gap &lt;1&gt;" in menu.text and menu.pictures == [["XAUUSD"]]


async def test_all_models_and_all_symbols_run_every_pair(monkeypatch, bus):
    menu = await offered_menu(bus)
    await press(monkeypatch, bus, menu, menu.buttons["All models"])
    await press(monkeypatch, bus, menu, menu.buttons["All symbols"])
    assert runs_of(bus) == [("all", "XAUUSD"), ("all", "US500")]
    assert "<b>Every model</b>" in menu.text


async def test_the_symbol_step_leads_back_to_the_models(monkeypatch, bus):
    menu = await offered_menu(bus)
    await press(monkeypatch, bus, menu, menu.buttons["FVG"])
    await press(monkeypatch, bus, menu, menu.buttons["◀ Models"])
    assert list(menu.buttons) == ["All models", "FVG"]


@pytest.mark.parametrize(
    "callback_data", ["fc:model:gone", "fc:run:all:gone", "fc:run", "fc:x:all"]
)
async def test_a_button_for_something_gone_runs_nothing(monkeypatch, bus, callback_data):
    menu = FakeMessage()
    await press(monkeypatch, bus, menu, callback_data)
    assert menu.text == handlers.STALE_BUTTON and runs_of(bus) == []


async def test_a_service_that_goes_silent_is_not_asked_for_every_symbol(bus):
    bus.silent_on = {"XAUUSD"}
    assert "XAUUSD: <code>no answer in time" in await ask(bus, "FVG all")
    assert [asked.get("symbol") for asked in bus.asked] == [None, "XAUUSD"]


@pytest.mark.parametrize(
    ("argument", "reason"),
    [
        ("NOPE XAUUSD", "is not a running model"),
        ("FVG min_gap_atr=1", "name a symbol after the model, or all"),
        ("all XAUUSD side=up", "name one model to set its parameters"),
        ("FVG XAUUSD H1 0.5", "unexpected 0.5; a parameter is written name=value"),
        ("FVG XAUUSD side=up side=both", "side is given twice"),
        # Refused by the service, in its own words.
        ("FVG EURUSD", "no H1 candles for EURUSD"),
        ("FVG XAUUSD M15", "FVG only supports H1"),
        ("FVG XAUUSD min_gap=1", "unknown parameter(s): min_gap"),
        ("FVG XAUUSD min_gap_atr=wide", "min_gap_atr must be float"),
        ("FVG XAUUSD side=<b>", "side must be one of both, up, got '&lt;b&gt;'"),
    ],
)
async def test_a_request_that_cannot_run_says_why(bus, argument, reason):
    assert reason in await ask(bus, argument)


async def test_a_stack_without_the_service_says_how_to_start_it():
    assert "QTE_FORECAST__ENABLED=true" in await ask(ServiceBus(None), "FVG XAUUSD")


def test_a_failed_run_is_reported_and_a_quiet_one_is_not_a_failure():
    def result(symbol: str, state: ForecastState, reason: str = "") -> ForecastResult:
        return ForecastResult(
            model="FVG",
            symbol=symbol,
            timeframe="H1",
            trigger=ForecastTrigger.REQUEST,
            state=state,
            reason=reason,
        )

    [shown] = presenters.forecast_results(
        "FVG",
        [
            result("XAUUSD", ForecastState.READY),
            result("US500", ForecastState.FAILED, "ValueError: <gap>"),
        ],
        [],
        "dev.dev.mt5",
    ).page_texts
    assert "Nothing to report." in shown
    assert "US500 H1: failed — <code>ValueError: &lt;gap&gt;</code>" in shown


def test_the_command_is_in_the_menu_and_the_help_fits_one_message():
    assert "forecast" in {command.command for command in COMMANDS}
    assert "/forecast" in HELP and len(HELP) < 4096
