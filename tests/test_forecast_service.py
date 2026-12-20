"""The forecast service: when it runs a model, what it sends, and what it refuses."""

from __future__ import annotations

import asyncio
import json
import threading
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest
from fakeredis.aioredis import FakeRedis

from qte_forecast import main
from qte_forecast.forecast_loader import ForecastModel
from qte_forecast.forecast_plan import load_forecast_plan
from qte_forecast.service import ForecastService
from qte_forecast.settings import ForecastSettings
from qte_forecast.telegram import ForecastNotifier, format_results
from qte_shared.cache import RedisState
from qte_shared.config import REPO_ROOT, settings
from qte_shared.forecasts import (
    ForecastLine,
    ForecastResult,
    ForecastState,
    ForecastTrigger,
)
from qte_shared.market_data_plan import SymbolFeed
from qte_shared.models import Candle, CandleClosedEvent
from qte_shared.state_scope import MarketDataOrigin

EXAMPLE_SETTINGS = ForecastSettings(
    forecasts_dir=REPO_ROOT / "examples" / "__forecasts__",
    config_file=REPO_ROOT / "config" / "forecast.example.toml",
)
#: 2026-12-21 is a Monday.
MONDAY = datetime(2026, 12, 21, tzinfo=UTC)
HOUR = timedelta(hours=1)
FEEDS = [
    SymbolFeed(symbol="XAUUSD", market="fx", timeframes=("H1",)),
    SymbolFeed(symbol="US500", market="fx", timeframes=("H1",)),
]
LEVEL = {"label": "Gap", "direction": "UP", "price_low": 4010.2, "price_high": 4015.7}


class RecordingModel:
    """Remembers the window and parameters of every run, across instances."""

    timeframes = ("H1",)
    schedule = {"trigger": "weekly", "weekday": "MON", "time": "00:00"}
    parameters = ({"name": "min_gap", "default": 0.25},)
    history_bars = 5
    minimum_bars = 3
    runs: list

    def __init__(self, params):
        self.params = params

    def forecast(self, candles, context):
        type(self).runs.append(SimpleNamespace(candles=candles, context=context))
        return self.answer(candles, context)

    def answer(self, candles, context):
        return {"lines": [LEVEL]}


def model_class(**members) -> type[RecordingModel]:
    return type("PrivateModel", (RecordingModel,), {"runs": [], **members})


class FakeNotifier(ForecastNotifier):
    def __init__(self, *, delivers: bool = True) -> None:
        super().__init__("")
        self.delivers = delivers
        self.groups: list[list[ForecastResult]] = []

    async def send(self, results):
        self.groups.append(list(results))
        return self.delivers

    async def aclose(self):
        return None


class FakeBus:
    def __init__(self) -> None:
        self.handlers: dict = {}
        self.replies: list[dict] = []
        self.nc = SimpleNamespace(publish=self._publish)

    async def _publish(self, subject, payload):
        self.replies.append(json.loads(payload))

    async def connect(self):
        return None

    async def close(self):
        return None

    def on_reconnect(self, hook):
        self.reconnected = hook

    async def subscribe(self, subject, handler):
        self.handlers[subject] = handler


@pytest.fixture
def state() -> RedisState:
    redis_state = RedisState()
    redis_state._client = FakeRedis(decode_responses=True)
    return redis_state


def bar(closes_at: datetime, symbol: str = "XAUUSD", close: float = 100.0) -> Candle:
    return Candle(
        symbol=symbol,
        timeframe="H1",
        open_time=closes_at - HOUR,
        open=close,
        high=close + 1,
        low=close - 1,
        close=close,
        origin=settings.state_scope.origin(),
    )


async def store(state: RedisState, newest: datetime, symbol: str = "XAUUSD", count: int = 8):
    """*count* hourly bars, the newest closing at *newest*; returns that one."""
    for hours_back in reversed(range(count)):
        await state.push_candle(bar(newest - hours_back * HOUR, symbol, close=200.0 - hours_back))
    return bar(newest, symbol, close=200.0)


class ClockedService(ForecastService):
    """A service on a clock the test moves, and no waiting for other symbols."""

    def __init__(self, state, private_model, *, notifier=None, now=MONDAY, **overrides):
        self.now = now
        overrides = {"group_seconds": 0.0, "model_timeout": 5.0, **overrides}
        models = {"FVG": ForecastModel.read("FVG", private_model, Path("manifest.py"))}
        super().__init__(
            planned=load_forecast_plan(Path("absent.toml"), models, FEEDS),
            feeds=FEEDS,
            bus=FakeBus(),
            state=state,
            notifier=notifier or FakeNotifier(),
            service_settings=ForecastSettings(**overrides),
            clock=lambda: self.now,
        )

    async def close_bar(self, candle: Candle) -> None:
        """One live close: staged in Redis, then announced, then delivered."""
        await self.state.push_candle(candle)
        await self.on_candle(candle)
        await self.settled()

    async def settled(self) -> None:
        while self._digest._deliveries:
            await asyncio.gather(*self._digest._deliveries)

    async def ask(self, **command) -> dict:
        message = SimpleNamespace(data=json.dumps(command).encode(), reply="inbox")
        await self._on_control_message(message)
        await asyncio.gather(*self._requests)
        return self.bus.replies[-1]


# ── When a model runs ─────────────────────────────────────────────────────


async def test_a_weekly_model_runs_once_on_the_first_close_of_monday(state):
    private_model = model_class()
    await store(state, MONDAY - HOUR)
    service = ClockedService(state, private_model)
    for hours in range(4):
        service.now = MONDAY + hours * HOUR
        await service.close_bar(bar(MONDAY + hours * HOUR))
    assert len(private_model.runs) == 1
    assert private_model.runs[0].context.as_of == MONDAY
    assert len(service.notifier.groups) == 1


async def test_a_holiday_monday_runs_on_the_first_bar_there_is(state):
    private_model = model_class()
    await store(state, MONDAY - 60 * HOUR)
    service = ClockedService(state, private_model, now=MONDAY + 24 * HOUR)
    await service.close_bar(bar(MONDAY + 24 * HOUR))
    assert len(private_model.runs) == 1


async def test_a_bar_before_monday_does_not_answer_for_the_week(state):
    private_model = model_class()
    await store(state, MONDAY - 2 * HOUR)
    service = ClockedService(state, private_model, now=MONDAY - HOUR)
    await service.close_bar(bar(MONDAY - HOUR))
    assert private_model.runs == []


async def test_a_restart_neither_repeats_nor_misses_the_weekly_run(state):
    private_model = model_class()
    await store(state, MONDAY + 2 * HOUR)
    # Down at midnight, up two hours later: the run is caught up.
    first = ClockedService(state, private_model, now=MONDAY + 2 * HOUR)
    await first.catch_up()
    await first.settled()
    assert len(private_model.runs) == 1
    # Restarted the same morning: already answered.
    second = ClockedService(state, private_model, now=MONDAY + 3 * HOUR)
    await second.catch_up()
    await second.close_bar(bar(MONDAY + 3 * HOUR))
    assert len(private_model.runs) == 1
    # And the Monday after is a new occurrence.
    second.now = MONDAY + timedelta(days=7)
    await second.close_bar(bar(second.now))
    assert len(private_model.runs) == 2


async def test_a_service_started_midweek_does_not_send_mondays_forecast(state):
    private_model = model_class()
    wednesday = MONDAY + timedelta(days=2)
    await store(state, wednesday)
    service = ClockedService(state, private_model, now=wednesday)
    await service.catch_up()
    assert private_model.runs == []


async def test_a_candle_close_model_runs_every_bar_and_ignores_a_repeat(state):
    private_model = model_class(schedule={"trigger": "candle_close"})
    await store(state, MONDAY - HOUR)
    service = ClockedService(state, private_model)
    await service.close_bar(bar(MONDAY))
    await service.close_bar(bar(MONDAY))
    service.now = MONDAY + HOUR
    await service.close_bar(bar(MONDAY + HOUR))
    assert [run.context.as_of for run in private_model.runs] == [MONDAY, MONDAY + HOUR]


async def test_a_backlog_of_old_closes_is_not_answered_one_by_one(state):
    private_model = model_class(schedule={"trigger": "candle_close"})
    await store(state, MONDAY + 5 * HOUR, count=10)
    service = ClockedService(state, private_model, now=MONDAY + 5 * HOUR)
    for hours in range(6):
        await service.on_candle(bar(MONDAY + hours * HOUR))
    assert [run.context.as_of for run in private_model.runs] == [
        MONDAY + 4 * HOUR,
        MONDAY + 5 * HOUR,
    ]


async def test_a_foreign_candle_is_ignored(state):
    private_model = model_class()
    await store(state, MONDAY)
    service = ClockedService(state, private_model)
    origin = MarketDataOrigin(namespace="prod:live:mt5", provider="mt5", synthetic=False)
    foreign = bar(MONDAY).model_copy(update={"origin": origin})
    event = CandleClosedEvent(symbol="XAUUSD", timeframe="H1", candle=foreign)
    await service._on_candle_message(SimpleNamespace(data=event.model_dump_json().encode()))
    assert private_model.runs == []


# ── What a model sees ─────────────────────────────────────────────────────


async def test_a_model_sees_its_window_up_to_the_bar_and_nothing_after(state):
    private_model = model_class()
    # Redis already holds two bars newer than the one being answered.
    await store(state, MONDAY + 2 * HOUR, count=12)
    service = ClockedService(state, private_model, now=MONDAY + 2 * HOUR)
    await service.on_candle(bar(MONDAY))
    frame = private_model.runs[0].candles
    assert len(frame) == private_model.history_bars
    assert frame.index[-1] == MONDAY - HOUR
    assert frame.index.is_monotonic_increasing


async def test_too_little_history_is_retried_on_the_next_close(state):
    private_model = model_class()
    service = ClockedService(state, private_model)
    for hours in range(3):
        service.now = MONDAY + hours * HOUR
        await service.close_bar(bar(MONDAY + hours * HOUR))
    assert [len(run.candles) for run in private_model.runs] == [3]
    assert len(service.notifier.groups) == 1


# ── When a model misbehaves ───────────────────────────────────────────────


def raises(self, candles, context):
    raise RuntimeError("no coefficients")


def unreadable(self, candles, context):
    return {"lines": [{"label": "Gap", "probability": 0.7}]}


@pytest.mark.parametrize("answer", [raises, unreadable])
async def test_a_failing_model_sends_nothing_and_fails_once_a_week(state, answer):
    private_model = model_class(answer=answer)
    await store(state, MONDAY - HOUR)
    service = ClockedService(state, private_model)
    for hours in range(3):
        service.now = MONDAY + hours * HOUR
        await service.close_bar(bar(MONDAY + hours * HOUR))
    assert len(private_model.runs) == 1
    assert service.notifier.groups == []
    # Fixed and restarted the same morning, it gets another try.
    restarted = ClockedService(state, model_class(), now=service.now)
    await restarted.catch_up()
    await restarted.settled()
    assert len(restarted.notifier.groups) == 1


async def test_a_model_that_hangs_is_refused_until_its_thread_ends(state):
    released = threading.Event()

    def hangs(self, candles, context):
        released.wait(10)

    private_model = model_class(answer=hangs)
    await store(state, MONDAY)
    service = ClockedService(state, private_model, model_timeout=0.05)
    try:
        first = await service.ask(action="run", model="FVG", symbol="XAUUSD")
        second = await service.ask(action="run", model="FVG", symbol="XAUUSD")
        assert "no answer within" in first["result"]["reason"]
        assert "previous run" in second["result"]["reason"]
        assert len(private_model.runs) == 1
    finally:
        released.set()


async def test_one_slow_symbol_does_not_cost_the_others_their_week(state):
    released = threading.Event()

    def slow_on_gold(self, candles, context):
        if context.symbol == "XAUUSD":
            released.wait(10)
        return {"lines": [LEVEL]}

    private_model = model_class(answer=slow_on_gold)
    await store(state, MONDAY - HOUR)
    await store(state, MONDAY - HOUR, "US500")
    service = ClockedService(state, private_model, model_timeout=0.05)
    try:
        await service.close_bar(bar(MONDAY))
        await service.close_bar(bar(MONDAY, "US500"))
        assert service.notifier.groups == []
    finally:
        released.set()
    await asyncio.gather(*service._runner._overrunning.values())
    service.now = MONDAY + HOUR
    await service.close_bar(bar(MONDAY + HOUR, "US500"))
    ((result,),) = service.notifier.groups
    assert result.symbol == "US500"


async def test_an_announced_close_is_used_even_on_a_lagging_clock(state):
    private_model = model_class()
    await store(state, MONDAY - HOUR)
    service = ClockedService(state, private_model, now=MONDAY - timedelta(seconds=30))
    await service.close_bar(bar(MONDAY))
    assert private_model.runs[0].context.as_of == MONDAY


async def test_a_ping_answers_while_a_manual_run_computes(state):
    released = threading.Event()

    def slow(self, candles, context):
        released.wait(10)

    await store(state, MONDAY)
    service = ClockedService(state, model_class(answer=slow))
    command = {"action": "run", "model": "FVG", "symbol": "XAUUSD"}
    request = SimpleNamespace(data=json.dumps(command).encode(), reply="inbox")
    probe = SimpleNamespace(data=b'{"action": "ping"}', reply="inbox")
    try:
        await service._on_control_message(request)
        await asyncio.wait_for(service._on_control_message(probe), timeout=1)
        async with asyncio.timeout(1):
            while not service.bus.replies:
                await asyncio.sleep(0.01)
        assert service.bus.replies[0]["models"] == ["FVG"]
    finally:
        released.set()
    await asyncio.gather(*service._requests)


def test_the_feed_is_resolved_with_ingestions_market_overrides(state, monkeypatch):
    monkeypatch.setattr(settings.market_stream, "market_overrides", {"XAUUSD": "fx"})
    service = ForecastService(state=state, bus=FakeBus())
    assert [feed.symbol for feed in service.feeds] == ["XAUUSD"]


# ── What is sent and kept ─────────────────────────────────────────────────


async def test_the_symbols_of_one_close_share_one_message(state):
    await store(state, MONDAY - HOUR)
    await store(state, MONDAY - HOUR, "US500")
    service = ClockedService(state, model_class(), group_seconds=0.05)
    await asyncio.gather(service.close_bar(bar(MONDAY)), service.close_bar(bar(MONDAY, "US500")))
    (group,) = service.notifier.groups
    assert [result.symbol for result in group] == ["US500", "XAUUSD"]


async def test_stopping_sends_what_is_still_being_grouped(state):
    await store(state, MONDAY)
    service = ClockedService(state, model_class(), group_seconds=600.0)
    await service.on_candle(bar(MONDAY))
    await asyncio.wait_for(service._digest.close(), timeout=2)
    assert len(service.notifier.groups) == 1


async def test_an_undelivered_forecast_is_sent_on_the_next_close(state):
    notifier = FakeNotifier(delivers=False)
    await store(state, MONDAY - HOUR)
    service = ClockedService(state, model_class(), notifier=notifier)
    await service.close_bar(bar(MONDAY))
    notifier.delivers = True
    for hours in (1, 2):
        service.now = MONDAY + hours * HOUR
        await service.close_bar(bar(MONDAY + hours * HOUR))
    assert len(notifier.groups) == 2


async def test_two_closes_at_once_leave_the_newer_one_marked(state):
    """A backlog closes two bars together, and the first message is the slow one."""

    class SlowFirstNotifier(FakeNotifier):
        async def send(self, results):
            if not self.groups:
                self.groups.append(list(results))
                await asyncio.sleep(0.05)
                return True
            return await super().send(results)

    private_model = model_class(schedule={"trigger": "candle_close"})
    newest = await store(state, MONDAY + HOUR)
    service = ClockedService(
        state, private_model, notifier=SlowFirstNotifier(), now=MONDAY + HOUR, group_seconds=0.01
    )
    for closed in (bar(MONDAY), newest):
        await service.on_candle(closed)
    await service.settled()
    assert [group[0].as_of for group in service.notifier.groups] == [MONDAY, MONDAY + HOUR]

    restarted = ClockedService(state, private_model, now=MONDAY + HOUR)
    await restarted.catch_up()
    await restarted.settled()
    assert restarted.notifier.groups == []


async def test_a_forecast_that_cannot_be_stored_is_still_sent(state, monkeypatch):
    async def unreachable(*_):
        raise TimeoutError("redis")

    monkeypatch.setattr(state, "set_forecast", unreachable)
    await store(state, MONDAY - HOUR)
    service = ClockedService(state, model_class())
    await service.close_bar(bar(MONDAY))
    assert len(service.notifier.groups) == 1


async def test_a_model_that_cannot_be_run_does_not_cost_the_next_its_close(state, monkeypatch):
    await store(state, MONDAY)
    service = ClockedService(state, model_class())
    attempted = []

    async def unreadable(planned, *_):
        attempted.append(planned)
        raise TimeoutError("redis")

    monkeypatch.setattr(service, "_run_if_due", unreadable)
    service.planned *= 2
    await service.on_candle(bar(MONDAY))
    assert len(attempted) == 2


async def test_the_latest_scheduled_result_is_kept_for_other_services(state):
    await store(state, MONDAY - HOUR)
    service = ClockedService(state, model_class())
    await service.close_bar(bar(MONDAY))
    [stored] = await state.get_forecasts("XAUUSD")
    result = ForecastResult.model_validate(stored)
    assert (result.state, result.as_of) == (ForecastState.READY, MONDAY)
    assert result.valid_until == MONDAY + timedelta(days=7)
    assert result.lines[0].price_high == 4015.7


async def test_numpy_numbers_survive_the_trip_to_redis(state):
    def measured(self, candles, context):
        return {
            "lines": [
                {
                    "label": "Gap",
                    "price_low": candles["low"].iloc[-1],
                    "probability": np.float32(0.5),
                    "baseline": np.float64(0.5),
                }
            ]
        }

    await store(state, MONDAY - HOUR)
    service = ClockedService(state, model_class(answer=measured))
    await service.close_bar(bar(MONDAY))
    [stored] = await state.get_forecasts("XAUUSD")
    assert stored["lines"][0]["probability"] == 0.5


# ── Control plane ─────────────────────────────────────────────────────────


async def test_the_models_reply_carries_what_a_command_needs(state):
    service = ClockedService(state, model_class())
    (described,) = (await service.ask(action="models"))["models"]
    assert described["name"] == "FVG"
    assert described["symbols"] == ["XAUUSD", "US500"]
    assert described["supported_timeframes"] == ["H1"]
    assert described["parameters"][0]["name"] == "min_gap"
    assert (await service.ask(action="ping"))["models"] == ["FVG"]


async def test_a_manual_run_answers_without_touching_the_schedule(state):
    private_model = model_class()
    await store(state, MONDAY - HOUR)
    service = ClockedService(state, private_model, now=MONDAY - HOUR)
    reply = await service.ask(action="run", model="fvg", symbol="xauusd", params={"min_gap": "0.5"})
    result = ForecastResult.model_validate(reply["result"])
    assert (result.trigger, result.params) == (ForecastTrigger.REQUEST, {"min_gap": 0.5})
    assert await state.get_forecasts("XAUUSD") == []
    # Monday's own run still happens, on the configured parameters.
    service.now = MONDAY
    await service.close_bar(bar(MONDAY))
    assert private_model.runs[-1].context.params == {"min_gap": 0.25}
    assert len(service.notifier.groups) == 1


async def test_a_manual_run_never_reads_a_bar_still_forming(state):
    private_model = model_class()
    await store(state, MONDAY)
    await state.push_candle(bar(MONDAY + HOUR))
    service = ClockedService(state, private_model, now=MONDAY + timedelta(minutes=5))
    await service.ask(action="run", model="FVG", symbol="XAUUSD")
    assert private_model.runs[0].context.as_of == MONDAY


@pytest.mark.parametrize(
    ("command", "reason"),
    [
        ({"model": "NOPE", "symbol": "XAUUSD"}, "available: FVG"),
        ({"symbol": "XAUUSD"}, "no model"),
        ({"model": "FVG", "symbol": "EURUSD"}, "no H1 candles for EURUSD"),
        ({"model": "FVG"}, "an unnamed symbol"),
        ({"model": "FVG", "symbol": "XAUUSD", "timeframe": "M15"}, "only supports H1"),
        ({"model": "FVG", "symbol": "XAUUSD", "timeframe": "soon"}, "Unsupported timeframe"),
        ({"model": "FVG", "symbol": "XAUUSD", "params": {"gap": 1}}, "unknown parameter"),
        ({"model": "FVG", "symbol": "XAUUSD", "params": [1]}, "must be an object"),
    ],
)
async def test_a_request_that_cannot_be_made_is_refused_in_words(state, command, reason):
    service = ClockedService(state, model_class())
    reply = await service.ask(action="run", **command)
    assert reason in reply["error"]


# ── Lifecycle ─────────────────────────────────────────────────────────────


async def test_start_listens_to_every_series_and_stop_is_idempotent(state):
    private_model = model_class()
    await store(state, MONDAY)
    service = ClockedService(state, private_model)
    await service.start()
    assert len(service.bus.handlers) == 3
    assert service.bus.reconnected == service.catch_up
    assert len(private_model.runs) == 1
    await service.stop()
    await service.stop()


async def test_the_example_model_runs_from_its_files_to_a_message(state):
    """Manifest, configuration, schedule, window and message, with nothing stubbed between."""
    quarter = timedelta(minutes=15)
    outer_bar = bar(MONDAY).model_copy(
        update={"timeframe": "M15", "open_time": MONDAY - 2 * quarter, "high": 110.0, "low": 90.0}
    )
    inner_bar = bar(MONDAY).model_copy(update={"timeframe": "M15", "open_time": MONDAY - quarter})
    for candle in (outer_bar, inner_bar):
        await state.push_candle(candle)
    service = ForecastService(
        feeds=[SymbolFeed(symbol="XAUUSD", market="fx", timeframes=("M15",))],
        bus=FakeBus(),
        state=state,
        notifier=FakeNotifier(),
        service_settings=EXAMPLE_SETTINGS,
        clock=lambda: MONDAY,
    )
    await service.start()
    await service.stop()
    ((result,),) = service.notifier.groups
    (body,) = format_results([result])
    assert "QTE_EXAMPLE_INSIDE_BAR · M15" in body
    assert "Inside bar  90–110" in body


async def test_a_service_with_nothing_to_run_refuses_to_start(state, tmp_path):
    service = ForecastService(
        feeds=FEEDS,
        bus=FakeBus(),
        state=state,
        notifier=FakeNotifier(),
        service_settings=ForecastSettings(
            forecasts_dir=tmp_path, config_file=tmp_path / "forecast.toml"
        ),
    )
    with pytest.raises(RuntimeError, match="No forecast model to run"):
        await service.run_forever()


# ── The message ───────────────────────────────────────────────────────────


def ready(symbol: str, *lines: ForecastLine, note: str = "") -> ForecastResult:
    return ForecastResult(
        model="FVG",
        symbol=symbol,
        timeframe="H1",
        trigger=ForecastTrigger.SCHEDULE,
        state=ForecastState.READY,
        as_of=MONDAY,
        lines=lines,
        note=note,
    )


def test_a_message_shows_the_baseline_beside_the_probability():
    line = ForecastLine(**LEVEL, probability=0.72, baseline=0.71, detail="3.5 ATR <away>")
    (body,) = format_results([ready("XAUUSD", line), ready("US500")])
    assert "4010.2–4015.7  72% (any level 71%)" in body
    assert "3.5 ATR &lt;away&gt;" in body
    assert "US500" not in body


def test_a_close_with_nothing_to_report_is_not_a_message():
    assert format_results([ready("XAUUSD"), ready("US500")]) == []


def test_a_long_forecast_is_split_under_the_telegram_limit():
    line = ForecastLine(label="Gap", detail="&" * 300)
    results = [ready(f"SYMBOL{index}", *[line] * 4) for index in range(6)]
    bodies = format_results(results)
    assert len(bodies) > 1
    assert all(len(body) <= 4096 for body in bodies)


async def test_the_notifier_never_falls_back_to_the_broadcast_chat(monkeypatch):
    monkeypatch.setattr(settings.telegram, "broadcast_chat_ids", "-100")
    monkeypatch.setattr(settings.telegram, "private_chat_ids", "")
    assert ForecastNotifier("")._targets == []
    monkeypatch.setattr(settings.telegram, "private_chat_ids", "42")
    assert [target.chat_id for target in ForecastNotifier("")._targets] == ["42"]
    assert [target.chat_id for target in ForecastNotifier("7")._targets] == ["7"]


@pytest.mark.parametrize(("message_id", "delivered"), [("1", True), (None, False)])
async def test_a_send_telegram_refused_is_reported_as_undelivered(message_id, delivered):
    async def send_message(target, body):
        return message_id

    sink = SimpleNamespace(configured=True, send_message=send_message)
    notifier = ForecastNotifier("7", sink)
    assert await notifier.send([ready("XAUUSD", note="quiet week")]) is delivered


# ── qte-forecast --check ──────────────────────────────────────────────────


def test_the_check_prints_what_would_run(monkeypatch, capsys):
    monkeypatch.setattr(main, "forecast_settings", EXAMPLE_SETTINGS)
    monkeypatch.setattr(
        main,
        "configured_feeds",
        lambda: [SymbolFeed(symbol="XAUUSD", market="fx", timeframes=("M15",))],
    )
    assert main.check() == 0
    assert "QTE_EXAMPLE_INSIDE_BAR: M15 on XAUUSD; every candle close" in capsys.readouterr().out


def test_the_check_fails_on_what_would_not_run(monkeypatch, capsys, tmp_path):
    monkeypatch.setattr(main, "configured_feeds", lambda: FEEDS)
    monkeypatch.setattr(main, "forecast_settings", EXAMPLE_SETTINGS)
    assert main.check() == 1
    assert "would not start" in capsys.readouterr().out
    empty = ForecastSettings(forecasts_dir=tmp_path, config_file=tmp_path / "absent.toml")
    monkeypatch.setattr(main, "forecast_settings", empty)
    assert main.check() == 1
    assert "No forecast model" in capsys.readouterr().out
