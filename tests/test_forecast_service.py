"""The forecast service: when it runs a model, what it sends, and what it refuses."""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import threading
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest
from fakeredis.aioredis import FakeRedis
from test_database_namespaces import MemoryDatabase

from qte_forecast import main
from qte_forecast.forecast_loader import ForecastModel
from qte_forecast.forecast_plan import load_forecast_plan
from qte_forecast.service import ForecastService
from qte_forecast.settings import ForecastSettings
from qte_forecast.telegram import ForecastDelivery, ForecastNotifier, format_results
from qte_shared.cache import RedisState
from qte_shared.config import REPO_ROOT, settings
from qte_shared.db.forecasts import ForecastRepository
from qte_shared.forecasts import (
    ForecastLine,
    ForecastResult,
    ForecastState,
    ForecastTrigger,
    SymbolForecast,
)
from qte_shared.market_data_plan import SymbolFeed
from qte_shared.models import Candle, CandleClosedEvent
from qte_shared.notifications import SendReceipt, SendVerdict
from qte_shared.state_scope import MarketDataOrigin, StateScope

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
PNG_HEADER = b"\x89PNG"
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
    def __init__(self, *, delivers: bool = True, active: bool = False) -> None:
        super().__init__("")
        self.delivers = delivers
        self.is_active = active
        self.groups: list[list[ForecastResult]] = []
        self.pictures: list[bytes | None] = []

    @property
    def active(self) -> bool:
        return self.is_active

    async def send(self, forecasts, *, stopping=None):
        self.groups.append([result for forecast in forecasts for result in forecast.results])
        self.pictures += [forecast.image_png for forecast in forecasts]
        return ForecastDelivery("confirmed" if self.delivers else "failed")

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

    def __init__(
        self,
        state,
        private_models,
        *,
        notifier=None,
        now=MONDAY,
        feeds=FEEDS,
        database=None,
        **overrides,
    ):
        self.now = now
        overrides = {"group_seconds": 0.0, "model_timeout": 5.0, **overrides}
        if not isinstance(private_models, dict):
            private_models = {"FVG": private_models}
        models = {
            label: ForecastModel.read(label, private_model, Path("manifest.py"))
            for label, private_model in private_models.items()
        }
        super().__init__(
            planned=load_forecast_plan(Path("absent.toml"), models, feeds),
            feeds=feeds,
            bus=FakeBus(),
            state=state,
            notifier=notifier or FakeNotifier(),
            service_settings=ForecastSettings(**overrides),
            repository=ForecastRepository(database or MemoryDatabase()),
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


async def test_a_daily_model_runs_once_a_day_and_skips_the_weekend(state):
    private_model = model_class()
    private_model.schedule = {"trigger": "daily", "time": "00:00"}
    friday = MONDAY - timedelta(days=3)
    await store(state, friday - HOUR)
    service = ClockedService(state, private_model)
    # Friday 00:00 to 22:00, Sunday from 22:00 on, then Monday's first hours.
    closes = [friday + hours * HOUR for hours in range(23)]
    closes += [MONDAY + hours * HOUR for hours in range(-2, 4)]
    for closed_at in closes:
        service.now = closed_at
        await service.close_bar(bar(closed_at))
    assert [run.context.as_of for run in private_model.runs] == [friday, MONDAY]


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
    assert [run.context.as_of for run in private_model.runs] == [MONDAY + 5 * HOUR]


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
        assert "no answer within" in first["results"][0]["reason"]
        assert "previous run" in second["results"][0]["reason"]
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


async def test_an_announced_close_obeys_clock_tolerance(state):
    private_model = model_class()
    await store(state, MONDAY - HOUR)
    service = ClockedService(state, private_model, now=MONDAY - timedelta(seconds=30))
    await service.close_bar(bar(MONDAY))
    assert private_model.runs == []
    service.now = MONDAY - timedelta(seconds=5)
    await service.close_bar(bar(MONDAY))
    assert private_model.runs[0].context.as_of == MONDAY


async def test_unclosed_bars_cannot_trigger_a_run_or_displace_a_closed_revision(state):
    private_model = model_class()
    await store(state, MONDAY)
    service = ClockedService(state, private_model, now=MONDAY + HOUR)
    for moment in (MONDAY, MONDAY + HOUR):
        await service.close_bar(bar(moment, close=999).model_copy(update={"is_closed": False}))
    assert private_model.runs == []
    await service.ask(action="run", model="FVG", symbol="XAUUSD")
    assert private_model.runs[0].context.as_of == MONDAY
    assert private_model.runs[0].candles["close"].iloc[-1] == 200
    await service.catch_up()
    await service.settled()
    assert private_model.runs[-1].context.as_of == MONDAY


async def test_future_close_with_current_weekly_occurrence_is_ignored(state):
    private_model = model_class()
    await store(state, MONDAY)
    service = ClockedService(state, private_model)
    await service.close_bar(bar(MONDAY + HOUR))
    assert not private_model.runs


async def test_simulator_can_announce_a_close_ahead_of_wall_time(state):
    simulator = StateScope("dev", "dev", "simulator")
    state._scope = simulator
    private_model = model_class(schedule={"trigger": "candle_close"})
    service = ClockedService(state, private_model)
    service._scope = simulator
    for offset in (-1, 0, 1):
        candle = bar(MONDAY + offset * HOUR).model_copy(update={"origin": simulator.origin()})
        await state.push_candle(candle)
    await service.catch_up()
    await service.settled()
    assert private_model.runs[0].context.as_of == MONDAY + HOUR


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


async def test_independent_symbols_control_subscriptions_catch_up_and_manual_runs(
    state, tmp_path, caplog
):
    config_file = tmp_path / "forecast.toml"
    config_file.write_text(
        "[symbols]\nEURUSD = true\nXAUUSD = false\n[models.FVG]", encoding="utf-8"
    )
    private_model = model_class()
    service = ClockedService(state, private_model)
    service.planned = load_forecast_plan(config_file, {"FVG": service.planned[0].model}, FEEDS)
    await store(state, MONDAY, "XAUUSD")
    await service.start()
    try:
        assert set(service.bus.handlers) == {
            service.subjects.forecast_control(),
            service.subjects.candle_closed("EURUSD", "H1"),
        }
        assert "outside the local feed: EURUSD H1" in caplog.text
        assert not private_model.runs
        await service.close_bar(bar(MONDAY, "XAUUSD"))
        assert not private_model.runs
        for requested in ("all", "FVG"):
            reply = await service.ask(action="run", model=requested, symbol="XAUUSD")
            assert "not enabled for FVG" in reply["error"]
        reply = await service.ask(action="run", model="FVG", symbol="EURUSD")
        assert reply["results"][0]["state"] == "WARMING_UP"
        await store(state, MONDAY, "EURUSD")
        await service.catch_up()
        await service.settled()
        assert len(service.notifier.groups) == 1
        assert private_model.runs[0].context.symbol == "EURUSD"
        service.now += 2 * HOUR
        reply = await service.ask(action="run", model="all", symbol="eurusd")
        [result] = map(ForecastResult.model_validate, reply["results"])
        assert result.state is ForecastState.READY and result.stale
        assert result.provider == settings.state_scope.origin().provider
    finally:
        await service.stop()


async def test_explicit_empty_selection_keeps_control_available_without_candle_subscriptions(
    state, tmp_path
):
    config_file = tmp_path / "forecast.toml"
    config_file.write_text("symbols = []\n[models.FVG]", encoding="utf-8")
    service = ClockedService(state, model_class())
    service.planned = load_forecast_plan(config_file, {"FVG": service.planned[0].model}, FEEDS)
    await service.start()
    try:
        assert list(service.bus.handlers) == [service.subjects.forecast_control()]
        assert (await service.ask(action="models"))["models"][0]["symbols"] == []
        answer = await service.ask(action="run", model="FVG", symbol="XAUUSD")
        assert "enabled: none" in answer["error"]
    finally:
        await service.stop()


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


async def test_every_run_and_every_message_leaves_an_info_line(state, caplog):
    # Silence is a normal answer for a model that watches every close, so the log is the
    # only way to tell "ran and found nothing" from "never ran".
    caplog.set_level(logging.INFO, logger="qte_forecast.service")
    await store(state, MONDAY - HOUR)
    service = ClockedService(state, model_class())
    await service.close_bar(bar(MONDAY))
    lines = [record.getMessage() for record in caplog.records if record.levelno == logging.INFO]
    assert any("answered for the" in line and "XAUUSD" in line for line in lines)
    assert any("1 answer(s)" in line and "delivery" in line for line in lines)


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


async def test_a_finding_telegram_put_off_is_sent_again_not_asked_for_again(state, chat_pauses):
    """A pattern is reported at one close only; the next run has nothing to say."""
    private_model = model_class(schedule={"trigger": "candle_close"})
    sink = FakeSink(POSTPONED, POSTPONED)
    await store(state, MONDAY - HOUR)
    service = ClockedService(state, private_model, notifier=ForecastNotifier("7", sink))
    await service.close_bar(bar(MONDAY))
    assert len(private_model.runs) == 1
    assert [kind for kind, *_ in sink.sent] == ["text"] * 3
    # Delivered, so a restart does not send it a fourth time.
    restarted = ClockedService(state, private_model, notifier=ForecastNotifier("7", sink))
    await restarted.close_bar(bar(MONDAY))
    assert len(sink.sent) == 3


async def test_a_stopping_service_does_not_wait_to_send_again(state, monkeypatch):
    monkeypatch.setattr("qte_forecast.telegram.RESEND_PAUSES", (600.0,) * 3)
    sink = FakeSink(*[POSTPONED] * 9)
    await store(state, MONDAY - HOUR)
    service = ClockedService(state, model_class(), notifier=ForecastNotifier("7", sink))
    await service.on_candle(bar(MONDAY))
    while not sink.sent:
        await asyncio.sleep(0.01)
    service.request_stop()
    await asyncio.wait_for(service._digest.close(), timeout=2)
    assert len(sink.sent) == 2


async def test_two_closes_at_once_leave_the_newer_one_marked(state):
    """A backlog closes two bars together, and the first message is the slow one."""

    class SlowFirstNotifier(FakeNotifier):
        async def send(self, forecasts, *, stopping=None):
            if not self.groups:
                self.groups.append([result for sent in forecasts for result in sent.results])
                await asyncio.sleep(0.05)
                return ForecastDelivery("confirmed")
            return await super().send(forecasts)

    private_model = model_class(schedule={"trigger": "candle_close"})
    newest = await store(state, MONDAY + HOUR)
    service = ClockedService(
        state, private_model, notifier=SlowFirstNotifier(), now=MONDAY + HOUR, group_seconds=0.01
    )
    for closed in (bar(MONDAY), newest):
        service.now = closed.open_time + HOUR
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


SCENARIO = {"label": "Touched", "price": 206.0, "probability": 0.4, "baseline": 0.41}


def with_chart(self, candles, context):
    return {"lines": [LEVEL], "chart": {"title": "Gap above", "scenarios": [SCENARIO]}}


async def test_a_chart_is_drawn_for_the_chat_and_left_out_of_the_record(state):
    await store(state, MONDAY - HOUR)
    notifier = FakeNotifier(active=True)
    service = ClockedService(state, model_class(answer=with_chart), notifier=notifier)
    await service.close_bar(bar(MONDAY))
    [picture] = notifier.pictures
    assert picture.startswith(PNG_HEADER)
    [stored] = await state.get_forecasts("XAUUSD")
    assert "image_png" not in stored
    # By hand it travels in the reply, for the bot to send.
    reply = await service.ask(action="run", model="FVG", symbol="XAUUSD")
    assert base64.b64decode(reply["image_png"]).startswith(PNG_HEADER)


async def test_a_chart_that_cannot_be_drawn_does_not_cost_the_forecast(state, monkeypatch):
    def broken(*_):
        raise ValueError("no such font")

    monkeypatch.setattr("qte_forecast.service.render_forecast_board", broken)
    await store(state, MONDAY - HOUR)
    notifier = FakeNotifier(active=True)
    service = ClockedService(state, model_class(answer=with_chart), notifier=notifier)
    await service.close_bar(bar(MONDAY))
    assert notifier.pictures == [None]
    assert (await service.ask(action="run", model="FVG", symbol="XAUUSD"))["image_png"] is None


# ── What one message holds ────────────────────────────────────────────────

BOTH = ("M15", "H1")
TWO_TIMEFRAMES = [
    SymbolFeed(symbol=symbol, market="fx", timeframes=BOTH) for symbol in ("XAUUSD", "US500")
]


@pytest.fixture
def boards(monkeypatch) -> list[list[tuple[str, str, str]]]:
    """The charts of every picture drawn, as ``(model, symbol, timeframe)``."""
    drawn_boards: list[list[tuple[str, str, str]]] = []

    def draw(answers, display_zone):
        assert all(answer.candles for answer in answers)
        results = [answer.result for answer in answers]
        drawn_boards.append([(entry.model, entry.symbol, entry.timeframe) for entry in results])
        return PNG_HEADER

    monkeypatch.setattr("qte_forecast.service.render_forecast_board", draw)
    return drawn_boards


async def monday_closes(state: RedisState) -> list[Candle]:
    """The M15 and H1 bars of both symbols that close at Monday 00:00, after their history."""
    quarter = timedelta(minutes=15)
    closes = []
    for symbol in ("XAUUSD", "US500"):
        for back in range(8, 0, -1):
            candle = bar(MONDAY, symbol).model_copy(
                update={"timeframe": "M15", "open_time": MONDAY - back * quarter}
            )
            await state.push_candle(candle)
        closes += [candle, await store(state, MONDAY, symbol)]
    return closes


async def test_a_model_that_watches_every_close_sends_each_finding_by_itself(state, boards):
    shapes = model_class(answer=with_chart, schedule={"trigger": "candle_close"}, timeframes=BOTH)
    notifier = FakeNotifier(active=True)
    # Nothing waits for the other symbols: this would hold a weekly run for ten minutes.
    service = ClockedService(
        state, shapes, notifier=notifier, feeds=TWO_TIMEFRAMES, group_seconds=600.0
    )
    for candle in await monday_closes(state):
        await service.on_candle(candle)
    await asyncio.wait_for(service.settled(), timeout=2)
    found = [[(result.symbol, result.timeframe) for result in group] for group in notifier.groups]
    assert found == [[("XAUUSD", "M15")], [("XAUUSD", "H1")], [("US500", "M15")], [("US500", "H1")]]
    assert len(notifier.pictures) == 4 and all(len(board) == 1 for board in boards)


async def test_a_weekly_run_is_one_message_with_a_picture_for_each_symbol(state, boards):
    gaps = model_class(answer=with_chart, timeframes=BOTH)
    notifier = FakeNotifier(active=True)
    service = ClockedService(
        state, gaps, notifier=notifier, feeds=TWO_TIMEFRAMES, group_seconds=0.05
    )
    for candle in await monday_closes(state):
        await service.on_candle(candle)
    await service.settled()
    [group] = notifier.groups
    assert [(result.symbol, result.timeframe) for result in group] == [
        ("US500", "H1"),
        ("US500", "M15"),
        ("XAUUSD", "H1"),
        ("XAUUSD", "M15"),
    ]
    assert boards == [
        [("FVG", "US500", "H1"), ("FVG", "US500", "M15")],
        [("FVG", "XAUUSD", "H1"), ("FVG", "XAUUSD", "M15")],
    ]
    assert notifier.pictures == [PNG_HEADER] * 2


async def test_schedules_of_one_model_share_a_message_when_they_meet(state):
    schedules = [
        {"timeframes": ["M15"], "trigger": "daily"},
        {"timeframes": ["H1"], "trigger": "weekly"},
    ]
    gaps = model_class(schedule=schedules, timeframes=BOTH)
    service = ClockedService(state, gaps, feeds=TWO_TIMEFRAMES, group_seconds=0.05)
    for candle in await monday_closes(state):
        await service.on_candle(candle)
    await service.settled()
    [monday] = service.notifier.groups
    assert {result.timeframe for result in monday} == {"M15", "H1"}
    # On Tuesday only the daily one is due.
    service.now = MONDAY + timedelta(days=1)
    quarter = bar(service.now).model_copy(
        update={"timeframe": "M15", "open_time": service.now - timedelta(minutes=15)}
    )
    await state.push_candle(quarter)
    await service.on_candle(quarter)
    await service.on_candle(bar(service.now))
    await service.settled()
    assert [result.timeframe for result in service.notifier.groups[-1]] == ["M15"]
    assert len(service.notifier.groups) == 2


async def test_every_model_can_be_asked_about_a_symbol_at_once(state, boards):
    shapes = model_class(answer=with_chart, timeframes=BOTH)
    silent = model_class(answer=lambda *_: None)
    service = ClockedService(state, {"GAPS": silent, "SHAPES": shapes}, feeds=TWO_TIMEFRAMES)
    await monday_closes(state)

    async def asked(**command) -> list[tuple[str, str]]:
        reply = await service.ask(action="run", symbol="XAUUSD", **command)
        return [(result["model"], result["timeframe"]) for result in reply["results"]]

    assert await asked(model="ALL") == [("GAPS", "H1"), ("SHAPES", "M15"), ("SHAPES", "H1")]
    # Only what has a chart is drawn.
    assert boards == [[("SHAPES", "XAUUSD", "M15"), ("SHAPES", "XAUUSD", "H1")]]
    # A model that does not support the timeframe named is left out.
    assert await asked(model="all", timeframe="M15") == [("SHAPES", "M15")]
    assert await asked(model="shapes") == [("SHAPES", "M15"), ("SHAPES", "H1")]
    for command, reason in (
        ({"timeframe": "H4"}, "GAPS only supports H1; SHAPES only supports M15, H1"),
        ({"params": {"min_gap": 1}}, "name one model to set its parameters"),
    ):
        reply = await service.ask(action="run", model="all", symbol="XAUUSD", **command)
        assert reply["error"] == reason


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
    [result] = map(ForecastResult.model_validate, reply["results"])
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
    ("market", "elapsed", "stale"),
    [("fx", 24, False), ("crypto", 24, True), ("fx", 49, False), ("fx", 50, True)],
)
async def test_manual_freshness_tracks_expected_market_closes(state, market, elapsed, stale):
    friday = MONDAY - 50 * HOUR
    await store(state, friday)
    configured = [SymbolFeed(symbol="XAUUSD", market=market, timeframes=("H1",))]
    service = ClockedService(state, model_class(), feeds=configured, now=friday + elapsed * HOUR)
    reply = await service.ask(action="run", model="FVG", symbol="XAUUSD")
    [result] = map(ForecastResult.model_validate, reply["results"])
    assert result.as_of == friday and result.stale is stale
    assert result.provider == settings.state_scope.origin().provider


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


async def test_windows_signal_fallback_requests_stop_and_restores_handlers(monkeypatch):
    event_loop = asyncio.get_running_loop()
    previous = {main.signal.SIGINT: object(), main.signal.SIGTERM: object()}
    handlers = previous.copy()
    stopped = asyncio.Event()

    def unsupported(*arguments):
        raise NotImplementedError

    def install(signal_number, handler):
        original = handlers[signal_number]
        handlers[signal_number] = handler
        return original

    async def run_service():
        handlers[main.signal.SIGINT](main.signal.SIGINT, None)
        await asyncio.wait_for(stopped.wait(), timeout=1)

    monkeypatch.setattr(event_loop, "add_signal_handler", unsupported)
    monkeypatch.setattr(main.signal, "signal", install)
    monkeypatch.setattr(main, "configure_logging", lambda **options: None)
    service = SimpleNamespace(request_stop=stopped.set, run_forever=run_service)
    monkeypatch.setattr(main, "ForecastService", lambda: service)
    await main.main()
    assert handlers == previous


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


def test_a_note_every_symbol_shares_is_said_once_per_message():
    line = ForecastLine(label="Gap", detail="3.5 ATR away")
    noted = [ready(symbol, line, note="touched <within> a week") for symbol in ("US30", "XAUUSD")]
    (body,) = format_results(noted)
    assert body.count("touched &lt;within&gt; a week") == 1
    assert body.endswith("a week")
    # A note of its own stays under the symbol it is about.
    (body,) = format_results([*noted, ready("XAGUSD", line, note="holiday")])
    assert body.count("touched &lt;within&gt; a week") == 2
    assert body.endswith("holiday")


def test_several_timeframes_are_named_where_each_speaks():
    line = ForecastLine(label="Gap")
    found = [
        ready(symbol, line, note=f"touched within {bars} bars").model_copy(
            update={"timeframe": timeframe}
        )
        for symbol in ("US500", "XAUUSD")
        for timeframe, bars in (("H4", 30), ("H1", 115))
    ]
    (body,) = format_results(found)
    assert body.splitlines()[0].endswith("FVG · H4/H1")
    assert "US500 H4 · 2026-12-21 00:00 UTC" in body and "XAUUSD H1 · " in body
    assert body.endswith("\nH4: touched within 30 bars\nH1: touched within 115 bars")


def test_a_shared_note_of_any_length_leaves_room_for_the_findings():
    line = ForecastLine(label="Gap", detail="&" * 300)
    results = [ready(f"SYMBOL{index}", *[line] * 4, note="&" * 1000) for index in range(6)]
    bodies = format_results(results)
    assert all(len(body) <= 4096 and "Gap" in body for body in bodies)
    assert all(f"SYMBOL{index}" in "".join(bodies) for index in range(6))


async def test_the_notifier_never_falls_back_to_the_broadcast_chat(monkeypatch):
    monkeypatch.setattr(settings.telegram, "broadcast_chat_ids", "-100")
    monkeypatch.setattr(settings.telegram, "private_chat_ids", "")
    assert ForecastNotifier("")._targets == []
    monkeypatch.setattr(settings.telegram, "private_chat_ids", "42")
    assert [target.chat_id for target in ForecastNotifier("")._targets] == ["42"]
    assert [target.chat_id for target in ForecastNotifier("7")._targets] == ["7"]


TAKEN = SendReceipt(SendVerdict.TAKEN, message_id="11")
POSTPONED = SendReceipt(SendVerdict.POSTPONED)
REFUSED = SendReceipt(SendVerdict.REFUSED)
UNKNOWN = SendReceipt(SendVerdict.UNKNOWN)


class FakeSink:
    """A chat that answers with *receipts* in turn, and then takes everything."""

    configured = True

    def __init__(self, *receipts: SendReceipt) -> None:
        self.receipts = list(receipts)
        self.sent: list[tuple] = []

    def _answer(self, *posted) -> SendReceipt:
        self.sent.append(posted)
        return self.receipts.pop(0) if self.receipts else TAKEN

    async def post_message(self, target, body):
        return self._answer("text", body, target.chat_id)

    async def post_photo(self, target, image_png, caption):
        return self._answer("photo", caption, target.chat_id)

    async def post_album(self, target, pictures, *, reply_to_message_id):
        return self._answer("album", [caption for caption, _ in pictures], reply_to_message_id)

    @property
    def kinds(self) -> list[str]:
        return [posted[0] for posted in self.sent]


@pytest.fixture
def chat_pauses(monkeypatch) -> list[float]:
    """The pauses a notifier made, none of which takes any time."""
    pauses: list[float] = []

    async def no_wait(awaited, timeout):
        awaited.close()
        pauses.append(timeout)
        raise TimeoutError

    monkeypatch.setattr(
        "qte_forecast.telegram.asyncio",
        SimpleNamespace(wait_for=no_wait, Event=asyncio.Event),
    )
    return pauses


def drawn(symbol: str, detail: str = "near") -> SymbolForecast:
    found = ready(symbol, ForecastLine(label="Gap", detail=detail))
    return SymbolForecast(symbol, (found,), b"png")


async def test_one_picture_carries_its_text_as_the_caption():
    sink = FakeSink()
    quiet = SymbolForecast("US500", (ready("US500"),))
    assert await ForecastNotifier("7", sink).send([drawn("XAUUSD"), quiet])
    [(kind, caption, _)] = sink.sent
    assert kind == "photo"
    assert caption.startswith("<pre>") and "XAUUSD" in caption


@pytest.mark.parametrize(
    ("sink", "detail", "kinds"),
    [
        (FakeSink(REFUSED), "near", ["photo", "text"]),
        # Too long for a caption, so the picture follows the text.
        (FakeSink(), "&" * 399, ["text", "album"]),
    ],
)
async def test_a_picture_that_cannot_carry_the_text_does_not_cost_it(sink, detail, kinds):
    delivery = await ForecastNotifier("7", sink).send([drawn("XAUUSD", detail)])
    assert delivery.suppress_replay
    assert delivery.status == ("partial" if kinds[0] == "photo" else "confirmed")
    assert sink.kinds == kinds


async def test_many_pictures_follow_one_text_as_albums_of_ten():
    sink = FakeSink()
    symbols = [f"SYMBOL{index}" for index in range(12)]
    assert await ForecastNotifier("7", sink).send([drawn(symbol) for symbol in symbols])
    text, first, second = sink.sent
    assert text[0] == "text"
    assert (len(first[1]), len(second[1])) == (10, 2)
    assert first[2] == second[2] == "11"


# ── Sending again ─────────────────────────────────────────────────────────


async def test_a_picture_put_off_is_sent_again_as_a_picture(chat_pauses):
    busy = SendReceipt(SendVerdict.POSTPONED, wait_seconds=33.0)
    endless = SendReceipt(SendVerdict.POSTPONED, wait_seconds=900.0)
    sink = FakeSink(busy, endless)
    assert await ForecastNotifier("7", sink).send([drawn("XAUUSD")])
    assert sink.kinds == ["photo"] * 3
    # What Telegram asked for, but never longer than the others are worth holding up.
    assert chat_pauses == [33.0, 60.0]


async def test_a_message_whose_answer_was_lost_is_not_shown_twice(chat_pauses):
    sink = FakeSink(UNKNOWN)
    delivery = await ForecastNotifier("7", sink).send([drawn("XAUUSD")])
    assert not delivery and delivery.suppress_replay and delivery.status == "unknown"
    assert sink.kinds == ["photo"]
    assert chat_pauses == []


async def test_only_the_chat_that_lacks_it_is_sent_it_again(chat_pauses):
    sink = FakeSink(TAKEN, POSTPONED)
    assert await ForecastNotifier("7,8", sink).send([drawn("XAUUSD")])
    assert [chat_id for _, _, chat_id in sink.sent] == ["7", "8", "8"]


async def test_a_refused_album_falls_back_to_individual_pictures(chat_pauses):
    recorder = FakeSink(TAKEN, REFUSED, TAKEN, POSTPONED, TAKEN)
    delivery = await ForecastNotifier("7", recorder).send([drawn("US500"), drawn("XAUUSD")])
    assert delivery.status == "confirmed"
    assert [posted[1] for posted in recorder.sent[1:]] == [
        ["US500", "XAUUSD"],
        ["US500"],
        ["XAUUSD"],
        ["XAUUSD"],
    ]
    assert all(posted[2] == "11" for posted in recorder.sent[1:])
    assert recorder.kinds.count("text") == 1
    assert delivery.receipts["7"]["media:XAUUSD"]["message_ids"] == ["11"]


@pytest.mark.parametrize(
    ("outcomes", "status", "attempts"),
    [
        ((TAKEN, UNKNOWN), "unknown", 2),
        ((TAKEN, REFUSED, REFUSED, TAKEN), "partial", 4),
        ((TAKEN, POSTPONED, POSTPONED, POSTPONED, POSTPONED), "partial", 5),
    ],
)
async def test_incomplete_album_is_recorded_without_replaying_the_text(
    state, boards, chat_pauses, outcomes, status, attempts, caplog
):
    recorder = FakeSink(*outcomes)
    notifier = ForecastNotifier("7", recorder)
    private_model = model_class(answer=with_chart, timeframes=BOTH)
    service = ClockedService(
        state, private_model, notifier=notifier, feeds=TWO_TIMEFRAMES, group_seconds=600
    )
    for candle in await monday_closes(state):
        await service.on_candle(candle)
    await service._digest.close()
    assert len(recorder.sent) == attempts
    assert recorder.kinds.count("text") == 1
    assert "Forecast delivery" in caplog.text
    for symbol in ("XAUUSD", "US500"):
        for timeframe in BOTH:
            series = f"FVG:{symbol}:{timeframe}"
            assert await state.get_flag(f"forecast:answered:{series}") is None
            stored = await state.get_flag(f"forecast:delivery:{series}")
            assert stored["status"] == status
            assert stored["receipts"]["7"]["text:1"]["message_ids"] == ["11"]
    restarted = ClockedService(state, private_model, notifier=notifier, feeds=TWO_TIMEFRAMES)
    await restarted.catch_up()
    await restarted.settled()
    assert len(recorder.sent) == attempts


async def test_a_failed_second_destination_cannot_be_hidden_by_the_first():
    recorder = FakeSink(TAKEN, REFUSED, REFUSED)
    delivery = await ForecastNotifier("7,8_22", recorder).send([drawn("XAUUSD")])
    assert not delivery and delivery.status == "partial" and delivery.suppress_replay
    assert delivery.receipts["7"]["photo:XAUUSD"]["verdict"] == "TAKEN"
    assert delivery.receipts["8_22"]["text:1"]["verdict"] == "REFUSED"


async def test_a_missing_rendered_chart_is_reported(state, monkeypatch):
    monkeypatch.setattr("qte_forecast.service.charts_available", lambda: False)
    recorder = FakeSink()
    service = ClockedService(
        state, model_class(answer=with_chart), notifier=ForecastNotifier("7", recorder)
    )
    await store(state, MONDAY - HOUR)
    await service.close_bar(bar(MONDAY))
    stored = await state.get_flag("forecast:delivery:FVG:XAUUSD:H1")
    assert recorder.kinds == ["text"]
    assert stored["status"] == "partial" and stored["missing_charts"] == ["XAUUSD"]
    assert await state.get_flag("forecast:answered:FVG:XAUUSD:H1") is None


async def test_only_the_part_that_is_missing_is_sent_again(chat_pauses):
    line = ForecastLine(label="Gap", detail="x" * 300)
    forecasts = [
        SymbolForecast(symbol, (ready(symbol, *[line] * 5),), b"png")
        for symbol in ("US30", "US500", "XAUUSD")
    ]
    first, second = format_results([result for entry in forecasts for result in entry.results])
    sink = FakeSink(TAKEN, POSTPONED, TAKEN, POSTPONED)
    assert await ForecastNotifier("7", sink).send(forecasts)
    assert sink.kinds == ["text", "text", "text", "album", "album"]
    assert [posted[1] for posted in sink.sent[:3]] == [first, second, second]


async def test_what_telegram_will_never_take_is_given_up_at_once(chat_pauses):
    sink = FakeSink(REFUSED, REFUSED)
    delivery = await ForecastNotifier("7", sink).send([drawn("XAUUSD")])
    assert not delivery and delivery.status == "refused" and delivery.suppress_replay
    assert sink.kinds == ["photo", "text"]
    assert chat_pauses == []


async def test_a_chat_that_keeps_putting_it_off_is_given_up_after_the_last_pause(chat_pauses):
    sink = FakeSink(*[POSTPONED] * 9)
    assert not await ForecastNotifier("7", sink).send([drawn("XAUUSD")])
    assert sink.kinds == ["photo"] * 4
    assert chat_pauses == [20.0, 40.0, 60.0]


# ── qte-forecast --check ──────────────────────────────────────────────────


def test_the_check_prints_what_would_run(monkeypatch, capsys):
    monkeypatch.setattr(main, "forecast_settings", EXAMPLE_SETTINGS)
    monkeypatch.setattr(
        main,
        "configured_feeds",
        lambda config_file: [SymbolFeed(symbol="XAUUSD", market="fx", timeframes=("M15",))],
    )
    assert main.check() == 0
    assert "QTE_EXAMPLE_INSIDE_BAR: M15 on XAUUSD; every candle close" in capsys.readouterr().out


def test_check_warns_but_accepts_explicit_symbols_without_ingestion_metadata(
    monkeypatch, capsys, tmp_path
):
    def unavailable(*arguments):
        raise ValueError("Missing market metadata")

    monkeypatch.setattr(type(settings.engine), "resolve_subscriptions", unavailable)
    monkeypatch.setattr(main, "forecast_settings", EXAMPLE_SETTINGS)
    assert main.check() == 0
    assert "outside the local feed: XAUUSD M15" in capsys.readouterr().out
    with pytest.raises(ValueError, match="Missing market metadata"):
        main.configured_feeds(tmp_path / "absent.toml")


def test_the_check_fails_on_what_would_not_run(monkeypatch, capsys, tmp_path):
    monkeypatch.setattr(main, "configured_feeds", lambda config_file: FEEDS)
    config_file = tmp_path / "forecast.toml"
    config_file.write_text(
        '[models.QTE_EXAMPLE_INSIDE_BAR]\ntimeframes = ["M15"]', encoding="utf-8"
    )
    monkeypatch.setattr(
        main, "forecast_settings", EXAMPLE_SETTINGS.model_copy(update={"config_file": config_file})
    )
    assert main.check() == 1
    assert "would not start" in capsys.readouterr().out
    empty = ForecastSettings(forecasts_dir=tmp_path, config_file=tmp_path / "absent.toml")
    monkeypatch.setattr(main, "forecast_settings", empty)
    assert main.check() == 1
    assert "No forecast model" in capsys.readouterr().out
