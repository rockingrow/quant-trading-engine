"""An entry too old for the broker is refused here, where it can be recorded.

The broker drops a ``LONG``/``SHORT`` stamped more than ``SIGNAL_MAX_AGE_SECONDS``
from its clock and does not tell the producer, so one sent late was recorded as
``sent`` and left the runner managing a position no account held. Three routes
could send one: a bar caught up late, a delayed tick, and an outbox row recovered
long after it was staged. Closes have no age limit on either side.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from test_runner_delivery import RecordingSignals, _runner, _slot
from test_runner_safety import pending_signal

from qte_shared.config import settings
from qte_shared.models import Candle, SignalAction, Tick, TickEvent
from qte_shared.strategies.strategy_base import SignalIntent
from qte_strategy_engine.settings import RunnerSettings, runner_settings

BAR_LENGTH = timedelta(minutes=15)
#: ``SIGNAL_MAX_AGE_SECONDS`` as algo-trading-broker ships it.
BROKER_ENTRY_LIMIT = 60.0


@pytest.fixture(autouse=True)
def live_book_with_the_shipped_limit(monkeypatch):
    """A live scope over test doubles, and the default the rest of the suite turns off."""
    monkeypatch.setattr(settings, "env", "prod")
    monkeypatch.setattr(settings.state_config, "execution_mode", "live")
    monkeypatch.setattr(runner_settings, "entry_max_age", shipped_default("entry_max_age"))


def shipped_default(field_name: str) -> float:
    return RunnerSettings.model_fields[field_name].default


def seconds_ago(seconds: float) -> datetime:
    return datetime.now(UTC) - timedelta(seconds=seconds)


def entry_intent() -> SignalIntent:
    return SignalIntent(action=SignalAction.LONG, price=2334.50, sl=2329.50)


def bar_closed(seconds: float) -> Candle:
    return Candle(
        origin=settings.state_scope.origin(),
        symbol="XAUUSD",
        timeframe="M15",
        open_time=seconds_ago(seconds) - BAR_LENGTH,
        open=2334.0,
        high=2335.0,
        low=2333.0,
        close=2334.5,
        tick_count=5,
    )


def live_runner(monkeypatch, *, on_bar=None, on_tick=None):
    """A delivering runner with one started slot whose strategy answers as told."""
    runner, strategy_slot = _runner(), _slot()
    runner.slots = [strategy_slot]
    strategy_slot.started = True

    async def remember(*arguments):
        return None

    monkeypatch.setattr(runner.state, "set_decided_open_time", remember, raising=False)
    monkeypatch.setattr(
        strategy_slot.strategy, "on_candle_closed", lambda candles_frame, context: on_bar
    )
    monkeypatch.setattr(strategy_slot.strategy, "on_tick", lambda last_price, context: on_tick)
    return runner, strategy_slot


def assert_refused(runner, strategy_slot, outbox_row) -> None:
    assert runner.sink.delivery_ids == [], "nothing reaches the broker"
    assert outbox_row.delivery_status == "failed"
    assert "QTE_RUNNER__ENTRY_MAX_AGE" in outbox_row.delivery_error
    assert strategy_slot.factory.open_cycles("XAUUSD") == ()
    assert runner.state.held == {} and runner.positions.held == {}
    assert strategy_slot.key not in runner.delivery.uncertain_pairs, "the next bar may trade"


def test_the_shipped_limit_leaves_the_broker_time_to_take_the_entry():
    assert 0 < shipped_default("entry_max_age") <= BROKER_ENTRY_LIMIT - 10


async def test_an_entry_decided_on_a_bar_caught_up_late_is_refused(monkeypatch):
    runner, strategy_slot = live_runner(monkeypatch, on_bar=entry_intent())
    await runner.history.feed_if_current(strategy_slot, bar_closed(90))
    assert_refused(runner, strategy_slot, runner.signals.pending[0])


async def test_an_entry_on_a_delayed_tick_is_refused(monkeypatch):
    runner, strategy_slot = live_runner(monkeypatch, on_tick=entry_intent())
    delayed_tick = Tick(
        symbol="XAUUSD", ts=seconds_ago(300), last=2334.5, origin=settings.state_scope.origin()
    )
    tick_event = TickEvent(symbol="XAUUSD", tick=delayed_tick)
    await runner.decisions.on_tick_message(
        SimpleNamespace(data=tick_event.model_dump_json().encode())
    )
    assert_refused(runner, strategy_slot, runner.signals.pending[0])


def staged_entry(strategy_slot, *, status: str, stamped_ago: float):
    staged_row = pending_signal(strategy_slot, status=status, created_at=seconds_ago(stamped_ago))
    staged_row.payload = json.loads(json.dumps(staged_row.payload, default=str))
    staged_row.payload["payload"]["timestamp"] = seconds_ago(stamped_ago).isoformat()
    return staged_row


async def test_a_prepared_entry_recovered_too_late_is_refused(monkeypatch):
    runner, strategy_slot = live_runner(monkeypatch)
    staged_row = staged_entry(strategy_slot, status="prepared", stamped_ago=600)
    runner.signals = RecordingSignals([staged_row])
    await runner.delivery.recover_pending_deliveries()
    assert_refused(runner, strategy_slot, staged_row)


async def test_a_late_retry_of_an_ambiguous_entry_stays_blocked(monkeypatch):
    """The first attempt may have been taken, so refusing the retry settles nothing."""
    monkeypatch.setattr(runner_settings, "delivery_retry_max_age", 120)
    runner, strategy_slot = live_runner(monkeypatch)
    staged_row = staged_entry(strategy_slot, status="unknown", stamped_ago=90)
    runner.signals = RecordingSignals([staged_row])
    await runner.delivery.recover_pending_deliveries()
    assert runner.sink.delivery_ids == []
    assert staged_row.delivery_status == "unknown"
    assert strategy_slot.key in runner.delivery.uncertain_pairs


async def test_a_current_entry_is_sent(monkeypatch):
    runner, strategy_slot = live_runner(monkeypatch, on_bar=entry_intent())
    await runner.history.feed_if_current(strategy_slot, bar_closed(5))
    assert len(runner.sink.delivery_ids) == 1
    assert runner.signals.pending[0].delivery_status == "sent"
    assert len(strategy_slot.factory.open_cycles("XAUUSD")) == 1


async def test_zero_turns_the_limit_off(monkeypatch):
    monkeypatch.setattr(runner_settings, "entry_max_age", 0)
    runner, strategy_slot = live_runner(monkeypatch, on_bar=entry_intent())
    await runner.history.feed_if_current(strategy_slot, bar_closed(90))
    assert runner.signals.pending[0].delivery_status == "sent"


async def test_a_close_decided_just_as_late_still_goes_out(monkeypatch):
    runner, strategy_slot = live_runner(monkeypatch)
    await runner.emit(strategy_slot, entry_intent(), 2334.50, datetime.now(UTC))
    flat_intent = SignalIntent(action=SignalAction.FLAT)
    monkeypatch.setattr(
        strategy_slot.strategy, "on_candle_closed", lambda candles_frame, context: flat_intent
    )
    await runner.history.feed_if_current(strategy_slot, bar_closed(90))
    assert len(runner.sink.delivery_ids) == 2, "the entry, then its close"
    assert [staged_row.delivery_status for staged_row in runner.signals.pending] == ["sent", "sent"]
    assert strategy_slot.factory.open_cycles("XAUUSD") == ()


async def test_the_paper_book_refuses_what_the_live_one_would(monkeypatch):
    monkeypatch.setattr(settings.state_config, "execution_mode", "shadow")
    runner, strategy_slot = live_runner(monkeypatch, on_bar=entry_intent())
    runner.sink.shadow_mode = True
    await runner.history.feed_if_current(strategy_slot, bar_closed(90))
    assert_refused(runner, strategy_slot, runner.signals.pending[0])
