"""A signal whose acknowledgement was lost is sent again, within a limit.

One timed-out PubAck used to leave the row ``unknown`` and its pair blocked until
an operator acted, and a blocked pair is one whose strategy is never asked for the
exit of the position it holds. algo-trading-broker recognises an unchanged payload
by its content, so a second copy opens no second trade; the outbox therefore
resends one inside a window, shorter for an entry than for a close.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest
from test_runner_delivery import AcceptingSink, RecordingSignals, _runner, _slot

from qte_shared.config import settings
from qte_shared.models import SignalAction
from qte_shared.strategies.strategy_base import SignalIntent
from qte_strategy_engine.broker_sink import DeliveryResult, authenticated_signal
from qte_strategy_engine.settings import RunnerSettings, runner_settings

WINDOWS = ("delivery_retry_max_age", "close_retry_max_age", "entry_max_age")


@pytest.fixture(autouse=True)
def live_book_with_the_shipped_windows(monkeypatch):
    monkeypatch.setattr(settings, "env", "prod")
    monkeypatch.setattr(settings.state_config, "execution_mode", "live")
    for field_name in WINDOWS:
        monkeypatch.setattr(runner_settings, field_name, shipped_default(field_name))


def shipped_default(field_name: str) -> float:
    return RunnerSettings.model_fields[field_name].default


class LossySink(AcceptingSink):
    """Takes every signal; the answers listed in *outcomes* are given first."""

    def __init__(self, *outcomes: str) -> None:
        super().__init__()
        self.outcomes = list(outcomes)
        self.bodies: list[dict] = []

    async def send(self, signal, *, delivery_id=None):
        self.delivery_ids.append(delivery_id)
        body = authenticated_signal(signal, "secret")
        self.bodies.append(json.loads(json.dumps(body, default=str)))
        outcome = self.outcomes.pop(0) if self.outcomes else "sent"
        return DeliveryResult(status=outcome, transport="nats")


class StoredAsJson(RecordingSignals):
    """Hands a row's payload back the way Postgres does: through JSON."""

    async def stage_signal(self, signal, **delivery):
        delivery_id = await super().stage_signal(signal, **delivery)
        self.pending[-1].payload = json.loads(json.dumps(self.pending[-1].payload, default=str))
        return delivery_id


def holding_runner(*outcomes: str):
    runner, strategy_slot = _runner(sink=LossySink(*outcomes)), _slot()
    runner.signals = StoredAsJson()
    runner.slots = [strategy_slot]
    return runner, strategy_slot


async def enter(runner, strategy_slot) -> None:
    await runner.emit(
        strategy_slot,
        SignalIntent(action=SignalAction.LONG, price=2334.5, sl=2329.5, tp1_percent=30.0),
        2334.5,
        datetime.now(UTC),
    )


async def leave(runner, strategy_slot, action=SignalAction.FLAT) -> None:
    await runner.emit(strategy_slot, SignalIntent(action=action), 2340.0, datetime.now(UTC))


def staged_ago(row, seconds: float) -> None:
    row.created_at = datetime.now(UTC) - timedelta(seconds=seconds)


def test_the_shipped_windows():
    assert shipped_default("delivery_retry_max_age") == 60.0
    assert shipped_default("close_retry_max_age") == 3600.0


@pytest.mark.parametrize("action", [SignalAction.FLAT, SignalAction.R_SL, SignalAction.TP1])
async def test_a_close_whose_answer_was_lost_goes_out_again_unchanged(action):
    runner, strategy_slot = holding_runner("sent", "unknown")
    await enter(runner, strategy_slot)
    await leave(runner, strategy_slot, action)
    assert strategy_slot.key in runner.delivery.uncertain_pairs

    await runner.delivery.recover_pending_deliveries()

    assert strategy_slot.key not in runner.delivery.uncertain_pairs, "the next bar may decide"
    assert runner.signals.pending[-1].delivery_status == "sent"
    first_copy, second_copy = runner.sink.bodies[1:]
    assert second_copy == first_copy, "one different field is a new signal to the broker"
    assert runner.sink.delivery_ids[1] == runner.sink.delivery_ids[2]
    still_open = strategy_slot.factory.open_cycles("XAUUSD")
    assert bool(still_open) is (action is SignalAction.TP1)


async def test_an_entry_whose_answer_was_lost_opens_one_cycle():
    runner, strategy_slot = holding_runner("unknown")
    await enter(runner, strategy_slot)
    assert strategy_slot.factory.open_cycles("XAUUSD") == ()

    await runner.delivery.recover_pending_deliveries()
    await runner.delivery.recover_pending_deliveries()

    assert len(strategy_slot.factory.open_cycles("XAUUSD")) == 1
    assert runner.sink.bodies[0] == runner.sink.bodies[1]
    assert len(runner.sink.delivery_ids) == 2, "a settled row is not sent a third time"
    assert strategy_slot.key not in runner.delivery.uncertain_pairs


async def test_a_close_is_retried_until_the_broker_answers():
    """``failed`` is a broker that is away: it does not settle the first copy."""
    runner, strategy_slot = holding_runner("sent", "unknown", "failed", "unknown")
    await enter(runner, strategy_slot)
    await leave(runner, strategy_slot)
    for _ in range(2):
        await runner.delivery.recover_pending_deliveries()
        assert runner.signals.pending[-1].delivery_status == "unknown"
        assert strategy_slot.key in runner.delivery.uncertain_pairs
    await runner.delivery.recover_pending_deliveries()
    assert runner.signals.pending[-1].delivery_status == "sent"
    assert strategy_slot.factory.open_cycles("XAUUSD") == ()


@pytest.mark.parametrize(
    "seconds,is_resent", [(61, True), (3590, True), (3601, False)], ids=["past-60", "last", "over"]
)
async def test_the_window_of_a_close(seconds, is_resent):
    runner, strategy_slot = holding_runner("sent", "unknown")
    await enter(runner, strategy_slot)
    await leave(runner, strategy_slot)
    staged_ago(runner.signals.pending[-1], seconds)

    await runner.delivery.recover_pending_deliveries()

    assert len(runner.sink.delivery_ids) == (3 if is_resent else 2)
    assert (strategy_slot.key in runner.delivery.uncertain_pairs) is not is_resent
    assert runner.signals.pending[-1].delivery_status == ("sent" if is_resent else "unknown")


@pytest.mark.parametrize("seconds,is_resent", [(55, True), (61, False)])
async def test_the_window_of_an_entry_without_an_age_limit(monkeypatch, seconds, is_resent):
    monkeypatch.setattr(runner_settings, "entry_max_age", 0)
    runner, strategy_slot = holding_runner("unknown")
    await enter(runner, strategy_slot)
    staged_ago(runner.signals.pending[-1], seconds)
    await runner.delivery.recover_pending_deliveries()
    assert len(runner.sink.delivery_ids) == (2 if is_resent else 1)
    assert (strategy_slot.key in runner.delivery.uncertain_pairs) is not is_resent


@pytest.mark.parametrize(
    "field_name,resent_action",
    [("close_retry_max_age", SignalAction.LONG), ("delivery_retry_max_age", SignalAction.FLAT)],
)
async def test_zero_turns_off_one_window_and_not_the_other(monkeypatch, field_name, resent_action):
    monkeypatch.setattr(runner_settings, field_name, 0)

    entering, entry_slot = holding_runner("unknown")
    await enter(entering, entry_slot)
    await entering.delivery.recover_pending_deliveries()
    assert (len(entering.sink.delivery_ids) == 2) is (resent_action is SignalAction.LONG)

    leaving, close_slot = holding_runner("sent", "unknown")
    await enter(leaving, close_slot)
    await leave(leaving, close_slot)
    await leaving.delivery.recover_pending_deliveries()
    assert (len(leaving.sink.delivery_ids) == 3) is (resent_action is SignalAction.FLAT)


class RecordingChat:
    def __init__(self) -> None:
        self.statuses: list[str] = []

    def note_signal(self, signal, *, delivery_status, **delivery_fields) -> None:
        self.statuses.append(str(delivery_status))


async def test_the_chat_hears_of_a_resend_only_when_it_settles_something():
    """One is tried every few seconds for an hour; each would edit the message."""
    runner, strategy_slot = holding_runner("sent", "unknown", "unknown", "failed", "unknown")
    runner.telegram = RecordingChat()
    await enter(runner, strategy_slot)
    await leave(runner, strategy_slot)
    for _ in range(4):
        await runner.delivery.recover_pending_deliveries()
    assert runner.telegram.statuses == ["sent", "unknown", "sent"]
