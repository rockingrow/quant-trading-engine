"""A cycle the book closed, while a worker on a wider risk level may still hold it."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from types import SimpleNamespace

import pytest
from test_bracket_watch import (
    BAR_SPAN,
    ENTRY_DECIDED,
    CandleState,
    CompilingDatabase,
    enter_long,
    make_bar,
    watched_runner,
)
from test_runner_delivery import RecordingTelegram
from test_weekend_flat import gold_policy, moment_at

from qte_shared.config import settings
from qte_shared.strategies.signal_serialization import signal_record
from qte_strategy_engine.broker_sink import DeliveryResult
from qte_strategy_engine.db.repository import SignalRepository, _as_wider_level_cycles
from qte_strategy_engine.delivery_status import DeliveryStatus
from qte_strategy_engine.settings import RunnerSettings

FRIDAY_CUT_OFF = moment_at("2026-09-18 17:00")

# The probe enters at 2000 with a stop at 1990 and a target at 2030, at 3%. At level 5
# both are 1.29 times as far: 1987.09 and 2038.73.
DEFAULT_STOP_ONLY = {"high": 2001.0, "low": 1989.0}
BOTH_STOPS = {"high": 2001.0, "low": 1986.0}
BOTH_TARGETS = {"high": 2040.0, "low": 1999.0}


def sent_actions(runner) -> list[str]:
    return [signal.position.action.value for signal, _ in runner.signals.rows]


async def stopped_out(state=None):
    """A runner whose one cycle its own stop just ended, and the wider one did not."""
    runner, slot = watched_runner(state)
    slot.weekend_flat = gold_policy()
    uxid = await enter_long(runner, slot)
    await runner.bracket_watch.apply_bar(slot, make_bar(ENTRY_DECIDED, **DEFAULT_STOP_ONLY))
    return runner, slot, uxid


async def test_the_book_closes_as_before_and_the_wider_level_is_followed():
    runner, slot, uxid = await stopped_out()
    assert slot.factory.open_cycles("XAUUSD") == ()
    assert runner.positions.held == {} and runner.state.held == {}
    assert runner.wider_levels.cycles(slot) == (uxid,)
    assert sent_actions(runner) == ["LONG"]


async def test_the_weekend_flat_reaches_it_once():
    runner, slot, uxid = await stopped_out()

    await runner.weekend.flatten(slot, 1995.0, FRIDAY_CUT_OFF)
    await runner.weekend.flatten(slot, 1995.0, FRIDAY_CUT_OFF)

    assert sent_actions(runner) == ["LONG", "FLAT"]
    flat = runner.signals.rows[-1][0]
    assert flat.signal_uxid == uxid
    assert flat.position.quantity is None, "every worker closes what it holds"
    assert runner.wider_levels.cycles(slot) == ()


async def test_an_operators_flat_reaches_it():
    runner, slot, uxid = await stopped_out()
    answer = await runner.control.flat_on_request({"symbol": "XAUUSD"})
    assert [each["signal_uxid"] for each in answer["closed"]] == [uxid]
    assert answer["refused"] == []
    assert sent_actions(runner) == ["LONG", "FLAT"]


async def test_a_flat_that_was_not_delivered_is_tried_again(monkeypatch):
    runner, slot, uxid = await stopped_out()

    async def refuse(*_args, **_kwargs):
        return None

    with monkeypatch.context() as patched:
        patched.setattr(runner.delivery, "send_staged_signal", refuse)
        answer = await runner.control.flat_on_request({"everything": True})
    assert [each["signal_uxid"] for each in answer["refused"]] == [uxid]
    assert runner.wider_levels.cycles(slot) == (uxid,)

    # Still in the outbox, which sends it itself: no second one on top.
    await runner.weekend.flatten(slot, 1995.0, FRIDAY_CUT_OFF)
    assert sent_actions(runner) == ["LONG", "FLAT"]
    assert runner.wider_levels.cycles(slot) == (uxid,)

    runner.signals.rows[-1][1]["delivery_status"] = "failed"
    await runner.weekend.flatten(slot, 1995.0, FRIDAY_CUT_OFF)
    assert sent_actions(runner) == ["LONG", "FLAT", "FLAT"]
    assert runner.wider_levels.cycles(slot) == ()


async def test_a_flat_the_outbox_confirms_later_is_not_sent_again(monkeypatch):
    runner, slot, _ = await stopped_out()
    runner.context.telegram = RecordingTelegram()

    async def lost_answer(signal, delivery_id, *, shadow):
        return DeliveryResult(status=DeliveryStatus.UNKNOWN, transport="nats")

    with monkeypatch.context() as patched:
        patched.setattr(runner.delivery, "send_staged_signal", lost_answer)
        await runner.weekend.flatten(slot, 1995.0, FRIDAY_CUT_OFF)
    assert runner.signals.rows[-1][1]["delivery_status"] == "unknown"
    await runner.delivery.recover_pending_deliveries()
    assert runner.signals.rows[-1][1]["delivery_status"] == "shadow"

    await runner.weekend.flatten(slot, 1995.0, FRIDAY_CUT_OFF)
    assert sent_actions(runner) == ["LONG", "FLAT"]
    assert runner.wider_levels.cycles(slot) == ()
    # Neither the first answer nor the outbox drew a second closing picture.
    assert runner.context.telegram.drawn == [False, False]


async def test_the_flat_states_the_last_price_and_draws_no_second_exit():
    runner, slot, _ = await stopped_out()
    runner.context.telegram = RecordingTelegram()
    slot.buffer.append(make_bar(ENTRY_DECIDED + BAR_SPAN, high=1996.0, low=1991.0))
    await runner.weekend.flatten(slot, 1995.0, FRIDAY_CUT_OFF)
    assert runner.signals.rows[-1][0].position.price == slot.buffer[-1].close != 2000.0
    assert runner.context.telegram.drawn == [False]


async def test_an_ordinary_close_still_draws_its_exit():
    runner, slot = watched_runner()
    runner.context.telegram = RecordingTelegram()
    await enter_long(runner, slot)
    await runner.control.flat_on_request({"everything": True})
    assert runner.context.telegram.drawn == [True, True]


async def unmapped(monkeypatch, mode="close"):
    """A start after the pair was dropped from the mapping, its cycle stopped out."""
    first, _, uxid = await stopped_out()
    entry = first.signals.rows[0][0]
    (stored,) = _as_wider_level_cycles(
        [{"payload": signal_record(entry)}],
        {uxid: ENTRY_DECIDED.isoformat()},
        namespace=settings.state_scope.namespace,
    )
    runner, _ = watched_runner()
    runner.slots.clear()
    runner.context.declared_pairs = {("ANOTHER", "XAUUSD")}
    runner.recovery._settings = RunnerSettings(close_orphan_positions=mode)

    async def wider_level_cycles(strategy=None, symbol=None):
        return [stored]

    async def cycle_timeframes(cycle_ids):
        return {uxid: entry.timeframe}

    runner.signals.wider_level_cycles = wider_level_cycles
    runner.signals.cycle_timeframes = cycle_timeframes
    runner.context.telegram = RecordingTelegram()
    return runner, uxid


async def test_a_start_closes_the_wider_level_of_an_unmapped_pair(monkeypatch):
    runner, uxid = await unmapped(monkeypatch)
    await runner.recovery.settle_orphan_positions()
    ((flat, _),) = runner.signals.rows
    assert (flat.signal_uxid, flat.position.action.value) == (uxid, "FLAT")
    assert flat.position.price is None, "no slot knows a price"
    assert runner.context.telegram.drawn == [False]


@pytest.mark.parametrize("mode", ["off", "warn"])
async def test_a_start_only_reports_it_when_told_to(monkeypatch, mode):
    runner, _ = await unmapped(monkeypatch, mode)
    await runner.recovery.settle_orphan_positions()
    assert runner.signals.rows == []


@pytest.mark.parametrize(
    "scope, reached", [({"everything": True}, 1), ({"symbol": "XAUUSD"}, 1), ({"symbol": "EU"}, 0)]
)
async def test_an_operators_flat_reaches_an_unmapped_pair(monkeypatch, scope, reached):
    runner, _ = await unmapped(monkeypatch)
    answer = await runner.control.flat_on_request(scope)
    assert (len(answer["closed"]), len(runner.signals.rows)) == (reached, reached)


async def test_a_pair_only_a_wider_level_holds_is_closed_before_an_empty_one():
    runner, slot, uxid = await stopped_out()
    empty = SimpleNamespace(
        symbol="EURUSD",
        strategy=SimpleNamespace(name="EMPTY"),
        key=("EMPTY", "EURUSD"),
        factory=SimpleNamespace(open_cycles=lambda _symbol: ()),
        lock=asyncio.Lock(),
    )
    runner.slots.insert(0, empty)
    async with empty.lock:
        asked = asyncio.create_task(runner.control.flat_on_request({"everything": True}))
        while sent_actions(runner) != ["LONG", "FLAT"]:
            assert not asked.done()
            await asyncio.wait({asked}, timeout=0.01)
    answer = await asked
    assert [each["signal_uxid"] for each in answer["closed"]] == [uxid]


@pytest.mark.parametrize("bar", [BOTH_STOPS, BOTH_TARGETS])
async def test_a_bar_that_runs_through_both_leaves_nothing_to_follow(bar):
    runner, slot = watched_runner()
    await enter_long(runner, slot)
    await runner.bracket_watch.apply_bar(slot, make_bar(ENTRY_DECIDED, **bar))
    assert runner.wider_levels.cycles(slot) == ()
    assert len(runner.events.named("wider_levels_filled")) == 1


async def test_it_is_dropped_once_the_widest_level_fills():
    runner, slot, _ = await stopped_out()
    await runner.bracket_watch.apply_bar(slot, make_bar(ENTRY_DECIDED + BAR_SPAN, **BOTH_TARGETS))
    assert runner.wider_levels.cycles(slot) == ()
    await runner.weekend.flatten(slot, 2040.0, FRIDAY_CUT_OFF)
    assert sent_actions(runner) == ["LONG"]


async def test_a_book_at_the_top_level_has_nothing_wider():
    runner, slot = watched_runner()
    slot.factory.sizer = slot.factory.sizer.replace(risk_percent=5.0)
    await enter_long(runner, slot)
    await runner.bracket_watch.apply_bar(slot, make_bar(ENTRY_DECIDED, **DEFAULT_STOP_ONLY))
    assert runner.wider_levels.cycles(slot) == ()


# ── After a restart ───────────────────────────────────────────────────────


async def restarted(later_bars):
    """A new runner over the audit trail the first one left."""
    first, _, uxid = await stopped_out()
    entry = first.signals.rows[0][0]
    fill = first.events.named("bracket_filled")[0]["payload"]
    stored = _as_wider_level_cycles(
        [{"payload": signal_record(entry)}],
        {uxid: fill["bar_open_time"]},
        namespace=settings.state_scope.namespace,
    )
    bars = [make_bar(ENTRY_DECIDED, **DEFAULT_STOP_ONLY), *later_bars]
    runner, slot = watched_runner(CandleState(candles=bars))

    async def wider_level_cycles(strategy, symbol):
        return stored

    async def cycle_timeframes(cycle_ids):
        return {uxid: entry.timeframe}

    runner.signals.wider_level_cycles = wider_level_cycles
    runner.signals.cycle_timeframes = cycle_timeframes
    await runner._restore_state()
    return runner, slot, uxid


async def test_a_restart_finds_it_again():
    quiet = make_bar(ENTRY_DECIDED + BAR_SPAN, high=1995.0, low=1988.0)
    runner, slot, uxid = await restarted([quiet])
    assert runner.wider_levels.cycles(slot) == (uxid,)
    assert slot.factory.open_cycles("XAUUSD") == ()
    await runner.weekend.flatten(slot, 1995.0, FRIDAY_CUT_OFF)
    assert sent_actions(runner) == ["FLAT"]


async def test_a_wider_level_that_filled_during_the_downtime_is_not_followed():
    through = make_bar(ENTRY_DECIDED + BAR_SPAN, **BOTH_STOPS)
    runner, slot, _ = await restarted([through])
    assert runner.wider_levels.cycles(slot) == ()


async def test_an_unreadable_audit_trail_does_not_stop_the_start(caplog):
    runner, slot = watched_runner()

    async def unreadable(strategy, symbol):
        raise RuntimeError("db down")

    runner.signals.wider_level_cycles = unreadable
    await runner._restore_state()
    assert runner.wider_levels.cycles(slot) == ()
    assert "weekend flat will not reach" in caplog.text


def test_an_unreadable_entry_costs_only_itself():
    assert _as_wider_level_cycles([{}, {"payload": {}}], {}, namespace="live") == []


class ScalarDatabase(CompilingDatabase):
    async def execute(self, statement):
        answer = await super().execute(statement)
        answer.scalars = lambda: SimpleNamespace(all=lambda: [])
        return answer


async def test_the_audit_queries_compile_for_postgres():
    database = ScalarDatabase()
    repository = SignalRepository(database)
    assert await repository.wider_level_cycles("WATCH_PROBE", "XAUUSD") == []
    assert "NOT IN" in database.statements[-1]
    since = ENTRY_DECIDED - timedelta(days=1)
    assert await repository.recent_exits("WATCH_PROBE", "XAUUSD", since=since) == []
