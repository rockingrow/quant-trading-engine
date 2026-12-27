"""The book a restart reloads, how it is kept equal to its stores, and what the
strategy is told of it — live and in a replay."""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from test_multiple_cycles import (
    STRATEGY_NAME,
    SYMBOL,
    CyclePositions,
    CycleState,
    multi_slot,
    stored,
)
from test_runner_catch_up import CandleStore, bar_at, build_runner
from test_runner_delivery import RecordingSignals, _runner

from qte_backtest.replay import BacktestEngine
from qte_shared.config import settings
from qte_shared.models import OpenPosition, SignalAction
from qte_shared.strategies.sizing import PositionSizer
from qte_shared.strategies.strategy_base import (
    EndedCycle,
    SignalIntent,
    StrategyBase,
    candles_to_frame,
    held_cycles,
)
from qte_strategy_engine.db.repository import (
    OpenPositionRepository,
    SignalRepository,
    _as_ended_cycles,
)

FIRST, SECOND = "A000000000000001", "B000000000000002"
MOMENT = datetime(2026, 5, 1, tzinfo=UTC)


class ProvenEndings(RecordingSignals):
    """An audit trail that proves the named cycles are over."""

    def __init__(self, *ended: str) -> None:
        super().__init__()
        self.ended = set(ended)
        self.asked: list[list[str]] = []

    async def ended_cycles(self, cycle_ids):
        self.asked.append(list(cycle_ids))
        return self.ended & set(cycle_ids)


def cycle(uxid: str = FIRST, minutes: int = 30, **changes) -> OpenPosition:
    return stored(uxid, minutes).model_copy(update={"sl": 1990.0, **changes})


def keyed(*positions: OpenPosition) -> dict[tuple[str, str, str], OpenPosition]:
    return {(STRATEGY_NAME, SYMBOL, held.signal_uxid): held for held in positions}


def runner_holding(cached=(), tabled=(), ended=()):
    runner = _runner(
        state=CycleState(keyed(*(held.model_copy() for held in cached))),
        positions=CyclePositions(keyed(*(held.model_copy() for held in tabled))),
    )
    runner.signals = ProvenEndings(*ended)
    slot = multi_slot()
    runner.slots = [slot]
    return runner, slot


# ── Restoring from two stores ───────────────────────────────────────────


@pytest.mark.parametrize("missing_from", ["redis", "postgres"])
async def test_a_cycle_one_store_lost_is_restored_and_written_back(missing_from, caplog):
    both, alone = cycle(FIRST, 30), cycle(SECOND, 20)
    partial, whole = (both,), (both, alone)
    cached, tabled = (partial, whole) if missing_from == "redis" else (whole, partial)
    runner, slot = runner_holding(cached, tabled)

    with caplog.at_level(logging.WARNING):
        await runner.recovery.restore_position(slot)

    assert slot.factory.open_cycles(SYMBOL) == (FIRST, SECOND)
    assert set(runner.state.cycles) == set(runner.positions.cycles) == set(keyed(both, alone))
    assert SECOND in caplog.text
    assert runner.signals.asked == [[SECOND]], "only the disputed cycle is looked up"


@pytest.mark.parametrize("left_in", ["redis", "postgres"])
async def test_a_leftover_of_a_finished_cycle_is_dropped_from_both(left_in):
    leftover = (cycle(),)
    runner, slot = runner_holding(
        leftover if left_in == "redis" else (),
        leftover if left_in == "postgres" else (),
        ended=(FIRST,),
    )
    await runner.recovery.restore_position(slot)
    assert slot.factory.open_cycles(SYMBOL) == ()
    assert runner.state.cycles == runner.positions.cycles == {}


@pytest.mark.parametrize("ahead_in", ["redis", "postgres"])
@pytest.mark.parametrize(
    "progress",
    [
        {"tp1_filled": True, "remaining": 0.5, "sl": 2000.0},
        {"remaining": 0.7},
        {"bracket_checked_through": MOMENT},
    ],
)
async def test_the_copy_further_along_wins_and_the_other_is_rewritten(ahead_in, progress):
    behind = cycle()
    # Older by its own clock: the state decides, not the write time.
    ahead = behind.model_copy(
        update={**progress, "updated_at": behind.updated_at - timedelta(hours=1)}
    )
    cached, tabled = ((ahead,), (behind,)) if ahead_in == "redis" else ((behind,), (ahead,))
    runner, slot = runner_holding(cached, tabled)

    await runner.recovery.restore_position(slot)

    held = slot.factory.open_position(SYMBOL, FIRST)
    for name, expected in progress.items():
        assert getattr(held, name) == expected
        for store in (runner.state, runner.positions):
            assert getattr(store.cycles[(STRATEGY_NAME, SYMBOL, FIRST)], name) == expected


async def test_an_id_only_record_yields_to_the_full_one():
    bare = OpenPosition(
        state_namespace=settings.state_scope.namespace,
        signal_uxid=FIRST,
        strategy=STRATEGY_NAME,
        symbol=SYMBOL,
    )
    runner, slot = runner_holding((bare,), (cycle(),))
    await runner.recovery.restore_position(slot)
    assert slot.factory.open_position(SYMBOL, FIRST).price == 2000.0


async def test_equal_copies_are_left_alone(caplog):
    held = cycle()
    later = held.model_copy(update={"updated_at": held.updated_at + timedelta(seconds=3)})
    runner, slot = runner_holding((held,), (later,))
    with caplog.at_level(logging.WARNING):
        await runner.recovery.restore_position(slot)
    assert caplog.text == ""
    assert runner.signals.asked == []


async def test_a_cycle_without_a_stop_is_restored_and_reported(caplog):
    unmanageable = cycle(sl=None)
    runner, slot = runner_holding((unmanageable,), (unmanageable,))
    with caplog.at_level(logging.ERROR):
        await runner.recovery.restore_position(slot)
    assert slot.factory.open_cycles(SYMBOL) == (FIRST,)
    assert FIRST in caplog.text


async def test_an_unreadable_table_refuses_the_start():
    runner, slot = runner_holding((cycle(),), ())

    async def unreadable(strategy, symbol):
        raise ConnectionError("postgres is away")

    runner.positions.read_for = unreadable
    with pytest.raises(ConnectionError):
        await runner.recovery.restore_position(slot)
    assert set(runner.state.cycles) == set(keyed(cycle())), "nothing was dropped on a guess"


async def test_the_repository_only_hides_a_failed_read_from_callers_that_ask_it_to():
    class BrokenDatabase:
        @asynccontextmanager
        async def session(self):
            raise ConnectionError("postgres is away")
            yield

    repository = OpenPositionRepository(BrokenDatabase())
    assert await repository.list_for(STRATEGY_NAME, SYMBOL) == []
    with pytest.raises(ConnectionError):
        await repository.read_for(STRATEGY_NAME, SYMBOL)


# ── The periodic check ──────────────────────────────────────────────────


async def test_the_book_check_repairs_both_stores_from_memory(caplog):
    runner, slot = runner_holding((cycle(FIRST),), (cycle(FIRST), cycle(SECOND)))
    # Memory: the first took a target neither store heard of; the second closed.
    slot.factory.restore_position(cycle(FIRST, remaining=0.5, tp1_filled=True), symbol=SYMBOL)

    with caplog.at_level(logging.WARNING):
        await runner.recovery.check_book()

    for store in (runner.state, runner.positions):
        assert set(store.cycles) == set(keyed(cycle(FIRST)))
        assert store.cycles[(STRATEGY_NAME, SYMBOL, FIRST)].remaining == 0.5
    assert FIRST in caplog.text and SECOND in caplog.text

    caplog.clear()
    with caplog.at_level(logging.WARNING):
        await runner.recovery.check_book()
    assert caplog.text == "", "a repaired book has nothing left to say"


async def test_the_book_check_leaves_an_unreconciled_pair_to_the_outbox():
    runner, slot = runner_holding((cycle(),), (cycle(),))
    runner.delivery.uncertain_pairs.add(slot.key)
    await runner.recovery.check_book()
    assert set(runner.state.cycles) == set(keyed(cycle()))


async def test_a_book_check_that_cannot_read_changes_nothing():
    runner, slot = runner_holding((cycle(),), ())

    async def unreadable(strategy, symbol):
        raise ConnectionError("postgres is away")

    runner.positions.read_for = unreadable
    with pytest.raises(ConnectionError):
        await runner.recovery.check_book()
    assert set(runner.state.cycles) == set(keyed(cycle()))


# ── What the strategy is told ───────────────────────────────────────────


def test_a_held_cycle_is_described_in_the_strategy_s_own_units():
    position = cycle(
        action=SignalAction.SHORT, quantity=3.0, remaining=1.5, scale=3.0, tp1_filled=True
    )
    (held,) = held_cycles([position])
    assert (held.quantity, held.remaining) == (1.0, 0.5)
    assert held.direction == -1
    assert held.tp1_filled and held.sl == 1990.0 and held.price == 2000.0
    with pytest.raises(AttributeError):
        held.sl = 0.0


def test_a_cycle_of_unknown_size_is_not_described_as_empty():
    (held,) = held_cycles([cycle(quantity=None, remaining=None)])
    assert held.quantity is None and held.remaining is None


async def test_recent_exits_reach_the_first_live_decision_only(monkeypatch):
    first_bar = datetime.now(UTC).replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)
    runner, slot, strategy = build_runner(monkeypatch, CandleStore([]))
    ended = EndedCycle(FIRST, closed_at=first_bar, reason="SL")
    asked, told = [], []

    async def still_owned(owner_id):
        return True

    async def recent_exits(strategy_name, symbol, *, since):
        asked.append((strategy_name, symbol, since))
        return [ended]

    runner.signals.recent_exits = recent_exits
    decide = strategy.on_candle_closed

    def remember(frame, context):
        told.append(context.recent_exits)
        return decide(frame, context)

    monkeypatch.setattr(strategy, "on_candle_closed", remember)
    runner.slot_builder.build()
    runner.ownership.acquired = True
    runner.state.owns_runner = still_owned
    bars = [bar_at(first_bar + timedelta(minutes=15 * offset)) for offset in range(8)]
    for candle in bars:
        await runner.feed_candle_serialized(slot, candle)

    assert len(told) > 1
    assert told[0] == (ended,)
    assert set(told[1:]) == {()}
    assert asked == [(strategy.name, slot.symbol, bars[0].open_time)]


async def test_unreadable_exits_do_not_cost_the_decision(monkeypatch, caplog):
    runner, slot = runner_holding()

    async def unreadable(strategy, symbol, *, since):
        raise ConnectionError("postgres is away")

    runner.signals.recent_exits = unreadable
    slot.buffer.append(bar_at(MOMENT))
    with caplog.at_level(logging.ERROR):
        assert await runner.decisions.recent_exits(slot) == ()
    assert "cooldown" in caplog.text


# ── The replay tells it the same ────────────────────────────────────────


class ScalingOut(StrategyBase):
    """One long with a first target at half and a stop that then moves to entry."""

    name = STRATEGY_NAME
    timeframe = "M15"
    warmup = 1

    def __init__(self) -> None:
        super().__init__()
        self.told = []

    def on_candle_closed(self, candles, context):
        self.told.append(context.open_positions)
        assert tuple(held.signal_uxid for held in context.open_positions) == context.open_uxids
        assert context.recent_exits == ()
        if len(self.told) > 1:
            return None
        return SignalIntent(
            action=SignalAction.LONG,
            price=float(candles["close"].iloc[-1]),
            quantity=1.0,
            sl=90.0,
            tp1=110.0,
            tp2=130.0,
            tp1_percent=50.0,
            move_sl_to_be=True,
        )


def test_a_replay_reports_the_stop_a_first_target_moved():
    candles = [
        bar_at(MOMENT + timedelta(minutes=15 * offset)).model_copy(
            update={"open": 100.0, "high": high, "low": 99.5, "close": 100.0}
        )
        for offset, high in enumerate((100.5, 100.5, 111.0, 111.0))
    ]
    # The bar that fills the target must not come back to the moved stop.
    candles[2] = candles[2].model_copy(update={"open": 105.0, "low": 104.0, "close": 106.0})
    candles[3] = candles[3].model_copy(update={"open": 106.0, "low": 105.0, "close": 106.0})
    strategy = ScalingOut()
    engine = BacktestEngine(
        strategy, symbol=SYMBOL, timeframe="M15", sizer=PositionSizer(10_000, 1.0)
    )
    engine.run(candles_to_frame(candles))

    before, after = strategy.told[1][0], strategy.told[-1][0]
    assert (before.sl, before.tp1_filled) == (90.0, False)
    assert after.tp1_filled
    assert after.sl == pytest.approx(after.price)
    assert after.remaining == pytest.approx(before.quantity / 2)


# ── The two reads behind it ─────────────────────────────────────────────


def test_ended_cycles_are_folded_one_per_cycle_and_open_ones_left_out():
    third = "C000000000000003"
    ended = _as_ended_cycles(
        closing_rows=[
            (FIRST, "TP1", MOMENT),
            (FIRST, "SL", MOMENT + timedelta(hours=2)),
            (SECOND, "TP1", MOMENT),
        ],
        fill_payloads=[
            {
                "signal_uxid": third,
                "action": "TP2",
                "filled_by": (MOMENT + timedelta(hours=1)).isoformat(),
            }
        ],
        opened_at={FIRST: MOMENT - timedelta(hours=1)},
        still_open={SECOND},
    )
    assert [(cycle.signal_uxid, cycle.reason) for cycle in ended] == [(third, "TP2"), (FIRST, "SL")]
    assert ended[0].opened_at is None
    assert ended[1].opened_at == MOMENT - timedelta(hours=1)


class CompilingDatabase:
    """Compiles every statement for PostgreSQL and answers nothing."""

    def __init__(self) -> None:
        self.statements: list[str] = []

    @asynccontextmanager
    async def session(self):
        yield self

    async def execute(self, statement):
        from sqlalchemy.dialects import postgresql

        compiled = statement.compile(
            dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}
        )
        self.statements.append(" ".join(str(compiled).split()))
        return SimpleNamespace(all=lambda: [], scalars=lambda: SimpleNamespace(all=lambda: []))


async def test_only_a_settled_terminal_close_proves_a_cycle_ended():
    database = CompilingDatabase()
    assert await SignalRepository(database).ended_cycles([FIRST]) == set()
    closes, fills = database.statements
    assert "signals.delivery_status IN ('sent', 'shadow')" in closes
    assert "'TP1'" not in closes and "'SL'" in closes and "'R_SL'" in closes
    assert "'bracket_filled'" in fills and "'terminal') = 'true'" in fills


async def test_no_cycle_in_dispute_asks_the_database_nothing():
    database = CompilingDatabase()
    assert await SignalRepository(database).ended_cycles([]) == set()
    assert database.statements == []


async def test_recent_exits_reads_one_pair_since_a_moment():
    database = CompilingDatabase()
    found = await SignalRepository(database).recent_exits(
        STRATEGY_NAME, SYMBOL.lower(), since=MOMENT
    )
    assert found == []
    closes, fills = database.statements
    for statement in (closes, fills):
        assert f"'{SYMBOL}'" in statement and f"'{STRATEGY_NAME}'" in statement
        assert "2026-05-01" in statement
