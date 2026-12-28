"""The runner books the broker's resting bracket fills, and sends nothing for them.

QTE takes no execution feedback and a strategy sends nothing when its own
bracket fills, so without this a cycle the broker closed stays open in the
runner's book, in Redis, in ``open_positions`` and in Telegram.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from test_runner_delivery import (
    FakePositions,
    FakeState,
    RecordingSignals,
    _runner,
)

from qte_shared.config import settings
from qte_shared.models import Candle, OpenPosition, SignalAction
from qte_shared.strategies.signal_factory import SignalFactory
from qte_shared.strategies.sizing import PositionSizer
from qte_shared.strategies.strategy_base import SignalIntent, StrategyBase
from qte_strategy_engine.db.repository import SignalRepository, _as_closed_cycle
from qte_strategy_engine.runner import StrategySlot
from qte_strategy_engine.settings import RunnerSettings
from qte_strategy_engine.telegram_notify import (
    _action_block,
    bracket_event,
    is_terminal_event,
)

ENTRY_DECIDED = datetime(2026, 5, 4, 10, 15, tzinfo=UTC)
BAR_SPAN = timedelta(minutes=15)
PAIR_KEY = ("WATCH_PROBE", "XAUUSD")


class OpenCycleRecorder(StrategyBase):
    """Records which cycles the runner said were open when it decided."""

    name = "WATCH_PROBE"
    timeframe = "M15"
    warmup = 1

    def __init__(self, params=None) -> None:
        super().__init__(params)
        self.seen: list[tuple[str, ...]] = []

    def on_candle_closed(self, df, context):
        self.seen.append(context.open_uxids)
        return None


class RecordingEvents:
    def __init__(self) -> None:
        self.rows: list[dict] = []

    async def record_event(self, *, service, event, level="INFO", payload=None):
        self.rows.append({"event": event, "level": level, "payload": payload or {}})

    def named(self, event):
        return [row for row in self.rows if row["event"] == event]


class CandleState(FakeState):
    """Cycle state plus the candle history Redis holds."""

    def __init__(self, held=None, candles=None, decided=None) -> None:
        super().__init__(held)
        self.candles = list(candles or [])
        self.decided = decided

    async def get_candles(self, symbol, timeframe, count=0):
        return self.candles[-count:] if count else list(self.candles)

    async def get_decided_open_time(self, strategy, symbol, timeframe):
        return self.decided

    async def set_decided_open_time(self, strategy, symbol, timeframe, open_time):
        self.decided = open_time


class StagedSignals(RecordingSignals):
    def __init__(self, staged=None) -> None:
        super().__init__()
        self.staged = dict(staged or {})

    async def entry_staged_at(self, cycle_ids):
        return {uxid: self.staged[uxid] for uxid in cycle_ids if uxid in self.staged}


def make_bar(open_time, *, high, low, spread=None) -> Candle:
    return Candle(
        origin=settings.state_scope.origin(),
        symbol="XAUUSD",
        timeframe="M15",
        open_time=open_time,
        open=(high + low) / 2,
        high=high,
        low=low,
        close=(high + low) / 2,
        tick_count=5,
        spread=spread,
    )


def watched_runner(state=None, *, watch="on"):
    runner = _runner(state=state or CandleState())
    runner.events = RecordingEvents()
    runner.signals = StagedSignals()
    runner.bracket_watch._settings = RunnerSettings(bracket_watch=watch)
    factory = SignalFactory(
        "WATCH_PROBE",
        timeframe="M15",
        token="test",
        sizer=PositionSizer(capital=1000.0, risk_percent=3.0),
    )
    slot = StrategySlot(OpenCycleRecorder(), "XAUUSD", factory)
    runner.slots.append(slot)
    return runner, slot


async def enter_long(runner, slot, **levels):
    await runner.emit(
        slot,
        SignalIntent(action=SignalAction.LONG, price=2000.0, sl=1990.0, tp2=2030.0, **levels),
        fallback_price=2000.0,
        moment=ENTRY_DECIDED,
    )
    return slot.factory.open_cycle("XAUUSD")


async def test_a_filled_target_leaves_every_store_and_nothing_is_sent():
    runner, slot = watched_runner()
    uxid = await enter_long(runner, slot)
    sent_before = len(runner.sink.delivery_ids)

    await runner.feed_candle_serialized(slot, make_bar(ENTRY_DECIDED, high=2031.0, low=1999.0))

    assert slot.factory.open_cycle("XAUUSD") is None
    assert PAIR_KEY not in runner.state.held and PAIR_KEY not in runner.positions.held
    assert len(runner.sink.delivery_ids) == sent_before, "the broker already acted"
    assert len(runner.signals.rows) == 1, "only the entry is in the outbox"
    (filled,) = runner.events.named("bracket_filled")
    assert filled["payload"]["signal_uxid"] == uxid
    assert filled["payload"]["action"] == "TP2" and filled["payload"]["terminal"]
    # The strategy decided that bar with the cycle already gone.
    assert slot.strategy.seen == [()]


async def test_the_entry_bar_never_tests_its_own_bracket():
    runner, slot = watched_runner()
    uxid = await enter_long(runner, slot)

    await runner.feed_candle_serialized(
        slot, make_bar(ENTRY_DECIDED - BAR_SPAN, high=2031.0, low=1999.0)
    )

    assert slot.factory.open_cycle("XAUUSD") == uxid
    assert runner.events.named("bracket_filled") == []


async def test_a_first_target_shrinks_the_cycle_then_the_moved_stop_ends_it():
    runner, slot = watched_runner()
    await enter_long(runner, slot, tp1=2010.0, tp1_percent=30.0, move_sl_to_be=True)
    entered = slot.factory.open_position("XAUUSD").quantity

    await runner.feed_candle_serialized(slot, make_bar(ENTRY_DECIDED, high=2011.0, low=1999.5))
    held = runner.positions.held[PAIR_KEY]
    assert held.remaining == pytest.approx(entered * 0.7)
    assert held.tp1_filled and held.sl == 2000.0
    assert held.bracket_checked_through == ENTRY_DECIDED

    await runner.feed_candle_serialized(
        slot, make_bar(ENTRY_DECIDED + BAR_SPAN, high=2005.0, low=1999.0)
    )
    assert slot.factory.open_cycle("XAUUSD") is None
    actions = [row["payload"]["action"] for row in runner.events.named("bracket_filled")]
    assert actions == ["TP1", "R_SL"]


async def test_a_bar_kept_as_history_is_still_checked():
    runner, slot = watched_runner()
    await enter_long(runner, slot)
    # Closed hours ago: too old to decide on, not too old to have filled.
    old_bar = make_bar(ENTRY_DECIDED, high=2001.0, low=1989.0)

    await runner.history.feed_if_current(slot, old_bar)

    assert slot.factory.open_cycle("XAUUSD") is None
    assert runner.events.named("bracket_filled")[0]["payload"]["action"] == "SL"
    assert slot.strategy.seen == [], "the strategy was not asked to decide on it"


async def test_an_unreconciled_pair_waits_for_the_outbox():
    runner, slot = watched_runner()
    uxid = await enter_long(runner, slot)
    runner.delivery.uncertain_pairs.add(slot.key)

    await runner.bracket_watch.apply_bar(slot, make_bar(ENTRY_DECIDED, high=2031.0, low=1999.0))

    assert slot.factory.open_cycle("XAUUSD") == uxid


async def test_bars_that_waited_for_the_outbox_are_applied_once_it_settled():
    """A resend ends the block by itself, so no restart walks these bars again."""
    runner, slot = watched_runner()
    await enter_long(runner, slot)
    runner.delivery.uncertain_pairs.add(slot.key)
    stopped_out = make_bar(ENTRY_DECIDED, high=2001.0, low=1989.0)
    await runner.feed_candle_serialized(slot, stopped_out)
    await runner.feed_candle_serialized(
        slot, make_bar(ENTRY_DECIDED + BAR_SPAN, high=2002.0, low=1999.0)
    )
    assert slot.strategy.seen == []

    runner.delivery.uncertain_pairs.discard(slot.key)
    for offset in (2, 3):
        await runner.feed_candle_serialized(
            slot, make_bar(ENTRY_DECIDED + offset * BAR_SPAN, high=2002.0, low=1999.0)
        )

    booked = runner.events.named("bracket_filled")
    assert [entry["payload"]["action"] for entry in booked] == ["SL"]
    assert booked[0]["payload"]["bar_open_time"] == ENTRY_DECIDED.isoformat()
    assert slot.strategy.seen == [(), ()], "the strategy is asked with the cycle already gone"


async def test_a_bar_that_waited_does_not_test_a_cycle_opened_after_it():
    runner, slot = watched_runner()
    runner.delivery.uncertain_pairs.add(slot.key)
    await runner.bracket_watch.apply_bar(
        slot, make_bar(ENTRY_DECIDED - BAR_SPAN, high=2031.0, low=1980.0)
    )
    runner.delivery.uncertain_pairs.discard(slot.key)
    uxid = await enter_long(runner, slot)

    await runner.bracket_watch.apply_bar(slot, make_bar(ENTRY_DECIDED, high=2002.0, low=1999.0))

    assert slot.factory.open_cycle("XAUUSD") == uxid


async def test_the_kill_switch_turns_it_off():
    runner, slot = watched_runner(watch="off")
    uxid = await enter_long(runner, slot)

    await runner.feed_candle_serialized(slot, make_bar(ENTRY_DECIDED, high=2031.0, low=1999.0))

    assert slot.factory.open_cycle("XAUUSD") == uxid
    assert runner.events.named("bracket_filled") == []


# ── A fill while the runner was down ─────────────────────────────────────


def restored_cycle(uxid="A1B2C3D4E5F60718", **fields) -> OpenPosition:
    values = {
        "signal_uxid": uxid,
        "strategy": "WATCH_PROBE",
        "symbol": "XAUUSD",
        "action": SignalAction.SHORT,
        # Stamped by the older build: the entry bar's *open* time.
        "opened_at": ENTRY_DECIDED - BAR_SPAN,
        "price": 2000.0,
        "quantity": 1.0,
        "remaining": 1.0,
        "sl": 2010.0,
        "tp2": 1950.0,
        "state_namespace": settings.state_scope.namespace,
    }
    values.update(fields)
    return OpenPosition(**values)


async def test_the_start_up_walk_books_a_target_filled_during_downtime():
    history = [
        # The entry bar itself dipped through the target; it must not count.
        make_bar(ENTRY_DECIDED - BAR_SPAN, high=2001.0, low=1949.0),
        make_bar(ENTRY_DECIDED, high=2005.0, low=1990.0),
        make_bar(ENTRY_DECIDED + BAR_SPAN, high=1995.0, low=1949.0),
        make_bar(ENTRY_DECIDED + 2 * BAR_SPAN, high=1960.0, low=1940.0),
    ]
    held = restored_cycle()
    state = CandleState(held={PAIR_KEY: held}, candles=history, decided=history[-1].open_time)
    runner, slot = watched_runner(state)
    runner.positions = FakePositions({PAIR_KEY: held})
    runner.signals = StagedSignals({held.signal_uxid: ENTRY_DECIDED + timedelta(seconds=9)})

    await runner._restore_state()

    assert slot.factory.open_cycle("XAUUSD") is None
    (filled,) = runner.events.named("bracket_filled")
    assert filled["payload"]["action"] == "TP2"
    assert filled["payload"]["bar_open_time"] == (ENTRY_DECIDED + BAR_SPAN).isoformat()
    assert PAIR_KEY not in runner.state.held and PAIR_KEY not in runner.positions.held


async def test_the_start_up_walk_leaves_an_untouched_cycle_alone():
    history = [
        make_bar(ENTRY_DECIDED + BAR_SPAN * step, high=2005.0, low=1990.0) for step in range(4)
    ]
    held = restored_cycle()
    state = CandleState(held={PAIR_KEY: held}, candles=history, decided=history[-1].open_time)
    runner, slot = watched_runner(state)
    runner.positions = FakePositions({PAIR_KEY: held})

    await runner._restore_state()

    assert slot.factory.open_cycle("XAUUSD") == held.signal_uxid
    assert runner.events.named("bracket_filled") == []


async def test_a_re_walk_does_not_book_a_first_target_twice():
    # TP1 was booked on the second bar before a restart; the moved stop at the
    # entry must not be tested against the bars before that.
    held = restored_cycle(
        action=SignalAction.LONG,
        sl=2000.0,
        tp1=2010.0,
        tp1_percent=50.0,
        move_sl_to_be=True,
        tp1_filled=True,
        remaining=0.5,
        tp2=2030.0,
        bracket_checked_through=ENTRY_DECIDED + BAR_SPAN,
    )
    history = [
        make_bar(ENTRY_DECIDED, high=2005.0, low=1995.0),
        make_bar(ENTRY_DECIDED + BAR_SPAN, high=2011.0, low=1999.0),
        make_bar(ENTRY_DECIDED + 2 * BAR_SPAN, high=2008.0, low=2001.0),
    ]
    state = CandleState(held={PAIR_KEY: held}, candles=history, decided=history[-1].open_time)
    runner, slot = watched_runner(state)
    runner.positions = FakePositions({PAIR_KEY: held})

    await runner._restore_state()

    position = slot.factory.open_position("XAUUSD")
    assert position is not None and position.remaining == pytest.approx(0.5)
    assert runner.events.named("bracket_filled") == []


# ── What the operator reads ──────────────────────────────────────────────


def test_telegram_shows_a_bracket_close_as_closed_and_not_as_undelivered():
    event = bracket_event(
        signal_uxid="A1B2C3D4E5F60718",
        action=SignalAction.TP2,
        level=1950.0,
        quantity=0.5,
        filled_by=ENTRY_DECIDED,
    )
    block = _action_block(event)

    assert is_terminal_event(event)
    assert "inferred from the bar" in block
    assert "NOT DELIVERED" not in block


def test_history_reads_the_close_from_the_bracket_event():
    entry = SimpleNamespace(
        action="SHORT",
        strategy="WATCH_PROBE",
        symbol="XAUUSD",
        timeframe="15",
        signal_time=ENTRY_DECIDED,
        created_at=ENTRY_DECIDED,
        price=2000.0,
        quantity=0.5,
    )
    filled_by = ENTRY_DECIDED + 4 * BAR_SPAN
    cycle = _as_closed_cycle(
        "A1B2C3D4E5F60718",
        [entry],
        [
            {
                "action": "TP2",
                "level": 1950.0,
                "terminal": True,
                "filled_by": filled_by.isoformat(),
            }
        ],
    )

    assert cycle.closed_by == "TP2"
    assert cycle.exit_price == 1950.0
    assert cycle.closed_at == filled_by
    assert cycle.actions == 2


class CompilingDatabase:
    """Compiles every statement for PostgreSQL and answers an empty page."""

    def __init__(self) -> None:
        self.statements: list[str] = []

    @asynccontextmanager
    async def session(self):
        yield self

    async def execute(self, statement):
        from sqlalchemy.dialects import postgresql

        self.statements.append(str(statement.compile(dialect=postgresql.dialect())))
        return SimpleNamespace(scalar_one=lambda: 0, all=lambda: [])


async def test_history_orders_a_bracket_close_by_its_fill_on_postgres():
    database = CompilingDatabase()

    cycles, total = await SignalRepository(database).closed_cycles(limit=5)

    assert (cycles, total) == ([], 0)
    page = database.statements[-1]
    assert "engine_events.payload ->> " in page
    # The fill that ended a cycle dates it, not a FLAT sent later for wider levels.
    order = page.split("ORDER BY ")[1]
    assert order.startswith("coalesce(max(anon_1.ended_at), greatest(max(signals.created_at)")


async def test_a_window_arriving_after_start_still_skips_a_legacy_entry_bar():
    # Redis held no bars at start, so the start-up walk had nothing to read;
    # the window that arrives later still carries the entry bar, which dipped
    # through the target before the entry was even sent.
    held = restored_cycle()
    state = CandleState(held={PAIR_KEY: held})
    runner, slot = watched_runner(state)
    runner.positions = FakePositions({PAIR_KEY: held})
    runner.signals = StagedSignals({held.signal_uxid: ENTRY_DECIDED + timedelta(seconds=9)})
    await runner._restore_state()

    state.candles = [
        make_bar(ENTRY_DECIDED - BAR_SPAN, high=2001.0, low=1949.0),
        make_bar(ENTRY_DECIDED, high=2005.0, low=1990.0),
    ]
    await runner.history.sync_history(slot)

    assert slot.factory.open_cycle("XAUUSD") == held.signal_uxid
    assert runner.events.named("bracket_filled") == []


async def test_history_merged_under_the_decided_mark_is_checked():
    # The decided mark survived but the bars did not: the window refilled
    # later, below the mark, holds the stop the broker filled meanwhile.
    held = restored_cycle()
    state = CandleState(held={PAIR_KEY: held}, decided=ENTRY_DECIDED + 2 * BAR_SPAN)
    runner, slot = watched_runner(state)
    runner.positions = FakePositions({PAIR_KEY: held})
    runner.signals = StagedSignals({held.signal_uxid: ENTRY_DECIDED + timedelta(seconds=9)})
    await runner._restore_state()

    state.candles = [
        make_bar(ENTRY_DECIDED, high=2005.0, low=1990.0),
        make_bar(ENTRY_DECIDED + BAR_SPAN, high=2011.0, low=1995.0),
        make_bar(ENTRY_DECIDED + 2 * BAR_SPAN, high=2004.0, low=1996.0),
    ]
    await runner.history.sync_history(slot)

    assert slot.factory.open_cycle("XAUUSD") is None
    (filled,) = runner.events.named("bracket_filled")
    assert filled["payload"]["action"] == "SL"
    assert filled["payload"]["bar_open_time"] == (ENTRY_DECIDED + BAR_SPAN).isoformat()


class ExitsOnTouch(OpenCycleRecorder):
    """A strategy that also sends the exit its own bracket already took."""

    def __init__(self, action) -> None:
        super().__init__()
        self.action = action

    def on_candle_closed(self, df, context):
        self.seen.append(context.open_uxids)
        if self.uxid is None:
            return None
        return SignalIntent(action=self.action, price=2011.0, signal_uxid=self.uxid)


@pytest.mark.parametrize(
    ("action", "high", "low"),
    [(SignalAction.TP1, 2011.0, 1999.5), (SignalAction.SL, 2001.0, 1989.0)],
)
async def test_the_strategys_own_exit_after_a_booked_fill_is_not_sent(action, high, low):
    runner, slot = watched_runner()
    slot.strategy = ExitsOnTouch(action)
    slot.strategy.uxid = None
    uxid = await enter_long(runner, slot, tp1=2010.0, tp1_percent=30.0)
    entered = slot.factory.open_position("XAUUSD").quantity
    slot.strategy.uxid = uxid
    sent_before = len(runner.sink.delivery_ids)

    await runner.feed_candle_serialized(slot, make_bar(ENTRY_DECIDED, high=high, low=low))

    assert len(runner.sink.delivery_ids) == sent_before
    assert len(runner.signals.rows) == 1, "only the entry is in the outbox"
    held = slot.factory.open_position("XAUUSD")
    if action is SignalAction.TP1:
        assert held.remaining == pytest.approx(entered * 0.7), "TP1 booked once"
    else:
        assert held is None


# ── A short's target is bought at the ask ────────────────────────────────


async def enter_short(runner, slot, **levels):
    await runner.emit(
        slot,
        SignalIntent(action=SignalAction.SHORT, price=2000.0, sl=2010.0, tp2=1970.0, **levels),
        fallback_price=2000.0,
        moment=ENTRY_DECIDED,
    )
    return slot.factory.open_cycle("XAUUSD")


async def test_a_bid_touch_of_a_short_target_is_reported_and_not_booked(caplog):
    runner, slot = watched_runner()
    uxid = await enter_short(runner, slot)

    # Two bars without a spread, reaching 1970 by less than XAUUSD's 1.0 fallback margin.
    for bar_index in range(2):
        await runner.feed_candle_serialized(
            slot, make_bar(ENTRY_DECIDED + bar_index * BAR_SPAN, high=1999.0, low=1969.8)
        )

    assert slot.factory.open_cycle("XAUUSD") == uxid
    assert runner.events.named("bracket_filled") == []
    warnings = [record for record in caplog.records if "not cleared by" in record.getMessage()]
    assert len(warnings) == 1, "a price lingering there is said once"

    await runner.feed_candle_serialized(
        slot, make_bar(ENTRY_DECIDED + 2 * BAR_SPAN, high=1975.0, low=1968.0)
    )
    assert slot.factory.open_cycle("XAUUSD") is None
    (filled,) = runner.events.named("bracket_filled")
    assert filled["payload"]["action"] == "TP2" and filled["payload"]["level"] == 1970.0


async def test_a_symbols_own_margin_replaces_the_fallback():
    runner, slot = watched_runner()
    runner.bracket_watch._settings = RunnerSettings(bracket_short_margins={"xauusd": 5.0})
    uxid = await enter_short(runner, slot)

    await runner.feed_candle_serialized(slot, make_bar(ENTRY_DECIDED, high=1999.0, low=1968.0))

    assert slot.factory.open_cycle("XAUUSD") == uxid
    assert runner.events.named("bracket_filled") == []


def test_the_short_margin_per_symbol():
    defaults = RunnerSettings()
    assert defaults.short_target_margin("EURUSD", 1.1) == pytest.approx(0.00033)
    assert defaults.short_target_margin("usoil", 60.0) == 0.06
    assert defaults.short_target_margin("XAGUSD", 46.0) == 0.045
    assert defaults.short_target_margin("XAUUSD", 3800.0) == 1.0
    # A flat 3 bps is ~15 points on US30, twelve times what it quotes.
    assert defaults.short_target_margin("US30", 50400.0) == 4.0
    assert defaults.short_target_margin("USTEC", 26500.0) == 2.5
    assert defaults.short_target_margin("US500", 7200.0) == 1.0
    assert (
        RunnerSettings(bracket_short_margins={"USOIL": 0.1}).short_target_margin("USOIL", 60.0)
        == 0.1
    )
    assert RunnerSettings(bracket_short_margin_bps=0).short_target_margin("EURUSD", 1.1) == 0


async def test_a_bar_with_its_spread_is_judged_on_its_ask_not_the_margin():
    runner, slot = watched_runner()
    runner.bracket_watch._settings = RunnerSettings(bracket_short_margins={"XAUUSD": 5.0})
    await enter_short(runner, slot)

    # Bid low 1969.6 is far inside a 5.0 margin; its ask, 1969.8, is under the 1970 target.
    await runner.feed_candle_serialized(
        slot, make_bar(ENTRY_DECIDED, high=1999.0, low=1969.6, spread=0.2)
    )

    assert slot.factory.open_cycle("XAUUSD") is None
    (filled,) = runner.events.named("bracket_filled")
    assert filled["payload"]["action"] == "TP2" and filled["payload"]["level"] == 1970.0


async def test_a_bid_touch_the_ask_did_not_follow_is_not_booked(caplog):
    caplog.set_level("INFO")
    runner, slot = watched_runner()
    uxid = await enter_short(runner, slot)

    # Bid low 1969.9 touches 1970; its ask, 1970.2, does not.
    await runner.feed_candle_serialized(
        slot, make_bar(ENTRY_DECIDED, high=1999.0, low=1969.9, spread=0.3)
    )

    assert slot.factory.open_cycle("XAUUSD") == uxid
    assert runner.events.named("bracket_filled") == []
    assert any("but not by its ask" in record.getMessage() for record in caplog.records)


async def test_a_short_stop_reached_only_by_the_ask_is_booked():
    runner, slot = watched_runner()
    await enter_short(runner, slot)

    # Bid high 2009.8 stays under the 2010 stop; its ask, 2010.1, reaches it.
    await runner.feed_candle_serialized(
        slot, make_bar(ENTRY_DECIDED, high=2009.8, low=1990.0, spread=0.3)
    )

    assert slot.factory.open_cycle("XAUUSD") is None
    (filled,) = runner.events.named("bracket_filled")
    assert filled["payload"]["action"] == "SL" and filled["payload"]["level"] == 2010.0


def test_the_short_margins_are_read_from_the_environment(monkeypatch):
    monkeypatch.setenv("QTE_RUNNER__BRACKET_SHORT_MARGINS", '{"USTEC": 4.0}')
    assert RunnerSettings().short_target_margin("USTEC", 26000.0) == 4.0


@pytest.mark.parametrize("distance", [-1.0, float("nan"), float("inf")])
def test_a_margin_that_is_not_a_distance_is_refused(distance):
    with pytest.raises(ValueError):
        RunnerSettings(bracket_short_margins={"XAUUSD": distance})
    with pytest.raises(ValueError):
        RunnerSettings(bracket_short_margin_bps=distance)
