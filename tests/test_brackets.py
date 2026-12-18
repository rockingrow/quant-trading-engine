"""A cycle's resting bracket, walked bar by bar — and walked as the replay walks it.

The live runner books the broker's stop and target fills from its own bars
(:mod:`qte_strategy_engine.bracket_watch`). The rule it applies has to be the
replay's, or a backtest stops predicting what the live book believes is open;
the parity test at the bottom pins that against the fill simulator itself.
"""

from __future__ import annotations

import random
from datetime import UTC, datetime, timedelta

import pandas as pd
import pytest

from qte_backtest.execution import FillSimulator
from qte_shared.models import OpenPosition, SignalAction
from qte_shared.strategies.brackets import (
    apply_bar,
    first_bar_to_check,
    is_finished,
    target_inside_margin,
)

ENTRY_BAR_OPEN = datetime(2026, 5, 4, 10, 0, tzinfo=UTC)
ENTRY_DECIDED = ENTRY_BAR_OPEN + timedelta(minutes=15)
FIRST_BAR = ENTRY_DECIDED


def cycle(action=SignalAction.LONG, **levels) -> OpenPosition:
    defaults = {"price": 100.0, "quantity": 10.0, "remaining": 10.0}
    if action is SignalAction.LONG:
        defaults.update(sl=95.0, tp2=110.0)
    else:
        defaults.update(sl=105.0, tp2=90.0)
    defaults.update(levels)
    return OpenPosition(
        signal_uxid="A1B2C3D4E5F60718",
        strategy="PROBE",
        symbol="XAUUSD",
        action=action,
        opened_at=ENTRY_DECIDED,
        **defaults,
    )


def walk(position, high, low, open_time=FIRST_BAR):
    return apply_bar(position, open_time=open_time, high=high, low=low)


@pytest.mark.parametrize(
    ("action", "high", "low", "expected"),
    [
        (SignalAction.LONG, 111.0, 99.0, SignalAction.TP2),
        (SignalAction.LONG, 101.0, 94.0, SignalAction.SL),
        (SignalAction.SHORT, 101.0, 89.0, SignalAction.TP2),
        (SignalAction.SHORT, 106.0, 99.0, SignalAction.SL),
    ],
)
def test_a_touched_level_ends_the_cycle(action, high, low, expected):
    position = cycle(action)
    fills = walk(position, high, low)

    assert [fill.action for fill in fills] == [expected]
    assert fills[0].terminal and fills[0].quantity == 10.0
    assert is_finished(fills, position)


def test_a_bar_inside_the_bracket_books_nothing():
    position = cycle(SignalAction.SHORT)
    assert walk(position, 104.0, 91.0) == []
    assert position.remaining == 10.0


def test_the_stop_wins_when_one_bar_covers_both_levels():
    position = cycle(SignalAction.LONG)
    assert [fill.action for fill in walk(position, 111.0, 94.0)] == [SignalAction.SL]


def test_a_first_target_closes_its_share_and_moves_the_stop_for_the_next_bar():
    position = cycle(SignalAction.LONG, tp1=104.0, tp1_percent=30.0, move_sl_to_be=True)

    # Through TP1 and back under the entry on the same bar: the moved stop is
    # not re-tested on the bar that moved it.
    fills = walk(position, 104.5, 99.0)
    assert [fill.action for fill in fills] == [SignalAction.TP1]
    assert fills[0].quantity == pytest.approx(3.0)
    assert not fills[0].terminal
    assert position.remaining == pytest.approx(7.0)
    assert position.sl == 100.0 and position.tp1_filled

    later = walk(position, 101.0, 99.5, open_time=FIRST_BAR + timedelta(minutes=15))
    assert [fill.action for fill in later] == [SignalAction.R_SL]
    assert later[0].quantity == pytest.approx(7.0)


def test_a_first_target_taking_everything_ends_the_cycle():
    position = cycle(SignalAction.SHORT, tp1=96.0, tp1_percent=100.0)
    fills = walk(position, 100.0, 95.0)

    assert [fill.action for fill in fills] == [SignalAction.TP1]
    assert fills[0].terminal and is_finished(fills, position)


def test_a_cycle_restored_without_a_size_still_ends_on_its_levels():
    position = cycle(SignalAction.LONG, quantity=None, remaining=None, tp1=104.0)

    assert [fill.action for fill in walk(position, 105.0, 99.0)] == [SignalAction.TP1]
    assert position.remaining is None and position.tp1_filled

    stopped = walk(position, 99.0, 94.0, open_time=FIRST_BAR + timedelta(minutes=15))
    assert stopped[0].action is SignalAction.SL and stopped[0].terminal
    assert is_finished(stopped, position)


# ── Which bars come after the entry ──────────────────────────────────────


def test_a_cycle_stamped_at_its_bar_close_checks_from_the_next_bar():
    admits = first_bar_to_check(cycle(), "M15")
    assert not admits(ENTRY_BAR_OPEN)
    assert admits(ENTRY_DECIDED)


def test_a_cycle_stamped_at_its_bar_open_is_placed_by_its_outbox_time():
    # Written before signals were stamped at the bar's close: opened_at is the
    # entry bar's open, which alone would let the entry bar test its bracket.
    legacy = cycle()
    legacy.opened_at = ENTRY_BAR_OPEN
    admits = first_bar_to_check(legacy, "M15", entry_staged_at=ENTRY_DECIDED + timedelta(seconds=9))
    assert not admits(ENTRY_BAR_OPEN)
    assert admits(ENTRY_DECIDED)


def test_a_booked_fill_moves_the_first_bar_past_it():
    position = cycle()
    position.bracket_checked_through = FIRST_BAR
    admits = first_bar_to_check(position, "M15", entry_staged_at=ENTRY_DECIDED)
    assert not admits(FIRST_BAR)
    assert admits(FIRST_BAR + timedelta(minutes=15))


# ── Parity with the replay ───────────────────────────────────────────────


@pytest.mark.parametrize("seed", range(40))
def test_the_live_book_walks_every_bar_as_the_replay_does(seed):
    """Random brackets on a random walk: the same fills, bar for bar."""
    generator = random.Random(seed)
    action = generator.choice([SignalAction.LONG, SignalAction.SHORT])
    direction = 1 if action is SignalAction.LONG else -1
    entry = 100.0
    stop = entry - direction * generator.uniform(1.0, 4.0)
    target = entry + direction * generator.uniform(2.0, 9.0)
    first = entry + direction * generator.uniform(0.5, 2.0) if generator.random() < 0.6 else None
    share = generator.choice([25.0, 50.0, 100.0])
    to_entry = generator.random() < 0.7
    # A third of the cycles rest on one target, ``tp``, with no tp1/tp2 beside it.
    single = generator.random() < 0.3
    first, second, single_target = (None, None, target) if single else (first, target, None)

    simulator = FillSimulator()
    simulated = simulator.open_position(
        symbol="XAUUSD",
        action=action,
        bar_time=ENTRY_DECIDED,
        price=entry,
        quantity=4.0,
        sl=stop,
        tp1=first,
        tp2=second,
        tp=single_target,
        tp1_percent=share,
        move_sl_to_be=to_entry,
    )
    booked = cycle(
        action,
        price=entry,
        quantity=4.0,
        remaining=4.0,
        sl=stop,
        tp1=first,
        tp2=second,
        tp=single_target,
        tp1_percent=share,
        move_sl_to_be=to_entry,
    )

    price = entry
    for step in range(200):
        open_time = FIRST_BAR + timedelta(minutes=15 * step)
        opening = price
        price += generator.gauss(0.0, 0.8)
        high = max(opening, price) + abs(generator.gauss(0.0, 0.4))
        low = min(opening, price) - abs(generator.gauss(0.0, 0.4))
        bar = pd.Series({"open": opening, "high": high, "low": low, "close": price})

        legs_before = len(simulated.legs)
        simulator.process_bar(simulated, bar, open_time)
        fills = apply_bar(booked, open_time=open_time, high=high, low=low)

        replayed = [leg.reason.value for leg in simulated.legs[legs_before:]]
        assert [fill.action.value for fill in fills] == replayed, f"bar {step}"
        assert booked.remaining == pytest.approx(simulated.remaining, abs=1e-9)
        assert booked.tp1_filled == simulated.tp1_filled
        assert booked.sl == pytest.approx(simulated.sl)
        assert is_finished(fills, booked) == (bool(fills) and not simulated.is_open)
        if not simulated.is_open:
            break


# ── A short's target and the spread ──────────────────────────────────────


@pytest.mark.parametrize(
    ("low", "expected"),
    [(90.0, []), (89.51, []), (89.5, [SignalAction.TP2]), (88.0, [SignalAction.TP2])],
)
def test_a_shorts_target_has_to_be_cleared_by_the_margin(low, expected):
    position = cycle(SignalAction.SHORT)
    fills = apply_bar(position, open_time=FIRST_BAR, high=101.0, low=low, short_margin=0.5)

    assert [fill.action for fill in fills] == expected
    # The level booked is where the order rested, not the margin below it.
    assert all(fill.level == 90.0 for fill in fills)


def test_the_margin_leaves_stops_and_long_targets_alone():
    stopped = apply_bar(
        cycle(SignalAction.SHORT), open_time=FIRST_BAR, high=105.0, low=99.0, short_margin=0.5
    )
    reached = apply_bar(
        cycle(SignalAction.LONG), open_time=FIRST_BAR, high=110.0, low=99.0, short_margin=0.5
    )

    assert [fill.action for fill in stopped] == [SignalAction.SL]
    assert [fill.action for fill in reached] == [SignalAction.TP2]


def test_a_target_reached_inside_the_margin_is_named():
    position = cycle(SignalAction.SHORT, tp1=96.0, tp1_percent=50.0)

    assert target_inside_margin(position, low=95.8, short_margin=0.5) == 96.0
    assert target_inside_margin(position, low=96.2, short_margin=0.5) is None
    assert target_inside_margin(position, low=95.5, short_margin=0.5) is None
    position.tp1_filled = True
    assert target_inside_margin(position, low=95.8, short_margin=0.5) is None
    assert target_inside_margin(position, low=89.8, short_margin=0.5) == 90.0
    assert target_inside_margin(cycle(SignalAction.LONG), low=89.8, short_margin=0.5) is None


# ── A short's bracket judged on the bar's own ask ────────────────────────


@pytest.mark.parametrize(
    ("low", "expected"),
    [(89.6, []), (89.0, [SignalAction.TP2]), (88.0, [SignalAction.TP2])],
)
def test_a_short_target_fills_when_the_bars_ask_reaches_it(low, expected):
    position = cycle(SignalAction.SHORT)
    # Spread 1.0: the ask low is low + 1.0, so 89.6 puts it at 90.6, above 90.
    fills = apply_bar(position, open_time=FIRST_BAR, high=101.0, low=low, spread=1.0)

    assert [fill.action for fill in fills] == expected
    assert all(fill.level == 90.0 for fill in fills)


def test_a_known_spread_replaces_the_margin():
    # Bid low 89.2 clears no 5.0 margin, but its ask (89.7) is below the target.
    position = cycle(SignalAction.SHORT)
    fills = apply_bar(
        position, open_time=FIRST_BAR, high=101.0, low=89.2, short_margin=5.0, spread=0.5
    )

    assert [fill.action for fill in fills] == [SignalAction.TP2]


def test_a_short_stop_reached_by_the_ask_alone_is_booked():
    position = cycle(SignalAction.SHORT)
    # The bid high 104.6 stays under the 105 stop; its ask, 105.1, does not.
    fills = apply_bar(position, open_time=FIRST_BAR, high=104.6, low=99.0, spread=0.5)

    assert [fill.action for fill in fills] == [SignalAction.SL]
    assert fills[0].level == 105.0


def test_a_spread_leaves_longs_on_the_bid():
    position = cycle(SignalAction.LONG)
    # A long's target is a sell at the bid: 109.6 has not reached 110 whatever the ask did.
    assert apply_bar(position, open_time=FIRST_BAR, high=109.6, low=99.0, spread=1.0) == []
    fills = apply_bar(position, open_time=FIRST_BAR, high=110.0, low=99.0, spread=1.0)
    assert [fill.action for fill in fills] == [SignalAction.TP2]


def test_a_target_the_bid_touched_and_the_ask_did_not_is_named():
    position = cycle(SignalAction.SHORT)

    assert target_inside_margin(position, low=89.8, short_margin=5.0, spread=0.5) == 90.0
    assert target_inside_margin(position, low=89.4, short_margin=5.0, spread=0.5) is None
    assert target_inside_margin(position, low=90.1, short_margin=5.0, spread=0.5) is None


def test_the_us30_short_of_2026_12_07_books_tp2_on_the_bar_the_broker_filled():
    """The cycle that stayed open: TP2 50387.7, broker filled it on the 00:00 bar.

    Bars as the MT5 ingester served them (bid low, minimum spread 10 and 13
    points of 0.1). The 19:30 bid went 0.2 under the target while its ask stayed
    above; the 00:00 ask went 9 points under it.
    """
    position = OpenPosition(
        signal_uxid="0E422465E18BB0D4",
        strategy="MT5_US30_STOCH_RSI_SHORT_M15_V1",
        symbol="US30",
        action=SignalAction.SHORT,
        opened_at=datetime(2026, 12, 7, 10, 0, tzinfo=UTC),
        price=50906.4,
        quantity=0.3849,
        remaining=0.30792,
        sl=50906.4,
        tp1=50491.4,
        tp2=50387.7,
        tp1_percent=20.0,
        tp1_filled=True,
        move_sl_to_be=True,
    )
    touched_by_the_bid = apply_bar(
        position,
        open_time=datetime(2026, 12, 7, 19, 30, tzinfo=UTC),
        high=50443.5,
        low=50387.5,
        spread=1.0,
    )
    filled_by_the_ask = apply_bar(
        position,
        open_time=datetime(2026, 12, 8, 0, 0, tzinfo=UTC),
        high=50437.3,
        low=50377.4,
        spread=1.3,
    )

    assert touched_by_the_bid == []
    assert [fill.action for fill in filled_by_the_ask] == [SignalAction.TP2]
    assert filled_by_the_ask[0].quantity == pytest.approx(0.30792)
    assert is_finished(filled_by_the_ask, position)


# ── A single-target cycle: ``tp`` booked as ``TP`` ──────────────────────


def single_target(action=SignalAction.LONG, **levels) -> OpenPosition:
    """A cycle whose entry carried ``tp`` and no ``tp1``/``tp2``."""
    target = {"tp": 110.0} if action is SignalAction.LONG else {"tp": 90.0}
    return cycle(action, tp2=None, **{**target, **levels})


@pytest.mark.parametrize(
    ("action", "high", "low"),
    [(SignalAction.LONG, 111.0, 99.0), (SignalAction.SHORT, 101.0, 89.0)],
)
def test_the_single_target_closes_everything_as_tp(action, high, low):
    position = single_target(action)
    bracket_fills = walk(position, high, low)

    assert [fill.action for fill in bracket_fills] == [SignalAction.TP]
    assert bracket_fills[0].terminal and bracket_fills[0].quantity == 10.0
    assert bracket_fills[0].level == position.tp
    assert is_finished(bracket_fills, position)


def test_the_stop_still_comes_before_the_single_target():
    position = single_target(SignalAction.LONG)
    bracket_fills = walk(position, 111.0, 94.0)
    assert [fill.action for fill in bracket_fills] == [SignalAction.SL]


def test_a_short_single_target_is_judged_on_the_ask():
    """The bid reached 90 but the ask (low + spread) did not: not filled."""
    position = single_target(SignalAction.SHORT)
    bracket_fills = apply_bar(position, open_time=FIRST_BAR, high=101.0, low=89.8, spread=0.5)
    assert bracket_fills == []
    assert target_inside_margin(position, low=89.8, short_margin=0.0, spread=0.5) == 90.0
