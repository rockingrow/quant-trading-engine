"""A stored cycle's resting bracket, walked one closed bar at a time.

The broker holds every entry's stop and targets as resting orders and fills them
without QTE ever being told (``docs/broker-contract.md``, "What QTE does not
do"). The replay never had that gap — its
:class:`~qte_backtest.execution.FillSimulator` fills the bracket from each bar's
range and ``_sync_cycle`` drops the cycle — so the live runner was the only
driver that kept a filled cycle open forever. This module is the book side of
that rule, shared so the runner infers exactly what the replay simulates:

* the **stop first**, before any target — a bar whose range covers both is
  taken as stopped, as in the replay;
* then ``TP1``, taking ``tp1_percent`` of the **entry** size, and moving the
  stop to the entry when ``move_sl_to_be`` asks for it — for the *next* bar,
  never re-tested on the bar that moved it;
* then ``TP2``, closing what is left.

A single-target cycle (its entry carried ``tp``, no ``tp1``/``tp2``) has one
target: the stop first, then ``tp``, booked as ``TP`` and closing everything.

Book transitions only: no fill prices, costs or P&L, which stay the simulator's.

What the raw bar can and cannot say live, on MT5's bid bars:

* a long's stop and targets are sells, filled at the bid the bar records;
* a short's are buys, filled at the ask. A rising ask reaches the stop before the
  bid does, so the broker fills no later than the bar shows it;
* a falling **bid reaches a short's target before the ask does**, so a bare touch
  would book a fill the broker has not made and drop a short it still holds.

So a short's bracket is judged on the **ask of the same bar** when the bar says
where it was: ``spread``, the smallest ask-minus-bid distance the bar saw (MT5
records it per bar). ``low + spread`` is the lowest the ask can have traded, so
a target at or above it is one the ask could reach — the fill the broker made —
and one below it is one the ask never reached; ``high + spread`` at or above the
stop is a stop the ask surely reached. The only error left is the spread at that
very tick being wider than the bar's minimum.

A bar without a spread falls back to ``short_margin``: the distance the bid has
to clear a short's target by, the stop staying on the bid. Both are zero by
default, which is the replay's own rule.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from qte_shared.models import QUANTITY_EPSILON, OpenPosition, SignalAction
from qte_shared.timeframes import bucket_close


@dataclass(frozen=True, slots=True)
class BracketFill:
    """One resting order the bar filled, as the book saw it."""

    action: SignalAction
    #: The level the order rested at — not a fill price; a gap fills worse.
    level: float
    #: Size closed by this fill; ``None`` when the cycle's size is unknown.
    quantity: float | None
    bar_open_time: datetime
    #: Whether this fill ended the cycle.
    terminal: bool


def touched(level: float | None, direction: int, high: float, low: float, *, is_stop: bool) -> bool:
    """Whether a bar's range reached *level* — the replay's own rule.

    A long's stop sits below and its target above; a short is the mirror.
    """
    if level is None:
        return False
    stop_below = (direction == 1) == is_stop
    return low <= level if stop_below else high >= level


def _target_reached(
    level: float | None, direction: int, high: float, low: float, short_margin: float
) -> bool:
    """A target's touch rule; a short's has to be cleared by *short_margin*."""
    if level is not None and direction == -1:
        level -= short_margin
    return touched(level, direction, high, low, is_stop=False)


def _direction(position: OpenPosition) -> int | None:
    if position.action is SignalAction.LONG:
        return 1
    if position.action is SignalAction.SHORT:
        return -1
    return None


def apply_bar(
    position: OpenPosition,
    *,
    open_time: datetime,
    high: float,
    low: float,
    short_margin: float = 0.0,
    spread: float | None = None,
) -> list[BracketFill]:
    """Book whatever of *position*'s bracket the bar filled; mutate it in place.

    Returns the fills in the order they happened, ``[]`` when the bar touched
    nothing. After a terminal fill the caller ends the cycle. A cycle restored
    without a size (``remaining is None``) still ends on its stop or its last
    target; a first target on it is recorded and moves the stop, but closes no
    known amount.

    *high* and *low* are bid prices. *spread*, when known, puts a short's stop
    and targets on the bar's ask (``high + spread``, ``low + spread``) and
    *short_margin* is not used. Without it, *short_margin*, in price units, is
    how far below a short's target the bid has to reach. Longs ignore both.
    """
    direction = _direction(position)
    if direction is None:
        return []
    if direction == -1 and spread is not None:
        # The short's resting orders are buys: judge them on the bar's ask.
        high, low, short_margin = high + spread, low + spread, 0.0
    fills: list[BracketFill] = []

    if position.sl is not None and touched(position.sl, direction, high, low, is_stop=True):
        stop_moved = position.tp1_filled and bool(position.move_sl_to_be)
        fills.append(
            BracketFill(
                action=SignalAction.R_SL if stop_moved else SignalAction.SL,
                level=position.sl,
                quantity=position.remaining,
                bar_open_time=open_time,
                terminal=True,
            )
        )
        position.remaining = 0.0 if position.remaining is not None else None
        return fills

    if position.tp is not None:
        # A single-target cycle: its one target closes the whole position.
        if _target_reached(position.tp, direction, high, low, short_margin):
            fills.append(
                BracketFill(
                    action=SignalAction.TP,
                    level=position.tp,
                    quantity=position.remaining,
                    bar_open_time=open_time,
                    terminal=True,
                )
            )
            position.remaining = 0.0 if position.remaining is not None else None
        return fills

    if (
        position.tp1 is not None
        and not position.tp1_filled
        and _target_reached(position.tp1, direction, high, low, short_margin)
    ):
        closed = None
        if position.remaining is not None and position.quantity is not None:
            tp1_share = (position.tp1_percent or 100.0) / 100.0
            closed = min(position.remaining, position.quantity * tp1_share)
            position.remaining = max(0.0, position.remaining - closed)
        position.tp1_filled = True
        if position.move_sl_to_be and position.price is not None:
            position.sl = position.price
        finished = position.is_flat
        fills.append(
            BracketFill(
                action=SignalAction.TP1,
                level=position.tp1,
                quantity=closed,
                bar_open_time=open_time,
                terminal=finished,
            )
        )
        if finished:
            return fills

    if position.tp2 is not None and _target_reached(
        position.tp2, direction, high, low, short_margin
    ):
        fills.append(
            BracketFill(
                action=SignalAction.TP2,
                level=position.tp2,
                quantity=position.remaining,
                bar_open_time=open_time,
                terminal=True,
            )
        )
        position.remaining = 0.0 if position.remaining is not None else None
    return fills


def target_inside_margin(
    position: OpenPosition, *, low: float, short_margin: float, spread: float | None = None
) -> float | None:
    """A short's pending target the bid reached but :func:`apply_bar` did not book.

    With a *spread* that is a target the bid touched and the bar's ask did not:
    the broker did not fill it. Without one, a target inside *short_margin*,
    which nothing can settle either way — the cycle stays booked open and a
    caller reports it rather than guessing. ``None`` for a long, and for a bar
    that stayed above every pending target or booked it.
    """
    if _direction(position) != -1:
        return None
    clearance = spread if spread is not None else short_margin
    pending = [None if position.tp1_filled else position.tp1, position.tp2, position.tp]
    for level in pending:
        if level is not None and level - clearance < low <= level:
            return level
    return None


def is_finished(fills: list[BracketFill], position: OpenPosition) -> bool:
    """Whether the fills just booked ended the cycle."""
    return any(fill.terminal for fill in fills) or (
        position.remaining is not None and position.remaining <= QUANTITY_EPSILON
    )


def first_bar_to_check(
    position: OpenPosition, timeframe: str, *, entry_staged_at: datetime | None = None
) -> Callable[[datetime], bool]:
    """Which bars, by open time, come after this cycle's entry.

    In order of preference:

    1. after the last bar a fill was booked on (``bracket_checked_through``);
    2. bars that closed after the entry was staged — the outbox row's
       ``created_at``. Needed for cycles opened before signals were stamped at
       their bar's close, whose ``opened_at`` is the entry bar's *open* time and
       would otherwise let the entry bar test its own bracket;
    3. bars opening at or after ``opened_at``, which the current build stamps
       at the entry bar's close.
    """
    checked_through = position.bracket_checked_through
    if checked_through is not None:
        return lambda open_time: open_time > checked_through
    if entry_staged_at is not None:
        return lambda open_time: bucket_close(open_time, timeframe) > entry_staged_at
    opened_at = position.opened_at
    return lambda open_time: open_time >= opened_at


__all__ = [
    "BracketFill",
    "apply_bar",
    "first_bar_to_check",
    "is_finished",
    "target_inside_margin",
    "touched",
]
