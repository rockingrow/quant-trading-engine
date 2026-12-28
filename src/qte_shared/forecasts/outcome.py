"""Whether a forecast came true: one line, the candles after it, one answer.

The rule is the :class:`~qte_shared.forecasts.report.ForecastTarget` the model
stated, read the way its training read history: the level is touched, or closed
beyond, before the limit is traded through and before the bars run out. A bar that
does both counts against the forecast, because which came first is not known.

Always graded from the first bar after the forecast, never from where the last
look stopped. So a restart, a repeated close and a backfilled gap all give the
same answer, and nothing has to be remembered between two looks but the answer.

Pure: candles in, outcome out.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta
from enum import Enum
from itertools import pairwise

from pydantic import AwareDatetime, BaseModel, ConfigDict

from qte_shared.forecasts.report import ForecastLine, ForecastResult
from qte_shared.models import Candle
from qte_shared.timeframes import bucket_close, timeframe_seconds

#: A question is given up as ``LOST`` once this many times its horizon has passed on
#: the clock, plus :data:`GIVE_UP_SLACK`. Bars skip weekends and holidays, and a
#: cache that was flushed is refilled, so running late is not yet running out.
GIVE_UP_FACTOR = 3
GIVE_UP_SLACK = timedelta(days=7)

#: How long an answer waits on bars that look missing. An answer is final, and a gap the
#: vendor could not fill at once is asked for again. A holiday looks the same, so after
#: this the bars there are decide.
MISSING_BARS_GRACE = timedelta(days=1)
#: A market that traded at this hour a week ago was expected to trade now.
TRADING_WEEK = timedelta(days=7)


class OutcomeState(str, Enum):
    """How one line of a forecast ended."""

    REACHED = "REACHED"
    #: The limit was traded through first.
    INVALIDATED = "INVALIDATED"
    #: Neither, in the bars the model gave it.
    EXPIRED = "EXPIRED"
    #: The candles that would tell are gone. Not a no: leave it out of a training set.
    LOST = "LOST"


class ForecastOutcome(BaseModel):
    """The answer to one line, with what a model could be trained on again."""

    model_config = ConfigDict(frozen=True)

    state: OutcomeState
    #: Close of the bar that settled it; for ``LOST``, the moment it was given up.
    settled_at: AwareDatetime
    #: Bars after the forecast, the settling one included.
    bars: int = 0
    #: The level that was reached or broken; the closing price where a close decided.
    price: float | None = None
    #: Furthest price went with and against the forecast, from the close it was made at.
    favourable: float = 0.0
    adverse: float = 0.0
    #: The settling bar did both, so it was counted against the forecast.
    is_ambiguous: bool = False

    @property
    def answer(self) -> int | None:
        """The training label: 1, 0, or ``None`` for a line nobody can grade."""
        if self.state is OutcomeState.LOST:
            return None
        return int(self.state is OutcomeState.REACHED)


def grade_line(
    line: ForecastLine, as_of: datetime, timeframe: str, candles: Sequence[Candle], now: datetime
) -> ForecastOutcome | None:
    """The outcome of *line*, or ``None`` while it is open.

    *candles* are closed, oldest first, and reach back to the bar that closed at
    *as_of*. When they do not, nothing is concluded from them.
    """
    target = line.target
    if target is None:
        return None
    source = next(
        (candle for candle in candles if bucket_close(candle.open_time, timeframe) == as_of), None
    )
    if source is not None:
        settled = _race(line, source.close, timeframe, candles, as_of)
        if settled is not None:
            if _awaits_bars(candles, as_of, settled.settled_at, timeframe, now):
                return None
            return settled
    span = timedelta(seconds=timeframe_seconds(timeframe)) * target.horizon_bars
    if now > as_of + GIVE_UP_FACTOR * span + GIVE_UP_SLACK:
        return ForecastOutcome(state=OutcomeState.LOST, settled_at=now)
    return None


def _awaits_bars(
    candles: Sequence[Candle], as_of: datetime, until: datetime, timeframe: str, now: datetime
) -> bool:
    """Whether bars between *as_of* and *until* are missing and may still be filled in.

    A nightly break or a weekend is no gap: the week before has none of those bars either.
    """
    bar_length = timedelta(seconds=timeframe_seconds(timeframe))
    open_times = [candle.open_time for candle in candles]
    traded = set(open_times)
    for earlier, following in pairwise(open_times):
        if not as_of <= following < until or now >= following + MISSING_BARS_GRACE:
            continue
        absent = earlier + bar_length
        while absent < following:
            if absent - TRADING_WEEK in traded:
                return True
            absent += bar_length
    return False


def _race(
    line: ForecastLine,
    reference: float,
    timeframe: str,
    candles: Sequence[Candle],
    as_of: datetime,
) -> ForecastOutcome | None:
    target = line.target
    assert target is not None
    sign = 1 if line.direction == "UP" else -1
    favourable = adverse = 0.0
    following = [candle for candle in candles if candle.open_time >= as_of]
    for bars, candle in enumerate(following[: target.horizon_bars], start=1):
        with_it, against_it = (candle.high, candle.low) if sign > 0 else (candle.low, candle.high)
        favourable = max(favourable, (with_it - reference) * sign)
        adverse = max(adverse, (reference - against_it) * sign)
        level = target.price + target.slope_per_bar * bars
        if target.basis == "touch":
            is_reached, price = (with_it - level) * sign >= 0, level
        else:
            is_reached, price = (candle.close - level) * sign > 0, candle.close
        is_broken = target.limit is not None and (target.limit - against_it) * sign > 0
        if is_broken:
            state, price = OutcomeState.INVALIDATED, target.limit
        elif is_reached:
            state = OutcomeState.REACHED
        elif bars == target.horizon_bars:
            state, price = OutcomeState.EXPIRED, candle.close
        else:
            continue
        return ForecastOutcome(
            state=state,
            settled_at=bucket_close(candle.open_time, timeframe),
            bars=bars,
            price=price,
            favourable=favourable,
            adverse=adverse,
            is_ambiguous=is_broken and is_reached,
        )
    return None


def grade_result(
    result: ForecastResult,
    known: Sequence[ForecastOutcome | None],
    candles: Sequence[Candle],
    now: datetime,
) -> tuple[ForecastOutcome | None, ...]:
    """Every line's outcome, in the order of the lines. One already *known* is final."""
    if result.as_of is None:
        return tuple(known)
    return tuple(
        outcome or grade_line(line, result.as_of, result.timeframe, candles, now)
        for line, outcome in zip(result.lines, known, strict=True)
    )


__all__ = ["ForecastOutcome", "OutcomeState", "grade_line", "grade_result"]
