"""How a forecast is graded: by the rule its model stated, and by nothing newer."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import numpy as np
import pytest
from pydantic import ValidationError

from qte_shared.forecasts import ForecastLine, OutcomeState
from qte_shared.forecasts.outcome import grade_line
from qte_shared.models import Candle

AS_OF = datetime(2026, 12, 21, tzinfo=UTC)
HOUR = timedelta(hours=1)
FLAT = (101.0, 99.0, 100.0)


def bars(*following: tuple[float, float, float], reference: float = 100.0) -> list[Candle]:
    """The bar the forecast was made on, then ``(high, low, close)`` for each after it."""
    prices = [(reference, reference, reference), *following]
    return [
        Candle(
            symbol="XAUUSD",
            timeframe="H1",
            open_time=AS_OF + (place - 1) * HOUR,
            open=close,
            high=high,
            low=low,
            close=close,
        )
        for place, (high, low, close) in enumerate(prices)
    ]


def grade(target: dict, candles: list[Candle], direction: str = "UP", now=AS_OF + 9 * HOUR):
    line = ForecastLine(label="Gap", direction=direction, target={"horizon_bars": 3, **target})
    return grade_line(line, AS_OF, "H1", candles, now)


def test_a_touch_counts_from_the_first_bar_after_and_includes_the_level():
    outcome = grade({"price": 105}, bars(FLAT, (105, 98, 102)))
    assert (outcome.state, outcome.bars, outcome.price) == (OutcomeState.REACHED, 2, 105)
    assert outcome.settled_at == AS_OF + 2 * HOUR
    assert (outcome.favourable, outcome.adverse, outcome.answer) == (5, 2, 1)
    # The bar it was made on had already been there: that answers nothing.
    assert grade({"price": 100.5, "horizon_bars": 9}, bars(reference=101)) is None


def test_a_close_has_to_end_beyond_a_level_that_moves():
    target = {"price": 103, "slope_per_bar": -1, "basis": "close"}
    # Traded through at once, but closed beyond only once the line had come down.
    outcome = grade(target, bars((110, 99, 102), (102, 99, 101), (102, 99, 100.5)))
    assert (outcome.state, outcome.bars, outcome.price) == (OutcomeState.REACHED, 3, 100.5)
    # Closing exactly on it is not beyond it.
    assert grade(target | {"horizon_bars": 9}, bars((110, 99, 102))) is None


def test_the_limit_ends_it_and_wins_a_bar_that_did_both():
    broken = grade({"price": 105, "limit": 97}, bars((101, 97, 98), (102, 96.9, 99)))
    assert (broken.state, broken.bars, broken.price) == (OutcomeState.INVALIDATED, 2, 97)
    assert broken.answer == 0 and not broken.is_ambiguous
    both = grade({"price": 105, "limit": 97}, bars((106, 96, 100)))
    assert both.state is OutcomeState.INVALIDATED and both.is_ambiguous


def test_it_expires_on_the_last_bar_it_was_given_and_no_later():
    assert grade({"price": 105}, bars(FLAT, FLAT)) is None
    outcome = grade({"price": 105}, bars(FLAT, FLAT, FLAT, (120, 99, 100)))
    assert (outcome.state, outcome.bars, outcome.answer) == (OutcomeState.EXPIRED, 3, 0)


def test_a_forecast_down_is_the_same_question_upside_down():
    outcome = grade({"price": 95, "limit": 103}, bars(FLAT, (102, 95, 96)), "DOWN")
    assert (outcome.state, outcome.favourable, outcome.adverse) == (OutcomeState.REACHED, 5, 2)
    outcome = grade({"price": 95, "limit": 103}, bars((103.1, 99, 100)), "DOWN")
    assert outcome.state is OutcomeState.INVALIDATED


def test_missing_candles_decide_nothing_until_long_after_the_end():
    # The window starts after the forecast: the touch may have been in what is gone.
    gone = bars(FLAT, (106, 99, 100), FLAT, FLAT)[2:]
    assert grade({"price": 105}, gone, now=AS_OF + 24 * HOUR) is None
    outcome = grade({"price": 105}, gone, now=AS_OF + timedelta(days=8))
    assert outcome.state is OutcomeState.LOST and outcome.answer is None


def test_a_line_without_a_target_is_never_graded_and_a_target_needs_a_direction():
    line = ForecastLine(label="Inside bar", price_low=105)
    assert grade_line(line, AS_OF, "H1", bars((200, 1, 100)), AS_OF + 99999 * HOUR) is None
    with pytest.raises(ValidationError, match="must say UP or DOWN"):
        ForecastLine(label="Gap", target={"price": 1, "horizon_bars": 1})


def race(highs, lows, closes, *, horizon, direction, neckline, slope, limit):
    """The rule the pattern models are trained on, restated from their repository."""
    ahead = np.arange(1, min(len(closes) - 1, horizon) + 1)
    against = lows[ahead] < limit if direction > 0 else highs[ahead] > limit
    beyond = (closes[ahead] - (neckline + slope * ahead)) * direction > 0
    reached = np.flatnonzero(against | beyond)
    if not len(reached):
        return None, None
    return not bool(against[reached[0]]), int(ahead[reached[0]])


def test_it_agrees_with_the_rule_the_models_are_trained_on():
    chooser = np.random.default_rng(7)
    seen = set()
    for _ in range(300):
        closes = 100 + np.cumsum(chooser.normal(0, 1, 60))
        highs, lows = closes + chooser.random(60), closes - chooser.random(60)
        direction = int(chooser.choice([-1, 1]))
        question = {
            "neckline": closes[0] + direction * 4,
            "slope": float(chooser.normal(0, 0.05)),
            "limit": closes[0] - direction * 4,
            "horizon": 40,
        }
        answer, settled = race(highs, lows, closes, direction=direction, **question)
        candles = bars(*zip(highs[1:], lows[1:], closes[1:], strict=True), reference=closes[0])
        outcome = grade(
            {
                "price": question["neckline"],
                "slope_per_bar": question["slope"],
                "basis": "close",
                "limit": question["limit"],
                "horizon_bars": 40,
            },
            candles,
            "UP" if direction > 0 else "DOWN",
        )
        expected = {True: "REACHED", False: "INVALIDATED", None: "EXPIRED"}[answer]
        assert (outcome.state.value, outcome.bars) == (expected, settled or 40)
        seen.add(expected)
    assert seen == {"REACHED", "INVALIDATED", "EXPIRED"}


def _week_with_a_nightly_break() -> list[Candle]:
    """Hourly bars from eight days before ``AS_OF`` to nine hours after, none at 03:00."""
    [flat] = bars()
    opens = (AS_OF + place * HOUR for place in range(-8 * 24, 9))
    return [flat.model_copy(update={"open_time": moment}) for moment in opens if moment.hour != 3]


def test_an_answer_past_missing_bars_waits_for_them_and_then_does_without():
    target = {"price": 105, "limit": 97, "horizon_bars": 9}
    whole = [
        candle.model_copy(
            update={AS_OF + HOUR: {"low": 96.0}, AS_OF + 5 * HOUR: {"high": 106.0}}.get(
                candle.open_time, {}
            )
        )
        for candle in _week_with_a_nightly_break()
    ]
    holed = [candle for candle in whole if candle.open_time != AS_OF + HOUR]
    assert grade(target, holed) is None
    # Filled in, the bar that broke the limit decides.
    assert grade(target, whole).state is OutcomeState.INVALIDATED
    # Never filled in, as on a holiday, the bars there are decide.
    assert grade(target, holed, now=AS_OF + 27 * HOUR).state is OutcomeState.REACHED


def test_a_break_the_market_takes_every_day_holds_nothing_up():
    candles = [
        candle.model_copy(update={"high": 106.0})
        if candle.open_time == AS_OF + 5 * HOUR
        else candle
        for candle in _week_with_a_nightly_break()
    ]
    outcome = grade({"price": 105, "horizon_bars": 9}, candles)
    assert (outcome.state, outcome.bars) == (OutcomeState.REACHED, 5)
