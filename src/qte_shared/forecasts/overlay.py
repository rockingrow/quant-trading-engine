"""The forecasts a trade's chart shows behind its candles.

Picks what is worth drawing and says where, in the bars of the chart that will draw
it. A forecast has a timeframe of its own, so an H4 level lands on an M15 chart by
time, and its slope is carried over by the length of a bar.

**Nothing from after the picture.** A chart can be drawn long after the bar it ends on
(a restart, a redraw the broker asks for), and by then the outcome may be known. It is
left out: the forecast is drawn open, as it was at that bar.

Not re-exported by the package: it reads stored rows, and a model repository importing
the contract should not need a database driver.
"""

from __future__ import annotations

from collections.abc import Collection, Sequence
from dataclasses import dataclass, replace
from datetime import datetime

from qte_shared.db.forecasts import StoredForecast
from qte_shared.forecasts.outcome import OutcomeState
from qte_shared.models import Candle
from qte_shared.timeframes import bucket_close, timeframe_seconds

#: Most levels one chart carries. It is about a trade, and they are its background.
MOST_OVERLAYS = 6
#: Two levels of one model closer than this share of the chart's height are one level:
#: a gap still open is forecast again every day.
SAME_LEVEL_SHARE = 0.005


@dataclass(frozen=True, slots=True)
class ForecastOverlay:
    """One forecast level, placed on the bars of one chart."""

    model: str
    timeframe: str
    is_up: bool
    #: The level at ``starts_bar``, and what it gains with every bar of the chart.
    price: float
    slope_per_bar: float
    #: Counted from the first bar shown; negative when it was made before that.
    starts_bar: int
    #: The bar it was settled on, or ``None`` while it is open.
    ends_bar: int | None = None
    state: OutcomeState | None = None

    def price_at(self, bar: float) -> float:
        return self.price + self.slope_per_bar * (bar - self.starts_bar)


def place_forecasts(
    forecasts: Sequence[StoredForecast],
    candles: Sequence[Candle],
    timeframe: str,
    *,
    first_shown: int,
    last_shown: int,
    price_low: float,
    price_high: float,
) -> list[ForecastOverlay]:
    """What to draw on the bars *first_shown* to *last_shown* of *candles*.

    *forecasts* come newest first and *candles* oldest first, reaching back past the
    window where they can, so a line made before it keeps its slope. Levels the price
    axis does not reach are left out rather than allowed to stretch it.
    """
    known_until = bucket_close(candles[last_shown].open_time, timeframe)
    shown_since = candles[first_shown].open_time
    placed: list[ForecastOverlay] = []
    for forecast in forecasts:
        result = forecast.result
        if result.as_of is None or result.as_of > known_until:
            continue
        starts = _bar_before(candles, result.as_of)
        for line, outcome in zip(result.lines, forecast.outcomes, strict=True):
            target = line.target
            if target is None or (starts is None and target.slope_per_bar):
                continue
            if outcome is not None and outcome.settled_at > known_until:
                outcome = None
            if outcome is not None and (
                outcome.state is OutcomeState.LOST or outcome.settled_at <= shown_since
            ):
                continue
            ends = None if outcome is None else _bar_before(candles, outcome.settled_at)
            overlay = ForecastOverlay(
                model=result.model,
                timeframe=result.timeframe,
                is_up=line.direction == "UP",
                price=target.price,
                slope_per_bar=target.slope_per_bar
                * timeframe_seconds(timeframe)
                / timeframe_seconds(result.timeframe),
                starts_bar=(-1 if starts is None else starts - first_shown),
                ends_bar=None if ends is None else ends - first_shown,
                state=None if outcome is None else outcome.state,
            )
            last_bar = last_shown - first_shown if overlay.ends_bar is None else overlay.ends_bar
            if not price_low <= overlay.price_at(last_bar) <= price_high:
                continue
            _add(placed, overlay, (price_high - price_low) * SAME_LEVEL_SHARE)
    return placed


def limited(
    overlays: Sequence[ForecastOverlay], models: Collection[str] | None = None
) -> tuple[ForecastOverlay, ...]:
    """The newest :data:`MOST_OVERLAYS`, of *models* alone when given."""
    chosen = [overlay for overlay in overlays if models is None or overlay.model in models]
    return tuple(chosen[:MOST_OVERLAYS])


def _add(placed: list[ForecastOverlay], overlay: ForecastOverlay, tolerance: float) -> None:
    """Append *overlay*, or let a newer one of the same level reach back to its start."""
    for position, newer in enumerate(placed):
        if (
            (newer.model, newer.timeframe, newer.is_up)
            == (overlay.model, overlay.timeframe, overlay.is_up)
            and not newer.slope_per_bar
            and not overlay.slope_per_bar
            and abs(newer.price - overlay.price) <= tolerance
        ):
            starts_bar = min(newer.starts_bar, overlay.starts_bar)
            placed[position] = replace(newer, starts_bar=starts_bar)
            return
    placed.append(overlay)


def _bar_before(candles: Sequence[Candle], moment: datetime) -> int | None:
    """The last bar that had opened before *moment*; ``None`` before all of them."""
    return next(
        (
            position
            for position in reversed(range(len(candles)))
            if candles[position].open_time < moment
        ),
        None,
    )


__all__ = ["MOST_OVERLAYS", "ForecastOverlay", "limited", "place_forecasts"]
