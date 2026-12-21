"""The price column both of this engine's charts carry, on the left and on the right.

A reader looks at a position picture and a forecast picture the same way: the
levels are drawn across the chart, and every one of them is written again as a
coloured tag against the price axis, so a glance at the right-hand edge says what
the numbers are without tracing a dashed line back. The axis itself is read off at
both edges, so a price can be followed from whichever side the eye is on.

One place for all of it, as :mod:`qte_shared.chart_watermark` is one place for the
mark, so the two picture families cannot drift into looking like two products. That
includes how a price is written: :func:`format_price` is the only rule, and a tag, a
tick and a level label all go through it.

Matplotlib is imported by the caller, never here: this module only does the
arithmetic and calls back into the axis it is handed.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from typing import Any

#: Points. Small enough that a column of them fits beside a chart, large enough
#: to read on a phone once Telegram has scaled the photo down.
TAG_FONT_SIZE = 8
#: Rows of height one tag needs, so two tags never touch.
TAG_ROW_HEIGHT = 1.45
#: Grey, for the highest and the lowest price the drawn window reached. Neither
#: is a level anybody chose: they say how far the picture itself goes.
EXTREME_COLOR = "#607d8b"

#: Decimals a price of one or more is written with.
PLACES_ABOVE_ONE = 2
#: Digits a price below one keeps once its leading zeros are past. A coin quoted at
#: 0.00001234 is read as 0.000012: the zeros only say where the number is.
DIGITS_BELOW_ONE = 2
#: Most decimals a tick step is searched to, so a step that is no round decimal at
#: all cannot send the search on for ever.
MOST_TICK_PLACES = 12


def price_decimals(values: Sequence[float | None]) -> int:
    """Decimals a price in a message caption is written with.

    The candles carry no instrument precision, so it is read off the price
    level: five for a FX major (``1.08452``), three for a JPY cross or a stock
    (``155.123``), two for gold and the indices (``2345.10``, ``21000.50``).

    Only the text under a picture uses this. What is drawn on a picture is written
    by :func:`format_price`, one value at a time.
    """
    reference = max((abs(value) for value in values if value is not None), default=0.0)
    if reference < 10:
        return 5
    if reference < 1000:
        return 3
    return 2


def price_places(value: float) -> int:
    """Decimals *value* is written with on a chart.

    Two for one or more (``2345.1`` is ``2345.10``). Below one, enough to keep the
    second digit that is not a leading zero: ``0.5`` is ``0.50``, ``0.0123`` is
    ``0.012`` and ``0.00001234`` is ``0.000012``, which is what a coin priced in
    millionths needs to say anything at all.
    """
    magnitude = abs(value)
    if not math.isfinite(magnitude) or magnitude >= 1 or magnitude == 0:
        return PLACES_ABOVE_ONE
    exponent = int(f"{magnitude:e}".rpartition("e")[2])
    return DIGITS_BELOW_ONE - 1 - exponent


def format_price(value: float) -> str:
    """*value* as a chart writes a price: see :func:`price_places`."""
    return f"{value:.{price_places(value)}f}"


class PriceTags:
    """The levels a chart will write against its price axis, in drawing order.

    Two levels at the same price are one tag: a take-profit reached at exactly the
    take-profit price, or a gap whose near edge is also where an arrow points,
    would otherwise print the number twice in two colours. The later one wins,
    because a chart adds its most specific levels last.

    It is the price that decides, not how it is written. A price is kept to two
    digits, so a stop and a target a few percent apart can be written alike, and
    they are still two levels that the picture has to mark.
    """

    def __init__(self) -> None:
        self._tags: list[tuple[float, str]] = []

    def add(self, price: float | None, color: str) -> None:
        if price is None:
            return
        self._tags = [tag for tag in self._tags if not math.isclose(tag[0], price, rel_tol=1e-9)]
        self._tags.append((price, color))

    def __len__(self) -> int:
        return len(self._tags)

    def __iter__(self):
        return iter(self._tags)

    @property
    def prices(self) -> list[float]:
        return [price for price, _ in self._tags]


def label_gap(axes: Any, *, font_size: float = TAG_FONT_SIZE) -> float:
    """The least two labels on *axes* may sit apart, in price units.

    Worked out from the axis's own height in inches rather than from a constant
    share of it, so a short cell on a board spreads its labels as readably as a
    tall one drawn on its own.
    """
    lower, upper = axes.get_ylim()
    inches = axes.get_position().height * axes.figure.get_figheight()
    rows = max(inches * 72 / (font_size * TAG_ROW_HEIGHT), 1.0)
    return (upper - lower) / rows


def spread_labels(
    positions: Sequence[float], min_gap: float, lower: float, upper: float
) -> list[float]:
    """Move label positions apart to at least *min_gap*, in their price order.

    Returns the positions in the order given. A pass upwards pushes each label
    clear of the one below it; if that ran the top label off the axis, a pass
    downwards pulls the stack back under *upper*. Labels already far apart do
    not move.
    """
    if not positions:
        return []
    order = sorted(range(len(positions)), key=lambda index: positions[index])
    placed = [positions[index] for index in order]
    for index in range(1, len(placed)):
        placed[index] = max(placed[index], placed[index - 1] + min_gap)
    ceiling = upper - min_gap * 0.5
    if placed[-1] > ceiling:
        placed[-1] = ceiling
        for index in range(len(placed) - 2, -1, -1):
            placed[index] = min(placed[index], placed[index + 1] - min_gap)
    floor = lower + min_gap * 0.5
    if placed[0] < floor:
        shift = floor - placed[0]
        placed = [position + shift for position in placed]
    result = [0.0] * len(positions)
    for rank, index in enumerate(order):
        result[index] = placed[rank]
    return result


def draw_price_column(
    axes: Any,
    tags: PriceTags,
    *,
    value_transform: Any,
    gap: float | None = None,
) -> list[float]:
    """Write *tags* against the right-hand edge of *axes*, and say where they went.

    *value_transform* maps x as a share of the axis and y as a price, which is
    what both charts already build for their own labels. The returned positions
    are what the tags were spread to, for a caller that wants to keep its tick
    labels out from under them.
    """
    lower, upper = axes.get_ylim()
    spread = gap if gap is not None else label_gap(axes)
    positions = spread_labels(tags.prices, spread, lower, upper)
    for (price, color), position in zip(tags, positions, strict=True):
        axes.annotate(
            format_price(price),
            xy=(1.0, position),
            xycoords=value_transform,
            xytext=(4, 0),
            textcoords="offset points",
            va="center",
            ha="left",
            fontsize=TAG_FONT_SIZE,
            fontweight="bold",
            color="white",
            bbox={"boxstyle": "square,pad=0.28", "fc": color, "ec": color},
            annotation_clip=False,
            zorder=7,
        )
    return positions


def tick_places(ticks: Sequence[float]) -> int:
    """Decimals one set of axis ticks is written with, all alike.

    The rule of :func:`price_places` for the largest of them, and never fewer than
    the ticks need to tell each other apart: a step of 0.0025 is written to four
    places however large the price beside it is, or three ticks in a row would
    read the same.
    """
    values = [float(tick) for tick in ticks if math.isfinite(tick)]
    if not values:
        return PLACES_ABOVE_ONE
    steps = [abs(after - before) for before, after in zip(values, values[1:], strict=False)]
    step = min((gap for gap in steps if gap > 0), default=0.0)
    needed = next(
        (
            places
            for places in range(MOST_TICK_PLACES + 1)
            if step == 0 or math.isclose(round(step, places), step, rel_tol=1e-6)
        ),
        MOST_TICK_PLACES,
    )
    return max(price_places(max(abs(value) for value in values)), needed)


def price_tick_formatter(blank_near: Sequence[float] = (), gap: float = 0.0) -> Any:
    """A matplotlib formatter that writes every tick of an axis to the same places.

    Ticks within *gap* of a position in *blank_near* are left empty: a tick label
    under a price tag shows through it half-covered, and the tag says the same
    number anyway.
    """
    from matplotlib import ticker

    class PriceTicks(ticker.Formatter):
        places = PLACES_ABOVE_ONE

        def set_locs(self, locs: Sequence[float]) -> None:
            super().set_locs(locs)
            self.places = tick_places(locs)

        def __call__(self, value: float, pos: int | None = None) -> str:
            if any(abs(value - tagged) < gap for tagged in blank_near):
                return ""
            return f"{value:.{self.places}f}"

    return PriceTicks()


def draw_price_axes(
    axes: Any,
    *,
    tag_positions: Sequence[float],
    gap: float,
    label_size: float,
    label_color: str,
) -> Any:
    """Prices at both edges of *axes*: the left axis in full, the right one under the tags.

    The left edge carries every tick. The right edge carries them too, except
    where a tag already sits, so that a price can be followed from whichever side
    the eye is on. The right axis is a second one, because matplotlib gives one
    axis a single formatter for both of its sides.

    Both get a locator of their own that makes the same choice, so the two edges
    never disagree about where the ticks are.
    """
    from matplotlib import ticker

    axes.yaxis.set_major_locator(ticker.AutoLocator())
    axes.yaxis.set_major_formatter(price_tick_formatter())
    axes.yaxis.tick_left()
    axes.tick_params(axis="y", length=0, labelsize=label_size, labelcolor=label_color)

    right = axes.secondary_yaxis("right", functions=(_same, _same))
    right.yaxis.set_major_locator(ticker.AutoLocator())
    right.yaxis.set_major_formatter(price_tick_formatter(tag_positions, gap))
    right.tick_params(length=0, labelsize=label_size, labelcolor=label_color)
    right.spines["right"].set_visible(False)
    return right


def _same(value: Any) -> Any:
    return value


__all__ = [
    "EXTREME_COLOR",
    "TAG_FONT_SIZE",
    "PriceTags",
    "draw_price_axes",
    "draw_price_column",
    "format_price",
    "label_gap",
    "price_decimals",
    "price_places",
    "price_tick_formatter",
    "spread_labels",
    "tick_places",
]
