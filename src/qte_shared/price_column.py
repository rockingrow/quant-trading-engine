"""The right-hand price column both of this engine's charts carry.

A reader looks at a position picture and a forecast picture the same way: the
levels are drawn across the chart, and every one of them is written again as a
coloured tag against the price axis, so a glance at the right-hand edge says what
the numbers are without tracing a dashed line back. One place for that column, as
:mod:`qte_shared.chart_watermark` is one place for the mark, so the two picture
families cannot drift into looking like two products.

Matplotlib is imported by the caller, never here: this module only does the
arithmetic and calls back into the axis it is handed.
"""

from __future__ import annotations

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


def price_decimals(values: Sequence[float | None]) -> int:
    """Decimals a price on this chart is written with.

    The candles carry no instrument precision, so it is read off the price
    level: five for a FX major (``1.08452``), three for a JPY cross or a stock
    (``155.123``), two for gold and the indices (``2345.10``, ``21000.50``).
    """
    reference = max((abs(value) for value in values if value is not None), default=0.0)
    if reference < 10:
        return 5
    if reference < 1000:
        return 3
    return 2


def format_price(value: float, decimals: int) -> str:
    return f"{value:.{decimals}f}"


class PriceTags:
    """The levels a chart will write against its price axis, in drawing order.

    Two levels that round to the same number are one tag: a take-profit reached
    at exactly the take-profit price, or a gap whose near edge is also where an
    arrow points, would otherwise print the number twice in two colours. The
    later one wins, because a chart adds its most specific levels last.
    """

    def __init__(self, decimals: int) -> None:
        self._decimals = decimals
        self._tags: list[tuple[float, str]] = []

    def add(self, price: float | None, color: str) -> None:
        if price is None:
            return
        written = format_price(price, self._decimals)
        self._tags = [tag for tag in self._tags if format_price(tag[0], self._decimals) != written]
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
    decimals: int,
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
            format_price(price, decimals),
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


def ticks_clear_of(positions: Sequence[float], gap: float, written: Any) -> Any:
    """A tick formatter that goes blank where a price tag already states the price.

    A tick label under a tag shows through it half-covered, and the tag says the
    same number anyway, so the tick near one is dropped rather than drawn.
    """

    def tick_label(value: float, _position: int) -> str:
        if any(abs(value - tagged) < gap for tagged in positions):
            return ""
        return written(value)

    return tick_label


__all__ = [
    "EXTREME_COLOR",
    "TAG_FONT_SIZE",
    "PriceTags",
    "draw_price_column",
    "format_price",
    "label_gap",
    "price_decimals",
    "spread_labels",
    "ticks_clear_of",
]
