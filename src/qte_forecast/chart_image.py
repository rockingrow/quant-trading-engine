"""Draw one symbol's forecasts as a PNG: candles, what each model saw, what may come next.

One picture holds every chart of the symbol: a column for each model, and in it the
longest timeframe on top. Everything right of the vertical line is hypothetical, and says
so. The picture is often forwarded without its message, so it carries the moment, the
model and its verdict, and the baseline beside every percentage.

A forecast that has its answer is drawn again with the candles that followed: what was
expected fades, and what happened is marked. The window before it stays the one it was
made on, so the two pictures can be compared.

Pure and synchronous: results and their candles in, PNG bytes out. It draws through
matplotlib's ``Figure`` and never through ``pyplot``, whose state is global, so it
needs no lock in the worker thread it runs in. matplotlib comes with the ``charts``
extra; without it the service sends its text alone.
"""

from __future__ import annotations

import io
import math
import textwrap
from collections.abc import Sequence
from datetime import UTC, datetime, tzinfo
from typing import Any

from qte_forecast.model_runner import ModelAnswer
from qte_shared.chart_watermark import draw_watermark
from qte_shared.forecasts import (
    ChartLine,
    ChartPoint,
    ChartScenario,
    ForecastChart,
    ForecastOutcome,
    ForecastResult,
    OutcomeState,
)
from qte_shared.models import Candle
from qte_shared.price_column import (
    EXTREME_COLOR,
    PriceTags,
    draw_price_axes,
    draw_price_column,
    label_gap,
)
from qte_shared.timeframes import timeframe_seconds

#: Candles shown: enough to see a move in, few enough to tell them apart.
FEWEST_CANDLES = 90
MOST_CANDLES = 600
#: Candles kept before the oldest point of a pattern, or the oldest open zone.
LEAD_CANDLES = 14
#: Candles a cell of the stated size holds at the legibility the sizes were chosen
#: for. Past it the cell grows wider instead of squeezing them, up to the point
#: where :data:`LONGEST_SIDE` caps the picture.
CANDLES_PER_CELL = 300
#: Widest the hypothetical margin gets, in candles. It is a share of the window,
#: so without a cap a long window would spend a quarter of itself on empty space.
MOST_MARGIN_CANDLES = round(CANDLES_PER_CELL * 0.28)
#: How far past the candles and the levels a zone may open the price axis, as a
#: share of what they already span. Everything else on the chart sets the frame
#: first; this is only what a shaded band is allowed to add to it.
MOST_ZONE_REACH = 0.15

INK = "#191919"
SECONDARY_INK = "#666666"
GRID_COLOR = "#e7e7e7"
CANDLE_COLOR = "#4a4a4a"
HYPOTHETICAL_FILL = "#f4f4f4"
#: The first scenario, and with it the pattern it belongs to; then the second.
SCENARIO_COLORS = ("#257de0", "#f47230")

#: How each outcome is marked: colour, and the word beside it.
OUTCOME_STYLES = {
    OutcomeState.REACHED: ("#2e9d4f", "Reached"),
    OutcomeState.INVALIDATED: ("#d32f2f", "Broken"),
    OutcomeState.EXPIRED: ("#7a7a7a", "Expired"),
}
#: How much of an arrow is left once the market has answered.
FADED = 0.4

#: Inches, on its own and as one of several. The type keeps its size in both, so it
#: is larger beside the candles on a board, which a phone shows much smaller.
LONE_CELL = (10.4, 6.2)
BOARD_CELL = (8.2, 5.4)
#: Inches above the columns for their models' names.
HEADING_HEIGHT = 0.55
#: Telegram scales a photo down to this many pixels on its longer side.
LONGEST_SIDE = 2560
SHARPEST_DPI = 125
#: Inches kept to the right of the candles for the price column: the tick labels
#: and the tags over them, as the position picture carries them. A fixed width
#: rather than a share of the cell, because a price tag is the same size whether
#: the chart beside it is a tall one of its own or one column of a board.
PRICE_COLUMN = 0.66
#: Pixels kept clear between a price label and the edge of its cell.
LABEL_PADDING = 4
#: Points, for the prices down both edges of a chart.
TICK_LABEL_SIZE = 9.5
#: Most of a cell the column may take, so a narrow cell still shows candles.
MOST_PRICE_COLUMN = 0.13

Window = Sequence[Candle]


def charts_available() -> bool:
    """Whether the ``charts`` extra is installed in this environment."""
    try:
        import matplotlib  # noqa: F401
    except ImportError:
        return False
    return True


def board_columns(answers: Sequence[ModelAnswer]) -> list[list[ModelAnswer]]:
    """A column for each model, in the order given, each from its longest timeframe down."""
    columns: dict[str, list[ModelAnswer]] = {}
    for answer in answers:
        columns.setdefault(answer.result.model, []).append(answer)
    return [
        sorted(column, key=lambda answer: -timeframe_seconds(answer.result.timeframe))
        for column in columns.values()
    ]


def render_forecast_board(answers: Sequence[ModelAnswer], display_zone: tzinfo = UTC) -> bytes:
    """The one picture of *answers*, which are about one symbol and all have a chart."""
    if not answers or any(entry.result.chart is None or not entry.candles for entry in answers):
        raise ValueError("there is nothing to draw")
    from matplotlib.backends.backend_agg import FigureCanvasAgg
    from matplotlib.figure import Figure

    columns = board_columns(answers)
    cell_width, cell_height = LONE_CELL if len(answers) == 1 else BOARD_CELL
    # Worked out once, here, because the widest window decides the cell every column
    # is drawn in, and each cell then draws the window it asked for.
    shown_counts = [[_window_of(answer) for answer in column] for column in columns]
    widest = max(max(column) for column in shown_counts)
    cell_width *= min(max(widest / CANDLES_PER_CELL, 1.0), MOST_CANDLES / CANDLES_PER_CELL)
    price_column = min(PRICE_COLUMN / cell_width, MOST_PRICE_COLUMN)
    heading = HEADING_HEIGHT if len(columns) > 1 else 0.0
    width = cell_width * len(columns)
    height = cell_height * max(map(len, columns)) + heading
    dpi = min(SHARPEST_DPI, LONGEST_SIDE / max(width, height))
    figure = Figure(figsize=(width, height), dpi=dpi, facecolor="white")
    canvas = FigureCanvasAgg(figure)
    for across, column in enumerate(columns):
        left = cell_width * across
        if heading:
            figure.text(
                (left + 0.075 * cell_width) / width,
                1 - 0.5 * heading / height,
                column[0].result.model,
                fontsize=17,
                fontweight="bold",
                color=SCENARIO_COLORS[0],
                va="center",
            )
        for down, answer in enumerate(column):
            bottom = height - heading - cell_height * (down + 1)
            _draw_cell(
                figure,
                (left / width, bottom / height, cell_width / width, cell_height / height),
                answer,
                display_zone,
                shown_count=shown_counts[across][down],
                price_column=price_column,
                # The heading has said it already.
                model_name="" if heading else answer.result.model,
                caption_length=round(14.4 * cell_width),
            )
    encoded = io.BytesIO()
    canvas.print_png(encoded)
    return encoded.getvalue()


def _draw_cell(
    figure: Any,
    place: tuple[float, float, float, float],
    answer: ModelAnswer,
    display_zone: tzinfo,
    *,
    shown_count: int,
    price_column: float,
    model_name: str,
    caption_length: int,
) -> None:
    """One chart with its title and caption, inside *place* of the figure."""
    left, bottom, width, height = place
    result, chart = answer.result, answer.result.chart
    assert chart is not None
    shown = answer.candles[-shown_count:]
    after_count = _bars_after(answer)
    axes = figure.add_axes(
        (
            left + 0.075 * width,
            bottom + 0.075 * height,
            (0.905 - price_column) * width,
            0.775 * height,
        )
    )
    drawing = _Drawing(axes, chart, answer.candles, shown_count, display_zone, after_count)
    drawing.draw(result, answer.outcomes)
    keep_labels_inside(figure, axes, left)
    figure.text(
        left + 0.075 * width,
        bottom + 0.945 * height,
        f"{result.symbol} {result.timeframe}: {chart.title}",
        fontsize=15,
        fontweight="bold",
        color=INK,
    )
    moment = (result.as_of or shown[-1].open_time).astimezone(display_zone)
    parts = (
        "STALE DATA" if result.stale else "",
        f"{moment:%Y-%m-%d %H:%M %Z}",
        result.provider,
        model_name,
        # Answered, the picture is what there is to read.
        "" if any(answer.outcomes) else result.note,
    )
    figure.text(
        left + 0.075 * width,
        bottom + 0.925 * height,
        textwrap.shorten(
            " · ".join(part for part in parts if part), caption_length, placeholder="…"
        ),
        fontsize=9,
        color=SECONDARY_INK,
        va="top",
    )


def keep_labels_inside(figure: Any, axes: Any, left_edge: float) -> None:
    """Move the left side of *axes* in until its price labels sit inside their cell.

    The room the labels get is a share of the cell, and a price written to eight
    decimals does not fit in what four fit in comfortably. Rather than guess how
    wide a label will be, the figure is asked once it has been drawn: whatever
    reaches past *left_edge* (a share of the figure) is taken off the axis, so the
    candles give way a little and no digit is cut off.
    """
    labels = axes.yaxis.get_tightbbox(figure.canvas.get_renderer())
    if labels is None:
        return
    overflow = left_edge * figure.bbox.width + LABEL_PADDING - labels.x0
    if overflow <= 0:
        return
    x0, y0, width, height = axes.get_position().bounds
    shift = overflow / figure.bbox.width
    axes.set_position((x0 + shift, y0, width - shift, height))


def _candles_to_show(chart: ForecastChart, candles: Window) -> int:
    def age(moment: datetime) -> int:
        return len(candles) - 1 - _position(candles, moment)

    # A zone reaches as far back as a pattern does: a model's oldest open level is
    # the reason to go this far at all. Older than the window, it starts at the edge.
    wanted = [FEWEST_CANDLES]
    wanted += [age(point.time) + LEAD_CANDLES for point in chart.path]
    wanted += [age(zone.since) + LEAD_CANDLES for zone in chart.zones]
    return min(max(wanted), MOST_CANDLES)


def _bars_after(answer: ModelAnswer) -> int:
    """Candles that followed the forecast; none when it has just been made."""
    as_of = answer.result.as_of
    if as_of is None or not answer.outcomes:
        return 0
    # One at least is kept to draw the forecast from.
    return min(sum(candle.open_time >= as_of for candle in answer.candles), len(answer.candles) - 1)


def _window_of(answer: ModelAnswer) -> int:
    """Candles one cell draws: those the forecast was drawn on, and those after it."""
    chart = answer.result.chart
    assert chart is not None
    after_count = _bars_after(answer)
    before = answer.candles[: len(answer.candles) - after_count]
    # Where both do not fit, the oldest give way: the answer is what is being shown.
    before_count = min(
        _candles_to_show(chart, before), max(MOST_CANDLES - after_count, LEAD_CANDLES)
    )
    return before_count + after_count


def _position(candles: Window, moment: datetime) -> int:
    """The candle open at *moment*; before the first one, a negative position.

    Counted in candles, not in hours, so that a weekend takes no room.
    """
    if moment < candles[0].open_time:
        return -1
    return next(
        position
        for position in reversed(range(len(candles)))
        if candles[position].open_time <= moment
    )


class _Drawing:
    """One chart being drawn, on an axis where every candle is one unit wide."""

    def __init__(
        self,
        axes: Any,
        chart: ForecastChart,
        candles: Window,
        shown_count: int,
        display_zone: tzinfo,
        after_count: int = 0,
    ) -> None:
        shown = candles[-shown_count:]
        self._axes = axes
        self._chart = chart
        self._candles_read = candles
        self._hidden_count = len(candles) - len(shown)
        self._shown = shown
        self._zone = display_zone
        #: The candle the forecast was made on. Those after it are the answer.
        self._last = len(shown) - 1 - after_count
        self._newest = len(shown) - 1
        self._close = shown[self._last].close
        self._is_answered = after_count > 0
        asked = max((scenario.bars_ahead or 0 for scenario in chart.scenarios), default=0)
        #: Room on the right for the arrows, and for a label beyond them.
        before_count = self._last + 1
        room = max(min(round(before_count * 0.28), MOST_MARGIN_CANDLES), round(asked * 2.6), 4)
        self._edge = self._last + room
        if self._is_answered:
            # Room for the label of an outcome on the newest candle.
            self._edge = max(self._edge, self._newest + max(round(len(shown) * 0.08), 4))
        #: Where an arrow ends when its model does not mind.
        self._reach = round(room * 0.4)
        #: Levels to write against the price axis, in the order they were drawn.
        #: A later one wins the number it shares with an earlier one, so an arrow
        #: takes the colour from the band it points at.
        self._tagged: list[tuple[float, str]] = []

    def draw(self, result: ForecastResult, outcomes: Sequence[ForecastOutcome | None] = ()) -> None:
        self._frame(result.as_of)
        draw_watermark(self._axes)
        self._candles()
        self._zones()
        for line in self._chart.lines:
            self._line(line)
        self._path()
        for scenario, color in zip(self._chart.scenarios, SCENARIO_COLORS, strict=False):
            self._scenario(scenario, color)
        self._outcomes(outcomes)
        self._price_column()

    def _place_of(self, moment: datetime) -> int:
        """Where the candle open at *moment* is on the axis; negative left of the chart.

        Counted over every candle the model read, so that a line through a point which
        is no longer shown keeps its slope.
        """
        return _position(self._candles_read, moment) - self._hidden_count

    # ── The frame ─────────────────────────────────────────────────────

    def _frame(self, as_of: datetime | None) -> None:
        axes, last = self._axes, self._last
        prices = [price for candle in self._shown for price in (candle.high, candle.low)]
        prices += [point.price for point in self._chart.path]
        prices += [scenario.price for scenario in self._chart.scenarios]
        prices += [self._price_of(line, last + self._reach) for line in self._chart.lines]
        lowest, highest = min(prices), max(prices)
        # A zone opens the frame too, but only so far. A model may hold a whole book
        # of levels open, and one of them sitting far from price would otherwise
        # flatten the candles the chart is actually about. A zone past the limit is
        # still drawn, clipped at the edge; the level it belongs to is on the axis
        # already when the model thought it worth an arrow.
        reach = (highest - lowest) * MOST_ZONE_REACH
        near_enough = [
            price
            for zone in self._chart.zones
            for price in (zone.price_low, zone.price_high)
            if lowest - reach <= price <= highest + reach
        ]
        lowest, highest = min([lowest, *near_enough]), max([highest, *near_enough])
        height = (highest - lowest) or abs(highest) * 0.001 or 1.0
        # Enough for the three rows of text beyond the highest and the lowest level.
        axes.set_ylim(lowest - 0.21 * height, highest + 0.21 * height)
        axes.set_xlim(-1.5, self._edge)
        axes.yaxis.grid(True, color=GRID_COLOR, linewidth=0.8)
        axes.set_axisbelow(True)
        for spine in axes.spines.values():
            spine.set_visible(False)
        axes.tick_params(length=0, labelsize=TICK_LABEL_SIZE, labelcolor=SECONDARY_INK)

        ticks = sorted({0, last // 3, 2 * last // 3, last})
        if self._newest - last > 0.15 * self._edge:
            # Nearer than that the two dates would print over each other.
            ticks.append(self._newest)
        moments = [self._shown[tick].open_time for tick in ticks]
        moments[ticks.index(last)] = as_of or self._shown[last].open_time
        axes.set_xticks(
            ticks,
            [
                f"{moment.astimezone(self._zone):%d %b %H:%M}" + (" (as of)" if at == last else "")
                for at, moment in zip(ticks, moments, strict=True)
            ],
        )
        axes.axvspan(last + 0.5, self._edge, color=HYPOTHETICAL_FILL, linewidth=0, zorder=0.4)
        axes.axvline(last + 0.5, color=SECONDARY_INK, linewidth=1, zorder=1.5)
        # Above the frame, where no price can reach it.
        said = "after the forecast →" if self._is_answered else "hypothetical →"
        self._text(said, (last + 0.5, axes.get_ylim()[1]), (0, 5), ha="left")

    def _candles(self) -> None:
        from matplotlib.collections import LineCollection, PolyCollection

        wicks, bodies, fills = [], [], []
        # A candle that closed where it opened still needs a body to be seen.
        low_limit, high_limit = self._axes.get_ylim()
        thinnest = (high_limit - low_limit) * 0.0015
        for at, candle in enumerate(self._shown):
            bottom, top = sorted((candle.open, candle.close))
            if top - bottom < thinnest:
                middle = (top + bottom) / 2
                bottom, top = middle - thinnest / 2, middle + thinnest / 2
            wicks += [[(at, candle.low), (at, bottom)], [(at, top), (at, candle.high)]]
            bodies.append(
                [(at - 0.34, bottom), (at + 0.34, bottom), (at + 0.34, top), (at - 0.34, top)]
            )
            fills.append("white" if candle.close >= candle.open else CANDLE_COLOR)
        self._axes.add_collection(
            LineCollection(wicks, colors=CANDLE_COLOR, linewidths=0.9, zorder=2), autolim=False
        )
        self._axes.add_collection(
            PolyCollection(
                bodies, facecolors=fills, edgecolors=CANDLE_COLOR, linewidths=0.9, zorder=2.1
            ),
            autolim=False,
        )

    # ── What the model saw ────────────────────────────────────────────

    def _zones(self) -> None:
        for zone in self._chart.zones:
            is_above = zone.price_low >= self._close
            color = self._color_towards(is_above)
            since = max(self._place_of(zone.since), -1.5)
            self._axes.fill_between(
                [since, self._edge],
                zone.price_low,
                zone.price_high,
                color=color,
                alpha=0.16,
                linewidth=0,
                zorder=1.2,
            )
            # The side price meets first.
            near_edge = zone.price_low if is_above else zone.price_high
            self._axes.plot(
                [since, self._edge], [near_edge] * 2, color=color, linewidth=1, zorder=1.3
            )
            # Only a band the model named: a whole book of open levels would put
            # forty tags down the column, and the ones with something to say
            # about them would be lost among the rest.
            if zone.label:
                self._tagged.append((near_edge, color))
            if not self._is_answered:
                # Its price is in the column, and the room is the outcome's now.
                self._level_label(zone.label, near_edge, is_above=is_above)

    def _level_label(self, written: str, price: float, *, is_above: bool) -> None:
        """What a level is called, clear of the arrow, which comes from the near side."""
        arrow = next(
            (entry for entry in self._chart.scenarios if math.isclose(entry.price, price)), None
        )
        if arrow is None or self._is_answered:
            anchor, offset, side = (self._edge, price), (-6, -5 if is_above else 5), "right"
            is_over = not is_above
        else:
            # Beyond the two rows that state its chance.
            anchor, offset, side = self._tip(arrow), (0, 36 if is_above else -36), "center"
            is_over = is_above
        self._text(written, anchor, offset, ha=side, va="bottom" if is_over else "top")

    def _tip(self, scenario: ChartScenario) -> tuple[float, float]:
        return self._last + (scenario.bars_ahead or self._reach), scenario.price

    def _color_towards(self, is_above: bool) -> str:
        """The colour of the arrow on that side of price."""
        sides = [scenario.price >= self._close for scenario in self._chart.scenarios]
        return SCENARIO_COLORS[sides.index(is_above) if is_above in sides else 0]

    def _line(self, line: ChartLine) -> None:
        starts = self._place_of(line.points[0].time)
        ends = [max(starts - 2 if len(line.points) == 2 else starts, -1.5), self._edge]
        prices = [self._price_of(line, at) for at in ends]
        self._axes.plot(ends, prices, color=SECONDARY_INK, linewidth=1.3, dashes=(7, 4), zorder=2.5)
        is_above = prices[-1] >= self._close
        if len(line.points) == 1:
            # A flat line is a level, so it belongs in the column; a sloped one is
            # a trend, and the number it happens to end on is not a level at all.
            self._tagged.append((prices[-1], SECONDARY_INK))
            self._level_label(line.label, prices[-1], is_above=is_above)
            return
        # Over the pattern, where the right-hand side stays free for the arrows.
        middle = (max(starts, 0) + max(self._place_of(line.points[1].time), 0)) / 2
        self._text(
            line.label,
            (middle, self._price_of(line, middle)),
            (0, 5 if is_above else -5),
            ha="center",
            va="bottom" if is_above else "top",
        )

    def _price_of(self, line: ChartLine, at: float) -> float:
        first = line.points[0]
        if len(line.points) == 1:
            return first.price
        second = line.points[1]
        begins, passes = (self._place_of(point.time) for point in line.points)
        if passes == begins:
            return second.price
        return second.price + (second.price - first.price) / (passes - begins) * (at - passes)

    def _path(self) -> None:
        """The turning points joined up to the last close."""
        points = self._chart.path
        prices = [point.price for point in points]
        if points:
            self._axes.plot(
                [*(self._place_of(point.time) for point in points), self._last],
                [*prices, self._close],
                color=SCENARIO_COLORS[0],
                linewidth=2,
                solid_joinstyle="round",
                zorder=3,
            )
        for at, point in enumerate(points):
            beside = prices[max(0, at - 1) : at] + prices[at + 1 : at + 2] or [self._close]
            self._point(point, is_low=point.price < sum(beside) / len(beside))

    def _point(self, point: ChartPoint, *, is_low: bool) -> None:
        at = self._place_of(point.time)
        if at < 0:
            return
        self._axes.scatter(
            [at],
            [point.price],
            s=64,
            color=SCENARIO_COLORS[0],
            edgecolors="white",
            linewidths=1.8,
            zorder=4,
        )
        # Kept clear of the right-hand side, where the arrows and their numbers are.
        side = "right" if at > self._last - 5 else "center"
        self._text(
            point.label,
            (at, point.price),
            (-4 if side == "right" else 0, -9 if is_low else 9),
            ha=side,
            va="top" if is_low else "bottom",
            color=INK,
            fontsize=10,
            fontweight="bold",
        )

    # ── What may come next ────────────────────────────────────────────

    def _scenario(self, scenario: ChartScenario, color: str) -> None:
        tip = self._tip(scenario)
        # Last, so where an arrow points at a band the column takes the arrow's
        # colour: that is the level the picture is actually about.
        self._tagged.append((scenario.price, color))
        self._axes.annotate(
            "",
            xy=tip,
            xytext=(self._last + 0.5, self._close),
            arrowprops={
                "arrowstyle": "-|>,head_width=0.28,head_length=0.55",
                "color": color,
                "linewidth": 2,
                "linestyle": (0, (4, 2.4)),
                "alpha": FADED if self._is_answered else 1,
                "shrinkA": 0,
                "shrinkB": 0,
            },
            zorder=5,
        )
        if self._is_answered:
            # What it was worth beforehand is no longer the question.
            return
        is_above = scenario.price >= self._close
        # The number first, then what it has to be compared with.
        rows = [
            (f"{scenario.label} {scenario.probability:.0%}", INK, 11.5, "bold"),
            (f"any level {scenario.baseline:.0%}", SECONDARY_INK, 9, "normal"),
        ]
        offsets = (20, 8) if is_above else (-8, -23)
        for (written, ink, size, weight), offset in zip(rows, offsets, strict=True):
            self._text(
                written,
                tip,
                (0, offset),
                ha="center",
                va="bottom" if is_above else "top",
                color=ink,
                fontsize=size,
                fontweight=weight,
            )

    # ── What did come ─────────────────────────────────────────────────

    def _outcomes(self, outcomes: Sequence[ForecastOutcome | None]) -> None:
        """A dot where each line was settled, and in a word how."""
        placed: set[tuple[int, float]] = set()
        for outcome in outcomes:
            if outcome is None or outcome.price is None or outcome.state not in OUTCOME_STYLES:
                continue
            color, said = OUTCOME_STYLES[outcome.state]
            place = (self._last + outcome.bars, outcome.price)
            if place in placed or place[0] > self._newest:
                continue
            placed.add(place)
            self._axes.scatter(
                [place[0]],
                [place[1]],
                s=110,
                color=color,
                edgecolors="white",
                linewidths=2,
                zorder=7,
            )
            is_above = outcome.price >= self._close
            self._text(
                f"{said} · {outcome.bars} bar{'' if outcome.bars == 1 else 's'}",
                place,
                (0, 11 if is_above else -11),
                ha="center",
                va="bottom" if is_above else "top",
                color=color,
                fontsize=11.5,
                fontweight="bold",
            )

    # ── The price column ──────────────────────────────────────────────

    def _price_column(self) -> None:
        """Every level the chart drew, written again against the price axis.

        The same column the position picture carries: the window's two extremes in
        grey, the last close, then each level the model named, each in the colour
        it was drawn in. The axis is read off at both edges: every tick on the left,
        and on the right the ticks a tag does not already stand over.
        """
        from matplotlib import transforms

        axes = self._axes
        highest = max(candle.high for candle in self._shown)
        lowest = min(candle.low for candle in self._shown)
        tags = PriceTags()
        # The window's reach first, so a level the model named overwrites it where
        # the two round to the same number: the named one has more to say.
        tags.add(highest, EXTREME_COLOR)
        tags.add(lowest, EXTREME_COLOR)
        tags.add(self._shown[-1].close, INK)
        for price, color in self._tagged:
            tags.add(price, color)
        gap = label_gap(axes)
        positions = draw_price_column(
            axes,
            tags,
            value_transform=transforms.blended_transform_factory(axes.transAxes, axes.transData),
            gap=gap,
        )
        draw_price_axes(
            axes,
            tag_positions=positions,
            gap=gap,
            label_size=TICK_LABEL_SIZE,
            label_color=SECONDARY_INK,
        )

    def _text(
        self, written: str, at: tuple[float, float], offset: tuple[float, float], **style: Any
    ) -> None:
        """Text with a white outline, so that it reads on top of candles and lines."""
        if not written:
            return
        from matplotlib.patheffects import withStroke

        self._axes.annotate(
            written,
            xy=at,
            xytext=offset,
            textcoords="offset points",
            annotation_clip=False,
            path_effects=[withStroke(linewidth=3, foreground="white")],
            zorder=6,
            **({"color": SECONDARY_INK, "fontsize": 9.5} | style),
        )


__all__ = ["board_columns", "charts_available", "render_forecast_board"]
