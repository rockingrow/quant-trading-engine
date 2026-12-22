"""Draw a position as a candlestick PNG: why it entered, and how it ended.

Two pictures per cycle, both from the candles the runner already keeps in
Redis:

* **entry** — the bars leading up to the entry, far enough back to see the
  setup (:data:`LOOKBACK_BARS`), with the entry, stop and targets drawn as dashed
  levels that run on into an empty margin on the right.
* **exit** — the same window carried on to the bar that closed the position,
  with a dashed path and a title showing the final action, green for a
  profitable exit and red otherwise.

The exit picture has one awkward case. Redis keeps a capped window
(``QTE_REDIS__CANDLE_HISTORY``), so a long-held position's entry bar may have
scrolled out of it. The path then starts from the chart's left edge instead of
from a bar that is no longer there: the bottom-left corner when the first bar
on the chart opened above the entry (price came down to it), the top-left
corner when it opened below. That says "the entry is off the chart, this way"
without inventing a bar.

Pure and synchronous on purpose — candles and levels in, PNG bytes out — so
the tests can render without Redis, Telegram or an event loop, and the caller
decides which thread pays for it. matplotlib's pyplot is global state, so one
lock serialises every render in the process.

mplfinance ships in the ``charts`` extra. Without it :func:`charts_available`
is False and the notifier draws nothing; the text message is unaffected.
"""

from __future__ import annotations

import io
import threading
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, tzinfo

from qte_shared import emoji_constants
from qte_shared.chart_watermark import draw_watermark
from qte_shared.forecasts.outcome import OutcomeState
from qte_shared.forecasts.overlay import ForecastOverlay
from qte_shared.models import Candle
from qte_shared.price_column import (
    EXTREME_COLOR,
    PriceTags,
    draw_price_axes,
    draw_price_column,
    format_price,
    spread_labels,
)
from qte_shared.timeframes import CLOCK_TOLERANCE, normalize_timeframe, timeframe_seconds

#: How far before the entry bar a chart reaches, in bars: as much of the window
#: Redis keeps as a picture can carry at a legible candle width, so the entry is
#: read against the trend around it and not just the session it happened in. The
#: same count on every timeframe, and counted in bars rather than in hours, so a
#: weekend costs the chart nothing. Fewer bars are drawn when the cache holds
#: fewer, which is the ordinary case on a timeframe the engine has just started on.
LOOKBACK_BARS = 600
#: Most bars a picture draws in total. The exit picture runs from the lookback to
#: the bar that closed the position, so a position held for weeks would otherwise
#: draw the whole cache. Past this the window gives up its oldest bars, and a very
#: long hold loses its entry bar the way one that scrolled out of Redis does.
MOST_BARS = 900

#: Figure size in inches. The width is for :data:`CANDLES_PER_FIGURE` bars and
#: grows with the window past that, so a long chart keeps the candle width of a
#: short one instead of squeezing every bar into a hairline.
FIGURE_WIDTH = 12.0
FIGURE_HEIGHT = 6.6
CANDLES_PER_FIGURE = 300
#: Telegram scales a photo down to this many pixels on its longer side, so width
#: beyond it costs bytes and buys no detail: the resolution gives way instead.
LONGEST_SIDE = 2560
#: Inches the left-hand price labels are given, so the axis can be read from
#: either edge. In inches rather than a share of the figure: a label is the same
#: size on a wide picture as on a narrow one.
PRICE_MARGIN = 0.85
#: Points and colour of the tick labels at both edges.
PRICE_LABEL_SIZE = 9
PRICE_LABEL_COLOR = "#455a64"
#: White border the figure is saved with, on each side.
PAD_INCHES = 0.3
#: Widest the right-hand margin gets, in bars. It is a share of the window, so
#: without a cap a long window would spend a sixth of itself on empty space.
MOST_MARGIN_BARS = round(CANDLES_PER_FIGURE * 0.16)

#: Points for the "SYMBOL · TF · SIDE" title.
TITLE_FONT_SIZE = 13

ENTRY_COLOR = "#1e63d6"
STOP_COLOR = "#d32f2f"
TARGET_COLOR = "#2e9d4f"
UP_COLOR = "#26a69a"
DOWN_COLOR = "#ef5350"

#: Forecasts are background: a colour no level of the trade uses, and little of it.
FORECAST_COLOR = "#7e57c2"
FORECAST_ALPHA = 0.45
#: Small type needs a little more of it to be read at all.
FORECAST_TEXT_ALPHA = 0.65
#: Under the candles and the levels, over the grid.
FORECAST_ZORDER = 0.6
FORECAST_MARKS = {
    OutcomeState.REACHED: "✓",
    OutcomeState.INVALIDATED: "✗",
    OutcomeState.EXPIRED: "–",
}

EXIT_MARKS = {
    "TP": emoji_constants.CHART_TARGET,
    "TP2": emoji_constants.CHART_TARGET,
    "SL": emoji_constants.CHART_STOP,
    "R_SL": emoji_constants.CHART_REVISED_STOP,
    "FLAT": emoji_constants.CHART_FLAT,
}

_RENDER_LOCK = threading.Lock()


def charts_available() -> bool:
    """Whether the ``charts`` extra is installed in this environment."""
    try:
        import mplfinance  # noqa: F401
    except ImportError:
        return False
    return True


@dataclass(frozen=True, slots=True)
class ChartLevels:
    """The entry and its bracket — what every picture of the cycle draws."""

    side: str
    entry: float
    entry_time: datetime
    sl: float | None = None
    tp1: float | None = None
    tp2: float | None = None
    #: A single-target cycle's one take-profit; ``tp1``/``tp2`` are then ``None``.
    tp: float | None = None

    @property
    def is_long(self) -> bool:
        return self.side.upper() == "LONG"


@dataclass(frozen=True, slots=True)
class ChartExit:
    """The action that closed the cycle, at its price and time."""

    action: str
    price: float
    exit_time: datetime

    def is_win(self, levels: ChartLevels) -> bool:
        """Whether this exit made a positive price gain before costs."""
        return self.price > levels.entry if levels.is_long else self.price < levels.entry


@dataclass(frozen=True, slots=True)
class ChartWindow:
    """The bars to draw and where the entry and exit fall among them.

    ``entry_index`` is None when the entry bar is older than anything cached —
    the case the exit path starts from a corner for.
    """

    candles: list[Candle]
    entry_index: int | None
    exit_index: int | None = None


def _as_utc(moment: datetime) -> datetime:
    if moment.tzinfo is None:
        return moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


def _last_closed_by(candles: Sequence[Candle], moment: datetime, bar_seconds: int) -> int | None:
    """Index of the newest bar that had closed at *moment*, or None.

    A signal is decided on a closed bar and stamped at or just after its close,
    so the bar it belongs to is the last one whose close is not after the
    stamp. Tolerant of a stamp a few seconds early, as the runner is.
    """
    deadline = _as_utc(moment) + CLOCK_TOLERANCE
    bar_span = timedelta(seconds=bar_seconds)
    found_index: int | None = None
    for index, candle in enumerate(candles):
        if _as_utc(candle.open_time) + bar_span <= deadline:
            found_index = index
        else:
            break
    return found_index


def select_window(
    candles: Sequence[Candle],
    timeframe: str,
    levels: ChartLevels,
    exit_at: ChartExit | None = None,
) -> ChartWindow:
    """Cut the cached history down to what the picture shows.

    It ends on the entry bar (entry picture) or the exit bar (exit picture),
    and starts :data:`LOOKBACK_BARS` before the entry bar — or at the oldest
    cached bar when the cache does not reach that far. ``candles`` is
    oldest-first, as :meth:`RedisState.get_candles` returns it.
    """
    ordered = sorted(candles, key=lambda candle: _as_utc(candle.open_time))
    if not ordered:
        return ChartWindow(candles=[], entry_index=None)
    bar_seconds = timeframe_seconds(timeframe)
    entry_bar = _last_closed_by(ordered, levels.entry_time, bar_seconds)

    if exit_at is not None:
        last_bar = _last_closed_by(ordered, exit_at.exit_time, bar_seconds)
        last_bar = len(ordered) - 1 if last_bar is None else last_bar
    else:
        last_bar = len(ordered) - 1 if entry_bar is None else entry_bar

    # Counted back from the entry bar; from the oldest cached bar when the entry
    # itself has scrolled out of Redis, since everything kept is then after it.
    # A long hold stops at MOST_BARS, counted back from the bar that closed it.
    anchor_bar = entry_bar if entry_bar is not None else 0
    reaches_back = max(anchor_bar - LOOKBACK_BARS, last_bar - MOST_BARS + 1, 0)
    first_index = min(reaches_back, last_bar)
    shown_candles = ordered[first_index : last_bar + 1]
    entry_index = (
        entry_bar - first_index if entry_bar is not None and entry_bar >= first_index else None
    )
    exit_index = (last_bar - first_index) if exit_at is not None else None
    return ChartWindow(candles=shown_candles, entry_index=entry_index, exit_index=exit_index)


def render_position_chart(
    window: ChartWindow,
    *,
    symbol: str,
    timeframe: str,
    levels: ChartLevels,
    exit_at: ChartExit | None = None,
    forecasts: Sequence[ForecastOverlay] = (),
    display_zone: tzinfo = UTC,
    dpi: int = 110,
) -> bytes:
    """Render *window* with the cycle's levels; return the PNG bytes.

    Raises ``RuntimeError`` when the ``charts`` extra is missing and
    ``ValueError`` on an empty window — the caller logs and moves on.
    """
    if not window.candles:
        raise ValueError(f"no candles to draw for {symbol} {timeframe}")
    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        import matplotlib.transforms as transforms
        import mplfinance as mpf
        import pandas as pd
    except ImportError as exc:  # pragma: no cover - exercised by an image without the extra
        raise RuntimeError("position charts need the `charts` extra (mplfinance)") from exc

    label = normalize_timeframe(timeframe)
    candle_frame = pd.DataFrame(
        {
            "Open": [candle.open for candle in window.candles],
            "High": [candle.high for candle in window.candles],
            "Low": [candle.low for candle in window.candles],
            "Close": [candle.close for candle in window.candles],
            "Volume": [candle.volume for candle in window.candles],
        },
        index=pd.DatetimeIndex(
            [
                _as_utc(candle.open_time).astimezone(display_zone).replace(tzinfo=None)
                for candle in window.candles
            ]
        ),
    )
    bar_count = len(candle_frame)
    window_high = float(candle_frame["High"].max())
    window_low = float(candle_frame["Low"].min())
    level_prices = [
        price
        for price in (levels.entry, levels.sl, levels.tp1, levels.tp2, levels.tp)
        if price is not None
    ]
    if exit_at is not None:
        level_prices.append(exit_at.price)
    span_low = min(window_low, *level_prices)
    span_high = max(window_high, *level_prices)
    margin = (span_high - span_low) * 0.07 or abs(span_high) * 0.001 or 1.0

    # Room on the right for the levels to run on past the last bar: wide on the
    # entry picture, where the future is the point, narrow on the exit one.
    right_margin = max(4.0, min(bar_count * (0.16 if exit_at is None else 0.05), MOST_MARGIN_BARS))
    # A long window gets a wider figure rather than thinner candles.
    figure_width = FIGURE_WIDTH * min(
        max(bar_count / CANDLES_PER_FIGURE, 1.0), MOST_BARS / CANDLES_PER_FIGURE
    )
    # The saved file carries the padding too, so it is what the limit is held to.
    image_dpi = min(dpi, LONGEST_SIDE / (figure_width + 2 * PAD_INCHES))
    market_colors = mpf.make_marketcolors(up=UP_COLOR, down=DOWN_COLOR, inherit=True)
    chart_style = mpf.make_mpf_style(
        base_mpf_style="yahoo",
        marketcolors=market_colors,
        gridstyle=":",
        gridcolor="#d9dee3",
        facecolor="white",
        figcolor="white",
        y_on_right=False,
        rc={"font.size": 9},
    )
    date_format = "%Y-%m-%d" if label == "D1" else "%m-%d %H:%M"

    with _RENDER_LOCK:
        figure, axes = mpf.plot(
            candle_frame,
            type="candle",
            style=chart_style,
            returnfig=True,
            figsize=(figure_width, FIGURE_HEIGHT),
            xlim=(-1.0, bar_count - 0.5 + right_margin),
            ylim=(span_low - margin, span_high + margin),
            datetime_format=date_format,
            xrotation=0,
            ylabel="",
            tight_layout=False,
            warn_too_much_data=10_000,
        )
        try:
            price_axis = axes[0]
            figure.subplots_adjust(left=PRICE_MARGIN / figure_width, right=0.9, top=0.9, bottom=0.1)
            value_transform = transforms.blended_transform_factory(
                price_axis.transAxes, price_axis.transData
            )

            _draw_forecasts(price_axis, forecasts)

            axis_low, axis_high = price_axis.get_ylim()
            # The smallest gap two labels may sit apart, as a share of the price
            # axis: one line of 8.5 pt text on the 6.6 inch figure.
            label_gap = (axis_high - axis_low) * 0.034
            level_labels: list[tuple[float, str, str]] = []
            tags = PriceTags()
            price_tag = tags.add

            def level(price: float | None, name: str, color: str) -> None:
                if price is None:
                    return
                price_axis.axhline(price, color=color, linestyle="--", linewidth=1.2, zorder=3)
                level_labels.append((price, f"{name} {format_price(price)}", color))

            level(levels.entry, "ENTRY", ENTRY_COLOR)
            level(levels.sl, "SL", STOP_COLOR)
            level(levels.tp1, "TP1", TARGET_COLOR)
            level(levels.tp2, "TP2", TARGET_COLOR)
            level(levels.tp, "TP", TARGET_COLOR)

            # Right-hand column: the window's two extremes, then every level.
            price_tag(window_high, EXTREME_COLOR)
            price_tag(window_low, EXTREME_COLOR)
            for price, color in (
                (levels.tp, TARGET_COLOR),
                (levels.tp2, TARGET_COLOR),
                (levels.tp1, TARGET_COLOR),
                (levels.sl, STOP_COLOR),
                (levels.entry, ENTRY_COLOR),
            ):
                if price is not None:
                    price_tag(price, color)

            if window.entry_index is not None:
                entry_candle = window.candles[window.entry_index]
                offset = margin * 0.35
                marker_price = (
                    entry_candle.low - offset if levels.is_long else entry_candle.high + offset
                )
                price_axis.scatter(
                    [window.entry_index],
                    [marker_price],
                    marker="^" if levels.is_long else "v",
                    s=90,
                    color=ENTRY_COLOR,
                    zorder=8,
                )

            if exit_at is not None:
                _draw_exit(price_axis, window, levels, exit_at, price_tag)

            # Levels a few points apart would print on top of each other, so
            # each column is spread to one line per label, keeping its order.
            # The left labels sit above their line, so they spread from there.
            left_positions = spread_labels(
                [price for price, _, _ in level_labels], label_gap, axis_low, axis_high
            )
            for (_, text, color), position in zip(level_labels, left_positions, strict=True):
                price_axis.text(
                    0.006,
                    position,
                    text,
                    transform=value_transform,
                    color=color,
                    fontsize=8.5,
                    fontweight="bold",
                    va="bottom",
                    ha="left",
                    zorder=6,
                )
            tag_positions = draw_price_column(
                price_axis,
                tags,
                value_transform=value_transform,
                gap=label_gap,
            )
            # Prices at both edges: every tick on the left, the right ones left
            # blank under a tag.
            draw_price_axes(
                price_axis,
                tag_positions=tag_positions,
                gap=label_gap,
                label_size=PRICE_LABEL_SIZE,
                label_color=PRICE_LABEL_COLOR,
            )

            side = levels.side.upper()
            left_title = price_axis.set_title(
                f"{symbol} · {label} · {side}",
                loc="left",
                fontsize=TITLE_FONT_SIZE,
                fontweight="bold",
                color="#263238",
            )
            if exit_at is None:
                moment = _as_utc(levels.entry_time).astimezone(display_zone)
                note = f"Entry {moment:%Y-%m-%d %H:%M %Z}"
            else:
                action = exit_at.action.upper()
                # Anchor to the title's measured edge so different symbol
                # lengths and output resolutions keep the same gap.
                price_axis.annotate(
                    f"{EXIT_MARKS.get(action, '')} {action}".strip(),
                    xy=(1, 0),
                    xycoords=left_title,
                    xytext=(9, 0),
                    textcoords="offset points",
                    va="bottom",
                    fontfamily="DejaVu Sans",
                    fontsize=TITLE_FONT_SIZE,
                    fontweight="bold",
                    color=TARGET_COLOR if exit_at.is_win(levels) else STOP_COLOR,
                    annotation_clip=False,
                )
                moment = _as_utc(exit_at.exit_time).astimezone(display_zone)
                note = f"Closed {moment:%Y-%m-%d %H:%M %Z}"
            price_axis.set_title(note, loc="right", fontsize=9, color="#546e7a")

            draw_watermark(price_axis)

            buffer = io.BytesIO()
            figure.savefig(
                buffer,
                format="png",
                dpi=image_dpi,
                bbox_inches="tight",
                pad_inches=PAD_INCHES,
                facecolor="white",
            )
            return buffer.getvalue()
        finally:
            plt.close(figure)


def _draw_forecasts(price_axis, forecasts: Sequence[ForecastOverlay]) -> None:
    """Each forecast as a faint line, from where it was made to where it was settled.

    They change nothing else on the picture: no tag in the price column, and the axis
    keeps the range the trade gave it.
    """
    left_edge, right_edge = price_axis.get_xlim()
    for overlay in forecasts:
        starts = max(float(overlay.starts_bar), left_edge)
        ends = right_edge if overlay.ends_bar is None else max(float(overlay.ends_bar), starts)
        style = {"color": FORECAST_COLOR, "alpha": FORECAST_ALPHA, "zorder": FORECAST_ZORDER}
        price_axis.plot(
            [starts, ends],
            [overlay.price_at(starts), overlay.price_at(ends)],
            linewidth=1.1,
            scalex=False,
            scaley=False,
            **style,
        )
        name = f"{overlay.model[:24]} {overlay.timeframe} {'↑' if overlay.is_up else '↓'}"
        if overlay.state is not None:
            name += FORECAST_MARKS.get(overlay.state, "")
            price_axis.scatter([ends], [overlay.price_at(ends)], s=22, **style)
        price_axis.annotate(
            name,
            xy=(ends, overlay.price_at(ends)),
            xytext=(-3, 2),
            textcoords="offset points",
            ha="right",
            va="bottom",
            fontfamily="DejaVu Sans",
            fontsize=7,
            annotation_clip=True,
            **{**style, "alpha": FORECAST_TEXT_ALPHA},
        )


def _draw_exit(price_axis, window, levels, exit_at, price_tag) -> None:
    """The dashed path from the entry (or its corner) to the exit bar."""
    color = TARGET_COLOR if exit_at.is_win(levels) else STOP_COLOR
    exit_index = window.exit_index if window.exit_index is not None else len(window.candles) - 1
    if window.entry_index is not None:
        start_x, start_y = float(window.entry_index), levels.entry
    else:
        # The entry bar has left the cache: start from the corner on the side
        # the entry lies, judged against the first bar still on the chart.
        left_edge = price_axis.get_xlim()[0]
        bottom, top = price_axis.get_ylim()
        start_x = left_edge
        start_y = bottom if window.candles[0].open > levels.entry else top
    price_axis.plot(
        [start_x, float(exit_index)],
        [start_y, exit_at.price],
        linestyle="--",
        linewidth=1.8,
        color=color,
        zorder=5,
        clip_on=False,
    )
    price_axis.scatter([exit_index], [exit_at.price], marker="o", s=60, color=color, zorder=8)
    price_axis.annotate(
        f"{exit_at.action.upper()} {format_price(exit_at.price)}",
        xy=(exit_index, exit_at.price),
        # Left of the marker: the exit bar is the last one drawn, so text to
        # its right would run into the price column.
        xytext=(-10, 9 if exit_at.price >= levels.entry else -15),
        textcoords="offset points",
        ha="right",
        fontsize=8.5,
        fontweight="bold",
        color=color,
        zorder=8,
    )
    price_tag(exit_at.price, color)
