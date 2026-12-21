"""The forecast picture: what a model may ask for, and that it can always be drawn."""

from __future__ import annotations

import io
from datetime import UTC, datetime, timedelta

import pytest
from matplotlib.colors import to_rgba
from matplotlib.figure import Figure
from PIL import Image
from pydantic import ValidationError

from qte_forecast import chart_image
from qte_forecast.chart_image import (
    LEAD_CANDLES,
    LONGEST_SIDE,
    MOST_CANDLES,
    MOST_ZONE_REACH,
    SCENARIO_COLORS,
    _candles_to_show,
    _Drawing,
    _position,
    board_columns,
    keep_labels_inside,
    render_forecast_board,
)
from qte_forecast.model_runner import ModelAnswer
from qte_shared.forecasts import ForecastChart, ForecastResult, ForecastState, ForecastTrigger
from qte_shared.models import Candle
from qte_shared.price_column import EXTREME_COLOR, draw_price_axes, draw_price_column
from qte_strategy_engine import position_chart

FIRST_OPEN = datetime(2026, 12, 1, tzinfo=UTC)
HOUR = timedelta(hours=1)


def candles(count: int = 400, price: float = 100.0) -> list[Candle]:
    """A saw-tooth of hourly bars, with a weekend after the two hundredth."""
    return [
        Candle(
            symbol="XAUUSD",
            timeframe="H1",
            open_time=FIRST_OPEN + (index + (48 if index >= 200 else 0)) * HOUR,
            open=price + index % 7,
            high=price + index % 7 + 1,
            low=price + index % 7 - 1,
            close=price + (index + 1) % 7,
        )
        for index in range(count)
    ]


def point(bar: Candle, price: float, label: str = "") -> dict:
    return {"time": bar.open_time, "price": price, "label": label}


def arrow(price: float, **fields) -> dict:
    return {"label": "Touched", "price": price, "probability": 0.6, "baseline": 0.58, **fields}


def result(chart: dict, bars: list[Candle], note: str = "", **fields) -> ForecastResult:
    given = {"model": "FVG", "timeframe": "H1", "trigger": ForecastTrigger.SCHEDULE, **fields}
    return ForecastResult(
        **given,
        symbol="XAUUSD",
        state=ForecastState.READY,
        as_of=bars[-1].open_time + HOUR if bars else None,
        chart=ForecastChart.model_validate({"title": "Gaps", **chart}),
        note=note,
    )


def draw_one(forecast: ForecastResult, bars: list[Candle]) -> bytes:
    return render_forecast_board([ModelAnswer(forecast, bars)])


def full_chart(bars: list[Candle]) -> dict:
    swings = [point(bars[at], bars[at].close, "Head") for at in (-60, -40, -20)]
    return {
        "path": swings,
        "lines": [
            {"label": "Neckline", "points": [swings[0], swings[2]]},
            {"label": "Break level", "points": [swings[1]]},
        ],
        "zones": [
            {"label": "gap", "since": bars[-90].open_time, "price_low": 110, "price_high": 112},
            {"since": bars[0].open_time, "price_low": 90, "price_high": 92},
        ],
        "scenarios": [arrow(110), arrow(92, bars_ahead=40)],
    }


# ── Drawing ───────────────────────────────────────────────────────────────


def test_everything_a_model_can_ask_for_is_drawn():
    bars = candles()
    encoded = draw_one(result(full_chart(bars), bars, "<note> " * 60), bars)
    assert Image.open(io.BytesIO(encoded)).size == (1789, 775)


@pytest.mark.parametrize(
    ("count", "price"),
    # One candle; a price level where a fixed margin would be nothing or everything.
    [(1, 100.0), (3, 1.08), (400, 45_000.0)],
)
def test_short_and_unusual_histories_are_drawn(count, price):
    bars = candles(count, price)
    chart = {"scenarios": [arrow(price)], "path": [point(bars[0], price)]}
    assert draw_one(result(chart, bars), bars).startswith(b"\x89PNG")


def test_a_market_that_has_not_moved_is_drawn():
    flat = [bar.model_copy(update=dict.fromkeys(("open", "high", "low", "close"), 5.0))
            for bar in candles(40)]  # fmt: skip
    assert draw_one(result({}, flat), flat).startswith(b"\x89PNG")


def test_without_a_chart_or_candles_there_is_nothing_to_draw():
    bars = candles(10)
    bare = result({}, bars).model_copy(update={"chart": None})
    for forecast, window in ((bare, bars), (result({}, bars), [])):
        with pytest.raises(ValueError, match="nothing to draw"):
            draw_one(forecast, window)
    with pytest.raises(ValueError, match="nothing to draw"):
        render_forecast_board([])


# ── Several charts in one picture ─────────────────────────────────────────


def cells_of(*series: tuple[str, str]) -> list[ModelAnswer]:
    bars = candles(60)
    return [
        ModelAnswer(
            result(
                full_chart(candles()) | {"path": [], "lines": [], "zones": []},
                bars,
                model=model,
                timeframe=tf,
            ),
            bars,
        )
        for model, tf in series
    ]


def test_a_model_is_a_column_and_its_longest_timeframe_is_on_top():
    asked = cells_of(("FVG", "H1"), ("SHAPES", "M15"), ("CANDLES", "H1"), ("SHAPES", "H4"),
                     ("SHAPES", "H1"))  # fmt: skip
    drawn = [
        [(cell.result.model, cell.result.timeframe) for cell in column]
        for column in board_columns(asked)
    ]
    assert drawn == [
        [("FVG", "H1")],
        [("SHAPES", "H4"), ("SHAPES", "H1"), ("SHAPES", "M15")],
        [("CANDLES", "H1")],
    ]


def drawn_texts(monkeypatch, answers: list[ModelAnswer]) -> list[str]:
    """Every string the picture writes on its figure, in the order it is written."""
    texts: list[str] = []
    original = Figure.text

    def record(figure, x, y, text, *arguments, **keywords):
        texts.append(text)
        return original(figure, x, y, text, *arguments, **keywords)

    monkeypatch.setattr(Figure, "text", record)
    render_forecast_board(answers)
    return texts


def test_a_picture_of_one_chart_names_its_model_under_the_title(monkeypatch):
    texts = drawn_texts(monkeypatch, cells_of(("HEAD_AND_SHOULDERS", "H1")))
    assert sum("HEAD_AND_SHOULDERS" in text for text in texts) == 1


def test_a_model_on_several_timeframes_is_named_under_each_title(monkeypatch):
    series = [("DOUBLE_TOP_BOTTOM", timeframe) for timeframe in ("H4", "H1", "M15")]
    texts = drawn_texts(monkeypatch, cells_of(*series))
    assert sum("DOUBLE_TOP_BOTTOM" in text for text in texts) == 3


def test_models_side_by_side_are_named_by_their_column_alone(monkeypatch):
    series = [
        ("HEAD_AND_SHOULDERS", "H1"),
        ("DOUBLE_TOP_BOTTOM", "H1"),
        ("DOUBLE_TOP_BOTTOM", "M15"),
    ]
    texts = drawn_texts(monkeypatch, cells_of(*series))
    # The heading says it, so the lines under the titles do not repeat it.
    for model in ("HEAD_AND_SHOULDERS", "DOUBLE_TOP_BOTTOM"):
        assert [text for text in texts if model in text] == [model]


def test_a_long_note_is_shortened_before_the_model_name_is(monkeypatch):
    bars = candles()
    forecast = result(full_chart(bars), bars, "word " * 200, model="HEAD_AND_SHOULDERS")
    texts = drawn_texts(monkeypatch, [ModelAnswer(forecast, bars)])
    [caption] = [text for text in texts if "HEAD_AND_SHOULDERS" in text]
    assert caption.endswith("…")


@pytest.mark.parametrize(
    "series",
    [
        [("FVG", "H1"), ("SHAPES", "H1")],
        [("FVG", "H4"), ("FVG", "H1"), ("FVG", "M15")],
        [(f"MODEL{at}", tf) for at in range(4) for tf in ("H4", "H1", "M15")],
    ],
)
def test_a_board_of_any_shape_stays_within_what_telegram_shows(series):
    encoded = render_forecast_board(cells_of(*series))
    assert max(Image.open(io.BytesIO(encoded)).size) <= LONGEST_SIDE
    # In a NATS reply it travels as base64, four bytes for three, and 1 MB is the limit.
    assert len(encoded) < 700_000


# ── Which candles ─────────────────────────────────────────────────────────


def test_a_position_is_counted_in_candles_so_a_weekend_takes_no_room():
    bars = candles()
    assert _position(bars, bars[200].open_time) == 200
    # Inside the weekend: the last candle before it.
    assert _position(bars, bars[199].open_time + 20 * HOUR) == 199
    assert _position(bars, FIRST_OPEN - HOUR) == -1


def test_the_whole_pattern_is_shown_and_an_old_zone_reaches_just_as_far():
    bars = candles(700)

    def shown(chart: dict) -> int:
        return _candles_to_show(ForecastChart.model_validate({"title": "Gaps", **chart}), bars)

    assert shown({"path": [point(bars[-181], 100)]}) == 180 + LEAD_CANDLES
    assert shown({"path": [point(bars[0], 100)]}) == MOST_CANDLES
    # A model's oldest open zone is the reason to go this far back, so it is not
    # held to a shorter window than a pattern is.
    old_zone = {"since": bars[0].open_time, "price_low": 90, "price_high": 91}
    assert shown({"zones": [old_zone]}) == MOST_CANDLES


def test_a_far_zone_does_not_flatten_the_candles_it_is_drawn_among():
    bars = candles(700)
    # The saw-tooth runs 99 to 107, so everything but the zones spans eight.
    room = 8 * MOST_ZONE_REACH
    near = {"since": bars[-50].open_time, "price_low": 107, "price_high": 107 + room / 2}
    far = {"since": bars[-50].open_time, "price_low": 10, "price_high": 11}
    chart = ForecastChart.model_validate({"title": "Gaps", "zones": [near, far]})
    drawing = _Drawing(Figure().add_subplot(), chart, bars, MOST_CANDLES, UTC)

    drawing._frame(None)
    lowest, highest = drawing._axes.get_ylim()

    # The far band is drawn and clipped, not left holding the axis open.
    assert lowest > 11
    assert highest > 107 + room / 2


def tags_of(chart: dict, bars: list[Candle]) -> dict[str, str]:
    """The price column as written price to the colour it was written in."""
    forecast = result(chart, bars)
    assert forecast.chart is not None
    drawing = _Drawing(Figure().add_subplot(), forecast.chart, bars, 90, UTC)
    drawing.draw(forecast)
    return {
        written.get_text(): written.get_bbox_patch().get_facecolor()
        for written in drawing._axes.texts
        if written.get_bbox_patch() is not None
    }


def test_the_price_column_states_the_window_the_close_and_every_named_level():
    bars = candles(200)
    # The saw-tooth runs 99 to 107 and ends on a close of 104.
    named = {"since": bars[-40].open_time, "price_low": 110, "price_high": 111, "label": "gap"}
    unnamed = {"since": bars[-40].open_time, "price_low": 101, "price_high": 102.5}
    chart = {"zones": [named, unnamed], "scenarios": [arrow(110)]}

    tags = tags_of(chart, bars)

    assert set(tags) == {"107.00", "99.00", "104.00", "110.00"}
    # The arrow is drawn last, so the level it points at takes its colour, and a
    # band the model did not name stays off the column.
    assert tags["110.00"] == to_rgba(SCENARIO_COLORS[0])
    assert tags["107.00"] == tags["99.00"] == to_rgba(EXTREME_COLOR)


def test_the_price_column_is_the_same_one_the_position_picture_carries():
    # Both charts call into qte_shared for it, so neither can drift on its own.
    assert chart_image.draw_price_column is draw_price_column
    assert position_chart.draw_price_column is draw_price_column


def test_a_price_written_to_many_places_is_not_cut_off_by_its_cell():
    from matplotlib.backends.backend_agg import FigureCanvasAgg

    figure = Figure(figsize=(8, 4), dpi=100)
    FigureCanvasAgg(figure)
    axes = figure.add_axes((0.02, 0.1, 0.9, 0.8))
    axes.set_ylim(0.0000116, 0.0000130)
    draw_price_axes(axes, tag_positions=(), gap=0.0, label_size=9.5, label_color="black")

    keep_labels_inside(figure, axes, 0.0)

    labels = axes.yaxis.get_tightbbox(figure.canvas.get_renderer())
    assert labels.x0 >= 0
    # A cell that already holds its labels is left exactly where it was.
    before = axes.get_position().bounds
    keep_labels_inside(figure, axes, 0.0)
    assert axes.get_position().bounds == before


def test_a_long_window_is_drawn_wider_rather_than_thinner():
    bars = candles(700)
    old_zone = {"since": bars[0].open_time, "price_low": 90, "price_high": 91}

    def width_of(chart: dict) -> int:
        encoded = draw_one(result(chart, bars), bars)
        return Image.open(io.BytesIO(encoded)).size[0]

    # Six hundred candles against ninety: the picture grows with the window rather
    # than squeezing them, and stops where Telegram would scale it down anyway.
    assert width_of({}) < width_of({"zones": [old_zone]}) <= LONGEST_SIDE


def test_a_line_keeps_its_slope_when_it_began_before_the_chart():
    history = candles(700)
    neckline = {"points": [point(history[200], 90), point(history[600], 110)]}
    chart = ForecastChart.model_validate({"title": "Gaps", "lines": [neckline]})
    drawing = _Drawing(Figure().add_subplot(), chart, history, MOST_CANDLES, UTC)
    last_shown = MOST_CANDLES - 1
    assert drawing._price_of(chart.lines[0], last_shown) == pytest.approx(110 + 99 * 20 / 400)


def test_a_pattern_older_than_the_chart_is_still_drawn():
    history = candles(700)
    old_swings = [point(history[place], 100 + place % 5, "Head") for place in (100, 200, 300)]
    chart = {"path": old_swings, "lines": [{"label": "Neckline", "points": old_swings[:2]}]}
    assert draw_one(result(chart, history), history).startswith(b"\x89PNG")


# ── What a model may ask for ──────────────────────────────────────────────


@pytest.mark.parametrize(
    "chart",
    [
        {"title": ""},
        {"scenarios": [{"label": "Touched", "price": 100, "probability": 0.6}]},
        {"scenarios": [arrow(1), arrow(2), arrow(3)]},
        {"scenarios": [arrow(float("nan"))]},
        {"lines": [{"points": []}]},
        {"lines": [{"points": [point(bar, 100) for bar in reversed(candles(2))]}]},
        {"zone": []},
        {"path": [{"time": datetime(2026, 12, 1), "price": 100}]},
    ],
)
def test_a_chart_nobody_could_read_is_refused(chart):
    with pytest.raises(ValidationError):
        ForecastChart.model_validate({"title": "Gaps", **chart})
