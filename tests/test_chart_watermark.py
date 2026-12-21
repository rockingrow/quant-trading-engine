"""One watermark, on every chart, beneath everything it shows."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from matplotlib.figure import Figure

from qte_forecast import chart_image
from qte_forecast.model_runner import ModelAnswer
from qte_shared.chart_watermark import WATERMARK_TEXT, WATERMARK_ZORDER, draw_watermark
from qte_shared.forecasts import ForecastResult, ForecastState, ForecastTrigger
from qte_shared.models import Candle
from qte_strategy_engine import position_chart

FIRST_OPEN = datetime(2026, 12, 1, tzinfo=UTC)
BARS = [
    Candle(
        symbol="XAUUSD",
        timeframe="H1",
        open_time=FIRST_OPEN + timedelta(hours=index),
        open=100.0,
        high=101.0 + index % 3,
        low=99.0,
        close=100.5,
    )
    for index in range(30)
]


def draw_position() -> bytes:
    levels = position_chart.ChartLevels(
        side="LONG", entry=100.5, entry_time=FIRST_OPEN + timedelta(hours=30), sl=99.0
    )
    window = position_chart.ChartWindow(candles=BARS, entry_index=29)
    return position_chart.render_position_chart(
        window, symbol="XAUUSD", timeframe="H1", levels=levels
    )


def draw_forecast() -> bytes:
    result = ForecastResult(
        model="FVG",
        symbol="XAUUSD",
        timeframe="H1",
        trigger=ForecastTrigger.SCHEDULE,
        state=ForecastState.READY,
        chart={"title": "Gaps"},
    )
    return chart_image.render_forecast_board([ModelAnswer(result, BARS)])


@pytest.mark.parametrize(
    ("module", "draw"), [(position_chart, draw_position), (chart_image, draw_forecast)]
)
def test_every_chart_is_drawn_over_the_shared_watermark(monkeypatch, module, draw):
    marked = []

    def recorded(axes):
        draw_watermark(axes)
        marked.append(axes)

    monkeypatch.setattr(module, "draw_watermark", recorded)
    assert draw().startswith(b"\x89PNG")
    [axes] = marked
    [mark] = [text for text in axes.texts if text.get_text() == WATERMARK_TEXT]
    others = [*axes.collections, *axes.lines, *axes.patches, *axes.texts]
    assert all(artist.get_zorder() > mark.get_zorder() for artist in others if artist is not mark)


def test_the_mark_sits_in_the_middle_of_the_axes_whatever_they_measure():
    axes = Figure().add_subplot()
    axes.set_xlim(0, 5000)
    draw_watermark(axes)
    [mark] = axes.texts
    assert mark.get_position() == (0.5, 0.5)
    assert mark.get_transform() == axes.transAxes
    assert mark.get_zorder() == WATERMARK_ZORDER
