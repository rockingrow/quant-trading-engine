"""Forecasts behind a trade's candles: which, where, and for whose eyes."""

from __future__ import annotations

import io
from datetime import timedelta

import matplotlib.pyplot as plt
import pytest
from PIL import Image, ImageChops
from test_chart_notify import (  # noqa: F401 - the fixture is used by name
    BAR,
    FIRST_OPEN,
    FakeCycles,
    FakePhotoSink,
    FakeState,
    RecordingBus,
    _candles,
    _event,
    _notifier,
    chart_settings,
)

from qte_shared.config import settings
from qte_shared.db.forecasts import StoredForecast
from qte_shared.forecasts import (
    ForecastOutcome,
    ForecastResult,
    ForecastState,
    ForecastTrigger,
    OutcomeState,
)
from qte_shared.forecasts.broadcast import ForecastBroadcast
from qte_shared.forecasts.overlay import MOST_OVERLAYS, limited, place_forecasts
from qte_strategy_engine import position_chart
from qte_strategy_engine.position_chart import ChartLevels, ChartWindow, render_position_chart

HOUR = timedelta(hours=1)


def forecast(hours: float, price: float, *, model="FVG", outcome=None, slope=0.0, up=True):
    """An H1 forecast made *hours* after the first candle opened."""
    line = {
        "label": "Gap",
        "direction": "UP" if up else "DOWN",
        "target": {"price": price, "slope_per_bar": slope, "horizon_bars": 100},
    }
    result = ForecastResult(
        model=model,
        symbol="XAUUSD",
        timeframe="H1",
        trigger=ForecastTrigger.SCHEDULE,
        state=ForecastState.READY,
        as_of=FIRST_OPEN + hours * HOUR,
        lines=(line,),
    )
    return StoredForecast(f"{model}-{hours}-{price}", result, (outcome,))


def reached(hours: float, price: float) -> ForecastOutcome:
    return ForecastOutcome(
        state=OutcomeState.REACHED, settled_at=FIRST_OPEN + hours * HOUR, bars=2, price=price
    )


def place(*forecasts, first_shown=100, last_shown=199, low=2300.0, high=2400.0):
    return place_forecasts(
        forecasts,
        _candles(),
        "M15",
        first_shown=first_shown,
        last_shown=last_shown,
        price_low=low,
        price_high=high,
    )


def test_a_level_is_placed_by_time_on_the_bars_of_the_chart():
    # 30 hours are 120 quarters: bar 119 closed there, the nineteenth one shown.
    [still_open] = place(forecast(30, 2360))
    assert (still_open.starts_bar, still_open.ends_bar, still_open.state) == (19, None, None)
    [settled] = place(forecast(20, 2360, outcome=reached(40, 2360)))
    assert (settled.starts_bar, settled.ends_bar) == (-21, 59)
    # A slope is stated per hour, and this chart has four bars to the hour.
    [sloped] = place(forecast(30, 2360, slope=1.0))
    assert sloped.price_at(sloped.starts_bar + 4) == 2361


def test_nothing_from_after_the_last_bar_is_shown():
    # The picture ends at hour 50.
    assert place(forecast(51, 2360)) == []
    [then_open] = place(forecast(30, 2360, outcome=reached(51, 2360)))
    assert then_open.state is None and then_open.ends_bar is None


def test_what_ended_before_the_chart_or_lies_off_its_axis_is_left_out():
    assert place(forecast(5, 2360, outcome=reached(25, 2360))) == []
    assert place(forecast(30, 2500), forecast(30, 2200)) == []
    lost = reached(40, 2360).model_copy(update={"state": OutcomeState.LOST})
    assert place(forecast(30, 2360, outcome=lost)) == []


def test_a_level_forecast_every_day_is_one_line_from_the_first_time():
    [merged] = place(forecast(48, 2360.1), forecast(30, 2360.0), forecast(28, 2360.2))
    assert (merged.price, merged.starts_bar) == (2360.1, 11)
    assert len(place(forecast(48, 2360), forecast(30, 2360, model="OTHER"))) == 2


def test_only_the_newest_few_are_drawn_and_the_public_gets_its_own_few():
    placed = place(*(forecast(49 - step, 2310 + 8 * step) for step in range(8)),
                   forecast(30, 2390, model="PUBLIC"))  # fmt: skip
    assert len(limited(placed)) == MOST_OVERLAYS
    assert [entry.model for entry in limited(placed, {"PUBLIC"})] == ["PUBLIC"]
    assert limited(placed, set()) == ()


# ── On the picture ────────────────────────────────────────────────────────


LEVELS = ChartLevels(side="LONG", entry=2358.0, entry_time=FIRST_OPEN + 200 * BAR, sl=2350.0)


def test_it_is_drawn_faintly_and_moves_nothing_else(monkeypatch):
    window = ChartWindow(candles=_candles()[100:200], entry_index=99)
    axes_seen = []
    draw = position_chart._draw_forecasts

    def spy(price_axis, forecasts):
        before = (price_axis.get_xlim(), price_axis.get_ylim(), len(price_axis.lines))
        draw(price_axis, forecasts)
        axes_seen.append((before, price_axis))

    monkeypatch.setattr(position_chart, "_draw_forecasts", spy)
    monkeypatch.setattr(plt, "close", lambda figure: None)
    placed = limited(place(forecast(30, 2352), forecast(20, 2355, outcome=reached(40, 2355))))
    chart = {"symbol": "XAUUSD", "timeframe": "M15", "levels": LEVELS}
    with_them = render_position_chart(window, **chart, forecasts=placed)
    without = render_position_chart(window, **chart)
    first, second = (Image.open(io.BytesIO(png)).convert("RGB") for png in (with_them, without))
    assert first.size == second.size
    assert ImageChops.difference(first, second).getbbox() is not None
    (limits_x, limits_y, line_count), axis = axes_seen[0]
    assert (axis.get_xlim(), axis.get_ylim()) == (limits_x, limits_y)
    for line in axis.lines[line_count : line_count + 2]:
        assert line.get_alpha() < 0.5
        assert line.get_zorder() < min(entry.get_zorder() for entry in axis.collections[:2])
    monkeypatch.undo()
    plt.close("all")


# ── For whose eyes ────────────────────────────────────────────────────────


class FakeForecasts:
    def __init__(self, *stored, failure=None) -> None:
        self.stored, self.failure = list(stored), failure

    async def visible(self, symbol, starts, ends):
        if self.failure:
            raise self.failure
        return self.stored


class StateWithFlags(FakeState):
    def __init__(self, broadcast: ForecastBroadcast) -> None:
        super().__init__(_candles())
        self.broadcast = broadcast

    async def get_flag(self, name, default=None):
        return self.broadcast.to_payload()


@pytest.fixture
def drawn(chart_settings, monkeypatch):  # noqa: F811
    """Draws a chart, and says which models each audience's picture shows."""
    monkeypatch.setattr(settings.chart, "show_forecasts", True)

    async def draw(repository, broadcast):
        charts = _notifier(FakePhotoSink(), FakeCycles(), StateWithFlags(broadcast), RecordingBus())
        charts._forecasts = repository
        charts._renderer = lambda *_, forecasts, **__: ",".join(
            entry.model for entry in forecasts
        ).encode()
        delivery = await charts.process(_event("LONG", 2358.0, 199))
        await charts.stop()
        return delivery.image_for("private").decode(), delivery.image_for("broadcast").decode()

    return draw


async def test_a_public_picture_shows_only_what_was_made_public(drawn):
    repository = FakeForecasts(forecast(40, 2355), forecast(30, 2350, model="SECRET"))
    public = ForecastBroadcast(enabled=True, models=["fvg"], channels=["-1"])
    assert await drawn(repository, public) == ("FVG,SECRET", "FVG")
    public.enabled = False
    assert await drawn(repository, public) == ("FVG,SECRET", "")


async def test_a_chart_is_drawn_without_forecasts_when_they_cannot_be_read(drawn, monkeypatch):
    nobody = ForecastBroadcast()
    assert await drawn(FakeForecasts(failure=ConnectionError("down")), nobody) == ("", "")
    monkeypatch.setattr(settings.chart, "show_forecasts", False)
    assert await drawn(FakeForecasts(forecast(40, 2355)), nobody) == ("", "")
