"""Executable spec for the position chart picture.

Pins what the picture shows rather than how it looks: which bars make the
window (the lookback before the entry, the cache edge, the exit bar), where the
exit path starts when the entry has left the cache, how close labels are kept
apart, and that a render produces a PNG with no Telegram or Redis behind it.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from qte_shared.models import Candle
from qte_shared.price_column import price_decimals
from qte_strategy_engine.position_chart import (
    EXIT_MARKS,
    LOOKBACK_BARS,
    STOP_COLOR,
    TARGET_COLOR,
    ChartExit,
    ChartLevels,
    charts_available,
    render_position_chart,
    select_window,
    spread_labels,
)

BAR = timedelta(minutes=15)
FIRST_OPEN = datetime(2026, 12, 1, tzinfo=UTC)


def _candles(count: int, *, start_price: float = 2340.0) -> list[Candle]:
    candles = []
    price = start_price
    for index in range(count):
        close_price = price + (0.8 if index % 3 else -0.5)
        candles.append(
            Candle(
                symbol="XAUUSD",
                timeframe="M15",
                open_time=FIRST_OPEN + BAR * index,
                open=price,
                high=max(price, close_price) + 0.4,
                low=min(price, close_price) - 0.4,
                close=close_price,
            )
        )
        price = close_price
    return candles


def _levels(candles: list[Candle], entry_index: int, *, side: str = "LONG") -> ChartLevels:
    entry_bar = candles[entry_index]
    return ChartLevels(
        side=side,
        entry=entry_bar.close,
        # Stamped at the bar's close, as the runner stamps a signal.
        entry_time=entry_bar.open_time + BAR,
        sl=entry_bar.close - 5,
        tp1=entry_bar.close + 5,
        tp2=entry_bar.close + 10,
    )


def test_the_lookback_is_the_same_bar_count_on_every_timeframe():
    candles = _candles(900)
    levels = _levels(candles, 800)
    # Counted in bars rather than in wall-clock hours, so a weekend takes no room
    # and the picture is as long on M15 as it is on D1.
    for timeframe in ("M5", "M15", "H1", "H4", "D1"):
        assert len(select_window(candles, timeframe, levels).candles) == LOOKBACK_BARS + 1


def test_entry_window_ends_on_the_entry_bar_and_reaches_back_the_whole_lookback():
    candles = _candles(900)
    levels = _levels(candles, 800)

    window = select_window(candles, "M15", levels)

    assert window.candles[-1] == candles[800]
    assert window.entry_index == len(window.candles) - 1
    assert len(window.candles) == LOOKBACK_BARS + 1
    assert window.exit_index is None


def test_entry_window_takes_the_whole_cache_when_it_is_shorter_than_the_lookback():
    candles = _candles(120)
    levels = _levels(candles, 119)

    window = select_window(candles, "M15", levels)

    assert window.candles == candles
    assert window.entry_index == 119


def test_exit_window_runs_from_the_lookback_to_the_exit_bar():
    candles = _candles(500)
    levels = _levels(candles, 300)
    exit_at = ChartExit("TP2", levels.tp2, candles[420].open_time + BAR)

    window = select_window(candles, "M15", levels, exit_at)

    assert window.candles[-1] == candles[420]
    assert window.exit_index == len(window.candles) - 1
    assert window.candles[window.entry_index] == candles[300]


def test_exit_window_reports_an_entry_that_left_the_cache():
    candles = _candles(500)
    levels = _levels(candles, 100)
    cached = candles[200:]
    exit_at = ChartExit("SL", levels.sl, candles[450].open_time + BAR)

    window = select_window(cached, "M15", levels, exit_at)

    assert window.entry_index is None
    assert window.candles[0] == candles[200]
    assert window.candles[-1] == candles[450]


def test_a_signal_stamped_a_moment_early_still_finds_its_bar():
    candles = _candles(50)
    levels = _levels(candles, 40)
    early = ChartLevels(
        side="LONG", entry=levels.entry, entry_time=levels.entry_time - timedelta(seconds=2)
    )

    window = select_window(candles, "M15", early)

    assert window.candles[window.entry_index] == candles[40]


@pytest.mark.parametrize("action", ["TP", "TP2", "SL", "R_SL", "FLAT"])
@pytest.mark.parametrize("position_side", ["LONG", "SHORT"])
def test_exit_needs_positive_price_gain_even_for_a_target_or_trailed_stop(action, position_side):
    levels = ChartLevels(side=position_side, entry=100.0, entry_time=FIRST_OPEN)
    direction = 1 if levels.is_long else -1
    assert ChartExit(action, 100.0 + direction, FIRST_OPEN).is_win(levels)
    assert not ChartExit(action, 100.0, FIRST_OPEN).is_win(levels)
    assert not ChartExit(action, 100.0 - direction, FIRST_OPEN).is_win(levels)


@pytest.mark.skipif(not charts_available(), reason="needs the charts extra")
@pytest.mark.parametrize(
    ("action", "change", "expected_color"),
    [
        ("TP2", -1, TARGET_COLOR),
        ("TP", -1, TARGET_COLOR),
        ("SL", 1, STOP_COLOR),
        ("R_SL", 0, STOP_COLOR),
        ("FLAT", 1, STOP_COLOR),
    ],
)
def test_exit_action_is_coloured_and_anchored_after_the_side(
    monkeypatch, action, change, expected_color
):
    from matplotlib.figure import Figure

    candles = _candles(50)
    levels = _levels(candles, 35, side="SHORT")
    exit_at = ChartExit(action, levels.entry + change, candles[-1].open_time + BAR)
    window = select_window(candles, "M15", levels, exit_at)
    save_figure = Figure.savefig

    def inspect_title(figure, *arguments, **keywords):
        price_axis = figure.axes[0]
        assert price_axis.get_title(loc="left") == "XAGUSD · M15 · SHORT"
        assert price_axis.get_title(loc="right").startswith("Closed 2026-")
        expected = f"{EXIT_MARKS[action]} {action}"
        (suffix,) = [artist for artist in price_axis.texts if artist.get_text() == expected]
        assert suffix.get_color() == expected_color
        assert suffix.xycoords.get_text() == price_axis.get_title(loc="left")
        assert suffix.xy == (1, 0)
        return save_figure(figure, *arguments, **keywords)

    monkeypatch.setattr(Figure, "savefig", inspect_title)
    render_position_chart(window, symbol="XAGUSD", timeframe="M15", levels=levels, exit_at=exit_at)


def test_price_decimals_follow_the_price_level():
    assert price_decimals([1.08452]) == 5
    assert price_decimals([155.123]) == 3
    assert price_decimals([2345.1]) == 2


def test_spread_labels_keeps_order_and_minimum_gap():
    placed = spread_labels([10.0, 10.1, 10.05, 20.0], 1.0, 0.0, 30.0)

    by_price = sorted(zip([10.0, 10.1, 10.05, 20.0], placed, strict=True))
    positions = [position for _, position in by_price]
    assert positions == sorted(positions)
    assert all(
        upper - lower >= 1.0 - 1e-9 for lower, upper in zip(positions, positions[1:], strict=False)
    )
    # A label already clear of the others stays on its price.
    assert placed[3] == 20.0


def test_spread_labels_pulls_a_stack_back_under_the_axis_top():
    placed = spread_labels([29.9, 29.95, 30.0], 1.0, 0.0, 30.0)

    assert max(placed) <= 30.0
    assert min(placed) >= 27.0


@pytest.mark.skipif(not charts_available(), reason="needs the charts extra")
@pytest.mark.parametrize("scenario", ["entry", "exit", "out-of-cache"])
def test_render_produces_a_png(scenario):
    candles = _candles(500)
    levels = _levels(candles, 300)
    exit_at = None
    history = candles[:301]
    if scenario != "entry":
        exit_at = ChartExit("TP2", levels.tp2, candles[420].open_time + BAR)
        history = candles[:421] if scenario == "exit" else candles[350:421]

    window = select_window(history, "M15", levels, exit_at)
    image = render_position_chart(
        window, symbol="XAUUSD", timeframe="M15", levels=levels, exit_at=exit_at, dpi=60
    )

    assert image.startswith(b"\x89PNG\r\n\x1a\n")


def test_render_refuses_an_empty_window():
    levels = ChartLevels(side="LONG", entry=1.0, entry_time=FIRST_OPEN)
    with pytest.raises(ValueError):
        render_position_chart(
            select_window([], "M15", levels), symbol="X", timeframe="M15", levels=levels
        )
