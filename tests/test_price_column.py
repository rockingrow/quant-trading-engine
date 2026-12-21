"""How a chart writes a price, and the two edges it writes the axis at."""

from __future__ import annotations

import pytest
from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure

from qte_shared.price_column import (
    PriceTags,
    draw_price_axes,
    format_price,
    price_places,
    price_tick_formatter,
    tick_places,
)


@pytest.mark.parametrize(
    ("price", "written"),
    [
        (3681.7349, "3681.73"),
        (2345.1, "2345.10"),
        (155.123, "155.12"),
        (1.08452, "1.08"),
        (1.0, "1.00"),
        (10, "10.00"),
        (-12.3456, "-12.35"),
    ],
)
def test_a_price_of_one_or_more_keeps_two_decimals(price: float, written: str):
    assert format_price(price) == written


@pytest.mark.parametrize(
    ("price", "written"),
    [
        (0.5, "0.50"),
        (0.0123, "0.012"),
        (0.0000123456, "0.000012"),
        (0.00001999, "0.000020"),
        # A shiba-sized price: six leading zeros, then the two digits that matter.
        (0.0000000873, "0.000000087"),
        (-0.00456, "-0.0046"),
    ],
)
def test_a_price_below_one_keeps_its_first_two_digits_past_the_zeros(price: float, written: str):
    assert format_price(price) == written


def test_a_price_that_rounds_up_to_one_is_written_as_one():
    assert format_price(0.99999) == "1.00"


def test_zero_and_a_number_that_is_no_price_do_not_break_the_rule():
    assert format_price(0.0) == "0.00"
    assert price_places(float("inf")) == 2
    assert price_places(float("nan")) == 2


def test_two_levels_at_one_price_are_one_tag_and_the_later_wins():
    tags = PriceTags()
    tags.add(1.2345, "grey")
    tags.add(1.2345, "blue")
    tags.add(1.30, "red")
    tags.add(None, "red")

    assert list(tags) == [(1.2345, "blue"), (1.30, "red")]


def test_two_levels_written_alike_are_still_two_tags():
    tags = PriceTags()
    tags.add(0.00001234, "green")
    tags.add(0.00001249, "red")

    # Both read 0.000012, and they are a stop and a target: neither may vanish.
    assert format_price(0.00001234) == format_price(0.00001249)
    assert len(tags) == 2


def test_ticks_are_written_alike_to_the_places_the_widest_needs():
    assert tick_places([3600.0, 3700.0, 3800.0]) == 2
    assert tick_places([0.00001, 0.00002, 0.00003]) == 6
    # A step finer than the rule would write: three ticks must not read the same.
    assert tick_places([0.00001, 0.0000125, 0.000015]) == 7
    assert tick_places([1.082, 1.084, 1.086]) == 3
    assert tick_places([]) == 2


def draw_axes(low: float, high: float, tags: tuple[float, ...] = ()) -> tuple[list[str], list[str]]:
    """The tick labels of the left and of the right edge, once the figure is drawn."""
    figure = Figure(figsize=(6, 4))
    FigureCanvasAgg(figure)
    axes = figure.add_subplot()
    axes.set_ylim(low, high)
    span = high - low
    right = draw_price_axes(
        axes, tag_positions=tags, gap=span * 0.03, label_size=9, label_color="black"
    )
    figure.canvas.draw()
    left_labels = [label.get_text() for label in axes.get_yticklabels()]
    right_labels = [label.get_text() for label in right.get_yticklabels()]
    return left_labels, right_labels


def test_the_axis_is_written_at_both_edges():
    left, right = draw_axes(3600, 3800)

    assert any(left), "the left edge carries the prices"
    assert left == right
    assert all(label.endswith(".00") for label in left if label)


def test_a_tick_under_a_tag_goes_blank_on_the_right_alone():
    left, right = draw_axes(3600, 3800, tags=(3700.0,))

    assert "3700.00" in left
    assert "3700.00" not in right
    assert len(left) == len(right)


def test_a_coin_priced_in_millionths_is_readable_at_both_edges():
    left, right = draw_axes(0.0000100, 0.0000200)

    assert left == right
    written = [label for label in left if label]
    assert len(set(written)) == len(written), "no two ticks read the same"
    assert all(label.startswith("0.0000") for label in written)


def test_the_formatter_asks_for_its_places_from_the_ticks_it_is_given():
    formatter = price_tick_formatter()
    formatter.set_locs([0.0001, 0.0002])
    assert formatter(0.0001) == "0.00010"
    formatter.set_locs([5000.0, 6000.0])
    assert formatter(5000.0) == "5000.00"
