"""A worked example of the forecast contract — not a forecast to act on.

Copy this folder into ``__forecasts__/`` to see the pipeline move. What is worth
copying is the shape: ``load_all()`` names the models, the class declares what it
supports and what an operator may set, and :meth:`forecast` reads closed candles
and returns lines. It opens no connection and sends nothing.

It states no probability, because it has measured none. A model that does must
put ``baseline`` beside ``probability``: the same number for any price level at
the same distance.

A real repository keeps its models in a package of its own and lets this file
prepend that repository's ``src/`` to ``sys.path``. Do not call the package
``qte_forecast``: that is the service's, and the import would find the wrong one.
"""

from __future__ import annotations

import pandas

from qte_shared.forecasts import ForecastBase, ForecastContext, ForecastLine, ForecastReport


class InsideBar(ForecastBase):
    """Reports a candle whose whole range sits inside the one before it."""

    timeframes = ("M15", "H1", "H4")
    default_timeframes = ("H4",)
    schedule = {"trigger": "candle_close"}
    parameters = (
        {
            "name": "minimum_range",
            "type": "float",
            "default": 0.0,
            "minimum": 0,
            "description": "smallest outer-bar range worth reporting, in price units",
        },
    )
    history_bars = 50
    minimum_bars = 2

    def forecast(
        self, candles: pandas.DataFrame, context: ForecastContext
    ) -> ForecastReport | None:
        outer_bar, inner_bar = candles.iloc[-2], candles.iloc[-1]
        is_inside = inner_bar["high"] < outer_bar["high"] and inner_bar["low"] > outer_bar["low"]
        outer_range = outer_bar["high"] - outer_bar["low"]
        if not is_inside or outer_range < self.params["minimum_range"]:
            return None
        return ForecastReport(
            lines=(
                ForecastLine(
                    label="Inside bar",
                    price_low=outer_bar["low"],
                    price_high=outer_bar["high"],
                    detail="range of the bar it formed inside",
                ),
            )
        )


def load_all() -> dict[str, type[ForecastBase]]:
    """What this repository publishes: the name a model runs under, and its class."""
    return {"QTE_EXAMPLE_INSIDE_BAR": InsideBar}
