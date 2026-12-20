"""The contract a forecast model in ``__forecasts__/`` implements.

A model reads closed candles and reports what it sees. It opens no connection:
the service hands it a frame, stores what it returns and sends the messages.

**Structural, like the strategy contract.** A private repository may subclass
:class:`ForecastBase` or restate it, so it can be built and tested without the
engine. That is why the schedule and the parameters are plain tables rather
than classes of ours — and they are the same tables ``config/forecast.toml``
overrides, so there is one spelling to learn::

    class FairValueGap(ForecastBase):
        timeframes = ("H1",)
        schedule = {"trigger": "weekly", "weekday": "MON", "time": "00:00"}
        parameters = ({"name": "min_gap_atr", "type": "float", "default": 0.25},)

The name a model runs under is the alias its repository publishes, not an
attribute of the class.
"""

from __future__ import annotations

import inspect
from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import pandas as pd

from qte_shared.forecasts.report import ForecastReport, ForecastTrigger

#: What the service drives: a :class:`ForecastBase`, or a class shaped like one.
ForecastLike = Any


@dataclass(frozen=True, slots=True)
class ForecastContext:
    """Everything a model is told besides its candles."""

    symbol: str
    timeframe: str
    #: Close time of the last candle in the frame: the "now" of this forecast.
    as_of: datetime
    trigger: ForecastTrigger
    params: Mapping[str, Any] = field(default_factory=dict)


class ForecastBase(ABC):
    """Base class for a forecast model. Only :meth:`forecast` is required."""

    #: Every timeframe the model supports. Asking for another one is refused.
    timeframes: Sequence[str] = ()
    #: The ones it runs on when the configuration names none; empty means all.
    default_timeframes: Sequence[str] = ()
    #: When it runs by itself — the schedule keys of ``config/forecast.toml``. Several
    #: schedules are a list of such tables, each naming its ``timeframes``.
    schedule: Mapping[str, Any] | Sequence[Mapping[str, Any]] = {"trigger": "candle_close"}
    #: What ``[models.<name>.params]`` and ``/forecast`` may set, in the order
    #: the command lists them. See :class:`qte_forecast.parameters.ForecastParameter`.
    parameters: Sequence[Mapping[str, Any]] = ()
    #: Most closed candles handed to :meth:`forecast`.
    history_bars: int = 1000
    #: Fewest it can answer on; below this the service reports ``WARMING_UP``.
    minimum_bars: int = 200

    def __init__(self, params: Mapping[str, Any] | None = None) -> None:
        self.params: dict[str, Any] = dict(params or {})

    @abstractmethod
    def forecast(
        self, candles: pd.DataFrame, context: ForecastContext
    ) -> ForecastReport | Mapping[str, Any] | None:
        """Report on the last closed candle, or return ``None`` for nothing to say.

        *candles* is an OHLCV frame indexed by **open time** in UTC, oldest
        first, whose last row is the bar that closed at ``context.as_of``.
        """


def implements_forecast_contract(candidate: Any) -> bool:
    """Whether *candidate* is a concrete class the service can run."""
    return (
        inspect.isclass(candidate)
        and not inspect.isabstract(candidate)
        and callable(getattr(candidate, "forecast", None))
        and bool(getattr(candidate, "timeframes", None))
    )


__all__ = ["ForecastBase", "ForecastContext", "ForecastLike", "implements_forecast_contract"]
