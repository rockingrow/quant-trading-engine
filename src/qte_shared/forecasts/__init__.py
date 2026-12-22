"""What a forecast model returns, and the contract it implements.

The forecast counterpart of :mod:`qte_shared.strategies`: a private repository
mounted in ``__forecasts__/`` publishes models, the ``qte-forecast`` service
runs them. Only what more than one service reads is here; schedules, parameters
and discovery belong to :mod:`qte_forecast`.
"""

from __future__ import annotations

from qte_shared.forecasts.chart import (
    ChartLine,
    ChartPoint,
    ChartScenario,
    ChartZone,
    ForecastChart,
)
from qte_shared.forecasts.forecast_base import (
    ForecastBase,
    ForecastContext,
    ForecastLike,
    implements_forecast_contract,
)
from qte_shared.forecasts.outcome import ForecastOutcome, OutcomeState
from qte_shared.forecasts.report import (
    RESULT_SCHEMA_VERSION,
    ForecastLine,
    ForecastReport,
    ForecastResult,
    ForecastState,
    ForecastTarget,
    ForecastTrigger,
    SymbolForecast,
)

__all__ = [
    "RESULT_SCHEMA_VERSION",
    "ChartLine",
    "ChartPoint",
    "ChartScenario",
    "ChartZone",
    "ForecastBase",
    "ForecastChart",
    "ForecastContext",
    "ForecastLike",
    "ForecastLine",
    "ForecastOutcome",
    "ForecastReport",
    "ForecastResult",
    "ForecastState",
    "ForecastTarget",
    "ForecastTrigger",
    "OutcomeState",
    "SymbolForecast",
    "implements_forecast_contract",
]
