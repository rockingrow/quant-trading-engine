"""What a forecast model returns, and the contract it implements.

The forecast counterpart of :mod:`qte_shared.strategies`: a private repository
mounted in ``__forecasts__/`` publishes models, the ``qte-forecast`` service
runs them. Only what more than one service reads is here; schedules, parameters
and discovery belong to :mod:`qte_forecast`.
"""

from __future__ import annotations

from qte_shared.forecasts.forecast_base import (
    ForecastBase,
    ForecastContext,
    ForecastLike,
    implements_forecast_contract,
)
from qte_shared.forecasts.report import (
    RESULT_SCHEMA_VERSION,
    ForecastLine,
    ForecastReport,
    ForecastResult,
    ForecastState,
    ForecastTrigger,
)

__all__ = [
    "RESULT_SCHEMA_VERSION",
    "ForecastBase",
    "ForecastContext",
    "ForecastLike",
    "ForecastLine",
    "ForecastReport",
    "ForecastResult",
    "ForecastState",
    "ForecastTrigger",
    "implements_forecast_contract",
]
