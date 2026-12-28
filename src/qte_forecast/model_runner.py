"""One model, one window of closed candles, one result.

Everything a private model can do wrong ends here as a ``FAILED`` result: it
raises, it returns something unreadable, it never returns. It runs in a worker
thread so a slow one cannot stall the candle subscriptions or the control plane.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from typing import Any, NamedTuple

from qte_forecast.forecast_loader import ForecastModel
from qte_forecast.forecast_plan import ForecastSeries
from qte_shared.forecasts import (
    ForecastContext,
    ForecastOutcome,
    ForecastReport,
    ForecastResult,
    ForecastState,
    ForecastTrigger,
)
from qte_shared.logging_setup import get_logger
from qte_shared.models import Candle
from qte_shared.strategies.strategy_base import candles_to_frame
from qte_shared.timeframes import bucket_close

log = get_logger(__name__)


class ModelAnswer(NamedTuple):
    """A result, and the candles the model read to give it."""

    result: ForecastResult
    candles: Sequence[Candle]
    #: How each line ended, once a forecast is looked at again. The candles then run on
    #: past ``result.as_of``; empty, they end there.
    outcomes: Sequence[ForecastOutcome | None] = ()


class ModelRunner:
    """Runs a model on a window, always returning a :class:`ForecastResult`."""

    def __init__(self, timeout: float) -> None:
        self._timeout = timeout
        #: Runs that outlived their deadline. A thread cannot be stopped, so the
        #: model is refused until its last run ends — otherwise every close
        #: would leave one more of them computing in the background.
        self._overrunning: dict[str, asyncio.Future[Any]] = {}

    async def run(
        self,
        model: ForecastModel,
        series: ForecastSeries,
        candles: Sequence[Candle],
        *,
        params: Mapping[str, Any],
        trigger: ForecastTrigger,
    ) -> ForecastResult:
        """Answer for the last candle of *candles*, oldest first and all closed."""
        as_of = bucket_close(candles[-1].open_time, series.timeframe) if candles else None

        def result(state: ForecastState, **fields: Any) -> ForecastResult:
            return ForecastResult(
                model=model.model_name,
                symbol=series.symbol,
                timeframe=series.timeframe,
                trigger=trigger,
                as_of=as_of,
                params=dict(params),
                state=state,
                **fields,
            )

        if as_of is None or len(candles) < model.minimum_bars:
            return result(
                ForecastState.WARMING_UP,
                reason=f"{len(candles)} of {model.minimum_bars} closed candles",
            )
        overrunning = self._overrunning.get(model.model_name)
        if overrunning is not None and not overrunning.done():
            return result(ForecastState.BUSY, reason="its previous run has not finished yet")

        context = ForecastContext(
            symbol=series.symbol,
            timeframe=series.timeframe,
            as_of=as_of,
            trigger=trigger,
            params=dict(params),
        )
        computing = asyncio.ensure_future(
            asyncio.to_thread(_compute, model, list(candles), context)
        )
        finished, _ = await asyncio.wait({computing}, timeout=self._timeout)
        if not finished:
            self._overrunning[model.model_name] = computing
            computing.add_done_callback(_collect)
            return result(ForecastState.FAILED, reason=f"no answer within {self._timeout:g}s")
        try:
            report = computing.result()
        except Exception as error:
            log.exception(
                "Forecast model %s failed on %s %s",
                model.model_name,
                series.symbol,
                series.timeframe,
            )
            return result(ForecastState.FAILED, reason=f"{type(error).__name__}: {error}")
        return result(ForecastState.READY, lines=report.lines, note=report.note, chart=report.chart)


def _compute(
    model: ForecastModel, candles: list[Candle], context: ForecastContext
) -> ForecastReport:
    """Run in the worker thread, the frame and the validation included.

    A fresh instance every time: a forecast is a function of its candles and its
    parameters, so nothing may be carried over from the run before.
    """
    frame = candles_to_frame(candles[-model.history_bars :])
    answer = model.model_class(dict(context.params)).forecast(frame, context)
    if answer is None:
        return ForecastReport()
    return ForecastReport.model_validate(answer)


def _collect(computing: asyncio.Future[Any]) -> None:
    """Read a late run's outcome, so asyncio does not report it as never retrieved."""
    if not computing.cancelled() and computing.exception() is not None:
        log.warning("A forecast run past its deadline ended with %r", computing.exception())


__all__ = ["ModelRunner"]
