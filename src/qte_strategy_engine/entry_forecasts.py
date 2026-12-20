"""The forecasts a symbol had when a position was opened on it.

Read from Redis, where ``qte-forecast`` leaves the newest scheduled result of
every series. Read and not asked for: a trade's message must not wait on a model,
and a forecast computed after the entry is not what was known at it.

Called from the Telegram worker, so nothing here is on the trade path. On a
connection of its own, opened at the first entry, because the notifier is built
before the runner connects anything.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from typing import Any

from qte_shared.cache import RedisState
from qte_shared.forecasts import ForecastResult
from qte_shared.logging_setup import get_logger

log = get_logger(__name__)

#: An entry on the hour is decided in the same second the hour's forecast is
#: still being computed. This is how long the one before it stands in.
REPLACEMENT_DELAY = timedelta(minutes=2)

#: Seconds the message waits for Redis before going out without forecasts.
READ_TIMEOUT = 2.0


class EntryForecasts:
    """Answers "what did the models say about this symbol at that moment"."""

    def __init__(self, state: RedisState | None = None) -> None:
        self._state = state or RedisState()

    async def known_at(self, symbol: str, moment: datetime) -> list[dict[str, Any]]:
        """The results in force on *symbol* at *moment*, as JSON. Never raises."""
        try:
            async with asyncio.timeout(READ_TIMEOUT):
                await self._state.connect()
                stored = await self._state.get_forecasts(symbol)
            results = [ForecastResult.model_validate(record) for record in stored]
        except Exception as failure:  # noqa: BLE001 - the trade's message goes out regardless
            log.warning("Could not read the forecasts of %s: %r", symbol, failure)
            return []
        return [
            result.model_dump(mode="json")
            for result in sorted(results, key=lambda result: (result.model, result.timeframe))
            if (result.lines or result.note) and _in_force(result, moment)
        ]

    async def close(self) -> None:
        await self._state.close()


def _in_force(result: ForecastResult, moment: datetime) -> bool:
    if result.as_of is None or result.valid_until is None:
        return False
    return result.as_of <= moment < result.valid_until + REPLACEMENT_DELAY


__all__ = ["EntryForecasts"]
