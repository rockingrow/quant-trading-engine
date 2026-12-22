"""What becomes of a forecast after it was sent.

    a close → grade what is open on its series → Postgres → edit the messages

A forecast is stored before it is sent, graded at every close of its timeframe by the
rule its model stated (:mod:`qte_shared.forecasts.outcome`), and shown again in the
message that made it once a line has its answer.

**Nothing here stops a forecast.** Every method logs its failure and returns: with the
database down the service sends what it always sent, and what was missed is graded at
the next close that finds it back, from the same candles.

Editing runs in a task of its own. A Telegram that is slow or refusing must not hold
up the closes of another series.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import datetime, timedelta
from typing import Any

from qte_forecast.forecast_plan import ForecastSeries
from qte_forecast.model_runner import ModelAnswer
from qte_forecast.telegram import ForecastNotifier
from qte_shared.db.forecasts import ForecastRepository, StoredForecast, StoredMessage
from qte_shared.forecasts import ForecastResult
from qte_shared.forecasts.outcome import grade_result
from qte_shared.logging_setup import get_logger
from qte_shared.models import Candle
from qte_shared.timeframes import bucket_close

log = get_logger(__name__)

#: Audiences a message is kept apart by: one chat may be in both.
PRIVATE_AUDIENCE = "private"
BROADCAST_AUDIENCE = "broadcast"

#: Closes at which a message Telegram will not take is tried again before it is left
#: as it was. The outcome is stored either way.
MOST_REFRESH_ATTEMPTS = 12

#: How long such a message is left alone. Every series asks for a refresh at its own
#: close, and many close at once, so without this one minute could use every attempt up.
REFRESH_PAUSE = timedelta(minutes=10)

#: Seconds a database that does not answer may hold up a close or a message.
DATABASE_TIMEOUT = 10.0

ReadCandles = Callable[[ForecastSeries, Candle | None], Awaitable[list[Candle]]]
DrawBoard = Callable[[Sequence[ModelAnswer]], Awaitable[bytes | None]]


class ForecastReview:
    """Remembers forecasts, grades them and brings their messages up to date."""

    def __init__(
        self,
        repository: ForecastRepository,
        notifier: ForecastNotifier,
        *,
        read_candles: ReadCandles,
        draw: DrawBoard,
        clock: Callable[[], datetime],
    ) -> None:
        self._repository = repository
        self._notifier = notifier
        self._read_candles = read_candles
        self._draw = draw
        self._clock = clock
        self._refreshing: asyncio.Task[None] | None = None
        #: A close asked for a refresh while one was running.
        self._asked_again = False
        #: When a message Telegram would not take was last tried, by its id.
        self._put_off: dict[str, datetime] = {}

    # ── Making a forecast ─────────────────────────────────────────────

    async def remember(self, layout: Sequence[Sequence[ForecastResult]]) -> str | None:
        """Store the forecasts of one message; its id, or ``None`` when there is none."""
        if not layout:
            return None
        try:
            async with asyncio.timeout(DATABASE_TIMEOUT):
                return await self._repository.save_message(layout)
        except Exception:  # noqa: BLE001 - the forecast goes out regardless
            log.exception("Could not store the %s forecast", layout[0][0].model)
            return None

    async def delivered(
        self,
        message_id: str | None,
        *,
        private: Mapping[str, Mapping[str, Any]],
        broadcast: Mapping[str, Mapping[str, Any]],
    ) -> None:
        """Keep which chats have the message, so that it can be edited there."""
        if message_id is None:
            return
        try:
            async with asyncio.timeout(DATABASE_TIMEOUT):
                for audience, receipts in (
                    (PRIVATE_AUDIENCE, private),
                    (BROADCAST_AUDIENCE, broadcast),
                ):
                    if receipts:
                        await self._repository.record_delivery(message_id, audience, receipts)
        except Exception:  # noqa: BLE001 - it is sent; only its picture will stay as it is
            log.exception("Could not record where the forecast message %s went", message_id)

    # ── Grading it ────────────────────────────────────────────────────

    async def open_series(self) -> list[ForecastSeries]:
        """The series a stored forecast is still waiting on."""
        try:
            async with asyncio.timeout(DATABASE_TIMEOUT):
                found = await self._repository.open_series()
        except Exception:  # noqa: BLE001 - the models run without their history
            log.exception("Could not read the open forecasts")
            return []
        return [ForecastSeries(symbol, timeframe) for symbol, timeframe in sorted(found)]

    async def look(self, series: ForecastSeries, candle: Candle) -> None:
        """Grade every open forecast of *series* on the closes up to *candle*."""
        try:
            async with asyncio.timeout(DATABASE_TIMEOUT):
                waiting = await self._repository.open_forecasts(series.symbol, series.timeframe)
                if waiting:
                    candles = await self._read_candles(series, candle)
                    for forecast in waiting:
                        await self._grade(forecast, candles)
        except Exception:  # noqa: BLE001 - the next close grades from the same candles
            log.exception(
                "Could not review the forecasts of %s %s", series.symbol, series.timeframe
            )
        self._refresh_soon()

    async def _grade(self, forecast: StoredForecast, candles: Sequence[Candle]) -> None:
        outcomes = grade_result(forecast.result, forecast.outcomes, candles, self._clock())
        if outcomes == forecast.outcomes:
            return
        await self._repository.settle(forecast, outcomes)
        result = forecast.result
        for line, before, outcome in zip(result.lines, forecast.outcomes, outcomes, strict=True):
            if outcome is not None and before is None:
                log.info(
                    "%s %s %s of %s: %s %s after %d bar(s)",
                    result.model,
                    result.symbol,
                    result.timeframe,
                    result.as_of.isoformat() if result.as_of else "",
                    line.label,
                    outcome.state.value,
                    outcome.bars,
                )

    # ── Showing it ────────────────────────────────────────────────────

    def _refresh_soon(self) -> None:
        """One refresh at a time, and one more when asked while it runs."""
        if self._refreshing is not None and not self._refreshing.done():
            self._asked_again = True
            return
        self._refreshing = asyncio.create_task(self._refresh_all(), name="forecast-refresh")

    async def _refresh_all(self) -> None:
        self._asked_again = True
        while self._asked_again:
            self._asked_again = False
            try:
                if not self._notifier.can_send:
                    return
                async with asyncio.timeout(DATABASE_TIMEOUT):
                    waiting = await self._repository.messages_to_refresh()
                for message in waiting:
                    if not self._is_put_off(message):
                        await self._refresh(message)
            except Exception:  # noqa: BLE001 - tried again at the next close
                log.exception("Could not bring the forecast messages up to date")

    def _is_put_off(self, message: StoredMessage) -> bool:
        tried_at = self._put_off.get(message.message_id)
        # No attempt on it means something settled since, which starts over.
        return (
            tried_at is not None
            and message.attempts > 0
            and self._clock() < tried_at + REFRESH_PAUSE
        )

    async def _refresh(self, message: StoredMessage) -> None:
        try:
            changed = {message.forecasts[named].result.symbol for named in message.unshown}
            pictures: dict[str, bytes | None] = {}
            for symbol in changed:
                answers = await self._drawable(message, symbol)
                picture = await self._draw(answers) if answers else None
                if picture is not None or not answers:
                    pictures[symbol] = picture
            remaining, done = await self._notifier.refresh(message, pictures)
        except Exception:  # noqa: BLE001 - one message must not cost the others theirs
            log.exception("Could not redraw the forecast message %s", message.message_id)
            remaining, done = message.receipts, False
        if not done and message.attempts + 1 >= MOST_REFRESH_ATTEMPTS:
            log.error(
                "Gave up updating the forecast message %s after %d attempts",
                message.message_id,
                message.attempts + 1,
            )
            done = True
        if done:
            self._put_off.pop(message.message_id, None)
        else:
            self._put_off[message.message_id] = self._clock()
        async with asyncio.timeout(DATABASE_TIMEOUT):
            await self._repository.finish_refresh(message, remaining, done=done)

    async def _drawable(self, message: StoredMessage, symbol: str) -> list[ModelAnswer]:
        """What the one picture of *symbol* in *message* shows, with what happened since.

        Empty when a candle a forecast was made on is gone: everything on the picture is
        placed from that candle, so the one already in the chat is the better one.
        """
        answers = []
        for body in message.layout:
            for forecast in (message.forecasts[forecast_id] for forecast_id in body):
                result = forecast.result
                if result.symbol != symbol or result.chart is None:
                    continue
                series = ForecastSeries(symbol, result.timeframe)
                candles = await self._read_candles(series, None)
                if not any(
                    bucket_close(candle.open_time, series.timeframe) == result.as_of
                    for candle in candles
                ):
                    return []
                shown = _up_to_the_answer(forecast, candles)
                answers.append(ModelAnswer(result, shown, forecast.outcomes))
        return answers

    async def settled(self) -> None:
        """Wait for the edits under way. For the shutdown, and for the tests."""
        if self._refreshing is not None:
            await self._refreshing

    async def close(self) -> None:
        """Drop the edits under way: what they did not finish is still marked."""
        if self._refreshing is not None:
            self._refreshing.cancel()
            await asyncio.gather(self._refreshing, return_exceptions=True)
        await self._repository.close()


def _up_to_the_answer(forecast: StoredForecast, candles: Sequence[Candle]) -> list[Candle]:
    """*candles* as far as the forecast is about: to its last answer, or to now."""
    as_of = forecast.result.as_of
    outcomes = forecast.outcomes
    if not any(outcomes):
        # Shares the picture with one that has its answer; its own stays as it was.
        return [candle for candle in candles if as_of is None or candle.open_time < as_of]
    is_open = any(
        outcome is None and line.target is not None
        for line, outcome in zip(forecast.result.lines, outcomes, strict=True)
    )
    if is_open:
        return list(candles)
    last_answer = max(outcome.settled_at for outcome in outcomes if outcome is not None)
    return [candle for candle in candles if candle.open_time < last_answer]


__all__ = ["BROADCAST_AUDIENCE", "PRIVATE_AUDIENCE", "ForecastReview"]
