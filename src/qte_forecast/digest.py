"""What one Telegram message holds.

A model that watches every close speaks when it finds something, on one symbol and one
timeframe: that is a message of its own, sent at once. A daily or weekly model speaks about all
of its symbols and timeframes at the same moment. Their bars close within a second of
each other, so the results are held for a short window and handed over together.

Messages are delivered one at a time, in the order they began. Two closes of one
series can arrive together after an outage, and whoever receives them records the
last one it was given as the newest.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime

from qte_forecast.forecast_plan import ForecastSeries
from qte_forecast.model_runner import ModelAnswer
from qte_shared.logging_setup import get_logger

log = get_logger(__name__)


@dataclass(frozen=True, slots=True)
class DigestKey:
    """What one message is about: one occurrence of one model's schedule."""

    model_name: str
    occurrence: datetime
    #: The one series it is about, or ``None`` to wait for all the others.
    series: ForecastSeries | None = None


DigestDelivery = Callable[[DigestKey, list[ModelAnswer]], Awaitable[None]]


class ForecastDigest:
    """Collects answers per :class:`DigestKey` and delivers each group once."""

    def __init__(self, deliver: DigestDelivery, *, group_seconds: float) -> None:
        self._deliver = deliver
        self._group_seconds = group_seconds
        self._groups: dict[DigestKey, list[ModelAnswer]] = {}
        self._deliveries: set[asyncio.Task[None]] = set()
        self._closing = asyncio.Event()
        #: Held for one delivery. ``asyncio.Lock`` is first come, first served.
        self._turn = asyncio.Lock()

    def add(self, key: DigestKey, answer: ModelAnswer) -> None:
        """Queue *answer*; the first of a group starts its clock."""
        group = self._groups.setdefault(key, [])
        group.append(answer)
        if len(group) == 1:
            delivery = asyncio.create_task(
                self._deliver_group(key), name=f"forecast-digest-{key.model_name}"
            )
            self._deliveries.add(delivery)
            delivery.add_done_callback(self._deliveries.discard)

    async def close(self) -> None:
        """Deliver what is still waiting now, and let a delivery under way finish."""
        self._closing.set()
        await asyncio.gather(*self._deliveries)

    async def _deliver_group(self, key: DigestKey) -> None:
        if key.series is None:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._closing.wait(), self._group_seconds)
        answers = self._groups.pop(key)
        async with self._turn:
            try:
                await self._deliver(key, answers)
            except Exception:
                log.exception("Could not deliver the %s forecast", key.model_name)


__all__ = ["DigestKey", "ForecastDigest"]
