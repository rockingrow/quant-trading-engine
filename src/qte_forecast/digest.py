"""One message per close, not one per symbol.

Eight symbols close the same H4 bar within a second of each other. Their results
are held for a short window and handed over together.

Groups are delivered one at a time, in the order they began. Two closes of one
series can arrive together after an outage, and whoever receives them records the
last one it was given as the newest.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime

from qte_shared.forecasts import ForecastResult
from qte_shared.logging_setup import get_logger

log = get_logger(__name__)


@dataclass(frozen=True, slots=True)
class DigestKey:
    """What groups results: one model's one occurrence on one timeframe."""

    model_name: str
    timeframe: str
    occurrence: datetime


DigestDelivery = Callable[[DigestKey, list[ForecastResult]], Awaitable[None]]


class ForecastDigest:
    """Collects results per :class:`DigestKey` and delivers each group once."""

    def __init__(self, deliver: DigestDelivery, *, group_seconds: float) -> None:
        self._deliver = deliver
        self._group_seconds = group_seconds
        self._groups: dict[DigestKey, list[ForecastResult]] = {}
        self._deliveries: set[asyncio.Task[None]] = set()
        self._closing = asyncio.Event()
        #: Held for one delivery. ``asyncio.Lock`` is first come, first served.
        self._turn = asyncio.Lock()

    def add(self, key: DigestKey, result: ForecastResult) -> None:
        """Queue *result*; the first of a group starts its clock."""
        group = self._groups.setdefault(key, [])
        group.append(result)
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
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._closing.wait(), self._group_seconds)
        results = sorted(self._groups.pop(key), key=lambda result: result.symbol)
        async with self._turn:
            try:
                await self._deliver(key, results)
            except Exception:
                log.exception("Could not deliver the %s forecast", key.model_name)


__all__ = ["DigestKey", "ForecastDigest"]
