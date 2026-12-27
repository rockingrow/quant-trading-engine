"""Gives a long-running service a new NATS client when nats-py closes its own.

nats-py reconnects by itself after a dropped socket, a stale connection or an
expired login. Any other ``-ERR`` on an established connection — an authorization
violation while a login is being changed, a connection limit, a payload over the
limit — closes the client **for good**: its subscriptions are discarded, every
publish fails, and nothing says so again. A service that does not look lives on
without NATS.

:class:`ConnectionKeeper` looks. It is one task per connection that opens a
replacement, with a growing delay, until it succeeds or the owner closes the bus.
It recovers in place rather than ending the process: a restart would dial with
the same credentials, so while they are refused it only adds a crash loop, and
the runner would lose the candle path through Redis that still works without NATS.

It knows nothing about NATS beyond two callables, which is what keeps the
recovery in one unit: :class:`~qte_shared.bus.nats_bus.NatsBus` says whether the
client is lost and how to open the next one.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import random
import time
from collections.abc import Awaitable, Callable

from qte_shared.logging_setup import get_logger

log = get_logger(__name__)

#: Between two looks at a connection that has not reported anything. The closed
#: callback normally wakes the keeper at once, but nats-py has a path that
#: closes without calling it.
CHECK_SECONDS = 5.0
FIRST_DELAY_SECONDS = 1.0
LONGEST_DELAY_SECONDS = 30.0
#: A replacement that lived this long was a recovery; one that closed sooner
#: continues the delay it was opened under, so a server that accepts and then
#: refuses is not dialled in a tight loop.
STABLE_SECONDS = 60.0
#: How often an outage that goes on is reported at ERROR again.
REMINDER_SECONDS = 300.0


class ConnectionKeeper:
    """Watches one connection and replaces it once it is closed for good."""

    def __init__(
        self,
        name: str,
        lost_reason: Callable[[], str | None],
        reopen: Callable[[], Awaitable[None]],
    ) -> None:
        self._name = name
        #: Why the client is closed for good, or ``None`` while it is not.
        self._lost_reason = lost_reason
        self._reopen = reopen
        self._woken = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._attempts = 0
        self._opened_at = 0.0
        #: True while no usable client exists, so the owner can log the errors
        #: of a refused attempt as part of this outage rather than as new ones.
        self.recovering = False

    def start(self) -> None:
        if self._task is None:
            self._opened_at = time.monotonic()
            self._task = asyncio.create_task(self._watch(), name=f"nats-keeper-{self._name}")

    def wake(self) -> None:
        """Look now instead of at the next interval."""
        self._woken.set()

    async def stop(self) -> None:
        task, self._task = self._task, None
        self.recovering = False
        if task is None:
            return
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    async def _watch(self) -> None:
        while True:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._woken.wait(), CHECK_SECONDS)
            self._woken.clear()
            # Asked rather than assumed: the callback of a client that was
            # already replaced may arrive after its replacement opened.
            reason = self._lost_reason()
            if reason is not None:
                await self._recover(reason)

    async def _recover(self, reason: str) -> None:
        self.recovering = True
        lost_at = reported_at = time.monotonic()
        if lost_at - self._opened_at >= STABLE_SECONDS:
            self._attempts = 0
        log.error(
            "NATS closed the connection for good name=%s (%s) — opening a new one",
            self._name,
            reason,
        )
        while True:
            await asyncio.sleep(self._delay())
            self._attempts += 1
            try:
                await self._reopen()
            except Exception as failure:  # noqa: BLE001 - every failure is retried until stop()
                current = time.monotonic()
                overdue = current - reported_at >= REMINDER_SECONDS
                if overdue:
                    reported_at = current
                log.log(
                    logging.ERROR if overdue else logging.WARNING,
                    "NATS is still not connected name=%s after %.0fs: %r",
                    self._name,
                    current - lost_at,
                    failure,
                )
                continue
            self._opened_at = time.monotonic()
            self.recovering = False
            log.info(
                "NATS connection replaced name=%s after %.1fs",
                self._name,
                self._opened_at - lost_at,
            )
            return

    def _delay(self) -> float:
        ceiling = min(LONGEST_DELAY_SECONDS, FIRST_DELAY_SECONDS * 2.0 ** min(self._attempts, 10))
        # Spread out, so the services of one stack do not all dial at once.
        return ceiling * (0.5 + random.random() / 2)


__all__ = ["ConnectionKeeper"]
