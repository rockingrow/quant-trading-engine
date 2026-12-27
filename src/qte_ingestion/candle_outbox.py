"""Publishes the closes staged in Redis, and keeps them until NATS has them.

Staging is :class:`~qte_ingestion.service.IngestionService`'s job; this is the
other half of the outbox. It owns one consumer lock and the memory of an outage,
so a hold is reported without one line per drain.
"""

from __future__ import annotations

import asyncio

from nats.errors import Error as NatsError

from qte_ingestion.context import IngestionContext
from qte_ingestion.settings import ingestion_settings
from qte_shared.cache import StagedCandle
from qte_shared.logging_setup import get_logger
from qte_shared.models import Candle, CandleClosedEvent

log = get_logger(__name__)

#: Closes published per confirmation round trip when the outbox drains.
OUTBOX_BATCH_SIZE = 100

#: Drains between two reports of an outbox that is still holding its closes.
#: At the default one-second flush interval that is about a minute apart.
OUTBOX_HOLD_LOG_EVERY = 60


class CandleOutbox:
    """The publishing side of the candle outbox."""

    def __init__(self, context: IngestionContext) -> None:
        self._context = context
        self._outbox_lock = asyncio.Lock()
        #: True while the outbox is holding its closes back; with the two
        #: fields below it decides how often that is logged — see
        #: :meth:`_note_outbox_held`.
        self._outbox_waiting_for_nats = False
        #: Consecutive drains that have held, and why the last one did.
        self._outbox_holds = 0
        self._outbox_hold_reason: str | None = None

    async def drain(self) -> None:
        """Publish staged closes oldest-first, removing them only once NATS has them.

        "Has them" is the server's word, not the client's: nats-py buffers a
        publish while it reconnects and returns as if it had gone, so removing
        the rows on that return would lose them to a restart mid-outage — the
        exact case this outbox exists for. So the drain stops while there is no
        connection, publishes a batch, confirms the whole batch with one flush
        (a PING/PONG round trip), and only then removes it. A publish or a flush
        that fails or times out leaves the batch staged for the next interval,
        and :meth:`_note_outbox_held` reports the hold without repeating it on
        every flush.

        A crash between the confirmation and the removal replays the batch,
        which the runner rejects by candle open time. Deleting before publish
        and losing a strategy decision is never allowed.

        A head that can never be published — it does not decode, or it belongs
        to another state scope — is moved to the dead-letter list with an
        ERROR rather than left to block every candle behind it.
        """
        # Several live feeds call this method concurrently. Without a single
        # consumer lock, two callbacks can peek A, both publish A, then pop A
        # and B — silently acknowledging B without ever publishing it.
        async with self._outbox_lock:
            while True:
                staged_batch = await self._context.state.pending_candle_batch(OUTBOX_BATCH_SIZE)
                if not staged_batch:
                    self._note_outbox_drained()
                    return
                publishable = self._publishable_prefix(staged_batch)
                if not publishable:
                    oldest_entry = staged_batch[0].candle
                    await self._quarantine_outbox_head(
                        "it does not decode"
                        if oldest_entry is None
                        else f"{oldest_entry.symbol} {oldest_entry.timeframe} "
                        f"{oldest_entry.open_time.isoformat()} "
                        "belongs to another state scope"
                    )
                    continue
                # Both lists come from the same pairs, so what is published and
                # what is acknowledged cannot drift apart. Publishing fewer than
                # we acknowledge is how a staged close gets deleted unpublished,
                # and the staging watermark would never admit it again.
                acknowledged = [entry for entry, _ in publishable]
                candles = [candle for _, candle in publishable]
                if not await self._publish_confirmed(candles):
                    return
                if not await self._context.state.ack_pending_candles(acknowledged):
                    # The head is no longer what went out, so nothing was
                    # removed and the batch is published again next drain. On a
                    # healthy namespace this cannot happen: the ownership claim
                    # allows one ingestion, and staging only ever appends.
                    log.error(
                        "The candle outbox head changed under this drain, so %d published "
                        "close(s) were not acknowledged. Another writer is on namespace %s "
                        "— check for a second data-ingestion process.",
                        len(publishable),
                        self._context.scope.namespace,
                    )
                    return
                self._note_outbox_drained()
                for candle in candles:
                    log.info(
                        "Candle closed %s %s open_time=%s o=%s h=%s l=%s c=%s ticks=%d",
                        candle.symbol,
                        candle.timeframe,
                        candle.open_time.isoformat(),
                        candle.open,
                        candle.high,
                        candle.low,
                        candle.close,
                        candle.tick_count,
                    )

    def _publishable_prefix(
        self, staged_batch: list[StagedCandle]
    ) -> list[tuple[StagedCandle, Candle]]:
        """The leading run of *staged_batch* that can go out, up to the first that cannot.

        Each one paired with its decoded candle: the publish needs the candle
        and the acknowledgement needs the bytes it was stored as, and pairing
        them here is what stops the two lists from ever differing in length.
        """
        publishable: list[tuple[StagedCandle, Candle]] = []
        for entry in staged_batch:
            if entry.candle is None or not self._context.scope.accepts(entry.candle.origin):
                break
            publishable.append((entry, entry.candle))
        return publishable

    async def _publish_confirmed(self, candles: list[Candle]) -> bool:
        """Publish *candles* and wait for the server; ``False`` leaves them staged."""
        if not self._context.bus.is_connected:
            self._note_outbox_held("NATS is not connected")
            return False
        try:
            for candle in candles:
                await self._context.bus.publish(
                    self._context.subjects.candle_closed(candle.symbol, candle.timeframe),
                    CandleClosedEvent(
                        symbol=candle.symbol, timeframe=candle.timeframe, candle=candle
                    ).model_dump(mode="json"),
                )
            await self._context.bus.confirm_published(
                timeout=ingestion_settings.publish_confirm_timeout
            )
        except (ConnectionError, TimeoutError, NatsError) as failure:
            self._note_outbox_held(f"{type(failure).__name__}: {failure}")
            return False
        return True

    def _note_outbox_held(self, reason: str) -> None:
        """Report an outbox that is holding its closes back, and keep reporting it.

        Once per outage is not enough. A connection that answers but never
        confirms — a half-open socket, a server that accepts and stalls — makes
        every drain fail the same way, and a single line would leave an engine
        that is delivering no candles at all looking healthy for hours. So the
        first hold is logged, a hold for a *different* reason is logged, and a
        hold that simply persists is logged again every
        :data:`OUTBOX_HOLD_LOG_EVERY` drains.
        """
        self._outbox_holds = self._outbox_holds + 1 if self._outbox_waiting_for_nats else 1
        changed_reason = reason != self._outbox_hold_reason
        if changed_reason or self._outbox_holds % OUTBOX_HOLD_LOG_EVERY == 1:
            log.warning(
                "Staged candle closes stay in the outbox until NATS confirms them (%s); "
                "%d drain(s) held so far",
                reason,
                self._outbox_holds,
            )
        self._outbox_waiting_for_nats = True
        self._outbox_hold_reason = reason

    def _note_outbox_drained(self) -> None:
        """Forget a hold, so the next outage is reported from its first drain."""
        self._outbox_waiting_for_nats = False
        self._outbox_holds = 0
        self._outbox_hold_reason = None

    async def _quarantine_outbox_head(self, reason: str) -> None:
        """Move the outbox head aside so the candles behind it can go out."""
        log.error("Moved an unpublishable candle to the outbox dead-letter list: %s", reason)
        await self._context.state.quarantine_pending_candle()
