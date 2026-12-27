"""The window an older MT5 ingester replays instead of answering a request.

Those bars are history, not events: held until their batch is whole, then merged
into the stored window in one transaction, and never staged, published or decided
on. See the ingestion service's docstring for why.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from datetime import UTC, datetime

from qte_ingestion.context import IngestionContext
from qte_shared.config import settings
from qte_shared.interfaces.market_data import WarmupBatch
from qte_shared.logging_setup import get_logger
from qte_shared.models import Candle
from qte_shared.state_scope import MarketDataOrigin, stamp_market_data
from qte_shared.timeframes import CLOCK_TOLERANCE, bucket_close

log = get_logger(__name__)


class WarmupBatches:
    """Replayed bars, buffered per series until the batch is whole."""

    def __init__(
        self,
        context: IngestionContext,
        *,
        origin_for: Callable[[str], MarketDataOrigin],
        processing_guard: Callable[[], asyncio.Lock],
    ) -> None:
        self._context = context
        self._origin_for = origin_for
        self._processing_guard = processing_guard
        #: Replayed warm-up bars per (symbol, timeframe), keyed by open time so
        #: a redelivered bar collapses, held until the batch is whole.
        self.batches: dict[tuple[str, str], dict[datetime, Candle]] = {}

    async def handle_warmup_bar(self, candle: Candle, batch: WarmupBatch) -> None:
        """Buffer a replayed bar, merging the window once its batch is whole.

        The batch is held in memory rather than written bar by bar because a
        merge rewrites the whole stored window: a 150-bar batch applied one bar
        at a time would rewrite it 150 times. A crash mid-batch therefore loses
        the partial batch, which is the right trade — a warm-up batch is
        re-sendable, and nothing has been published from it.

        Nothing here goes through the service's candle emission
        (:meth:`~qte_ingestion.service.IngestionService._emit_candles`). A replayed
        bar is not a close: no partial-bar repair, no outbox, no NATS event, no
        decision.
        """
        closes_at = bucket_close(candle.open_time, candle.timeframe)
        if closes_at > datetime.now(UTC) + CLOCK_TOLERANCE:
            log.warning(
                "Dropping %s %s warm-up bar open_time=%s: its bucket ends at %s, after now. "
                "Check the vendor's clock (MT5_SERVER_TIMEZONE on the ingester).",
                candle.symbol,
                candle.timeframe,
                candle.open_time.isoformat(),
                closes_at.isoformat(),
            )
            return
        candle = stamp_market_data(candle, self._origin_for(candle.symbol))
        series = (candle.symbol, candle.timeframe)
        async with self._processing_guard():
            opens_batch = series not in self.batches
            buffered = self.batches.setdefault(series, {})
            buffered[candle.open_time] = candle
            if opens_batch:
                log.info(
                    "Warm-up batch opened %s %s: first bar is %d/%d, open_time=%s; Redis "
                    "holds %d bar(s) now. Buffering in memory until bar %d/%d arrives",
                    candle.symbol,
                    candle.timeframe,
                    batch.index,
                    batch.total,
                    candle.open_time.isoformat(),
                    await self._context.state.count_candles(candle.symbol, candle.timeframe),
                    batch.total,
                    batch.total,
                )
            if len(buffered) == 1 and batch.total > settings.redis.candle_history:
                # Not an error: the batch is simply larger than the window kept
                # for it, and the merge trims to the newest. Said once a batch.
                log.info(
                    "%s %s warm-up batch is %d bars but QTE_REDIS__CANDLE_HISTORY is %d; "
                    "the oldest will be trimmed",
                    candle.symbol,
                    candle.timeframe,
                    batch.total,
                    settings.redis.candle_history,
                )
            # The cap is a safety valve, not the normal path: an ingester that
            # never sends its last bar would otherwise buffer without bound.
            # Flushing at the window size loses nothing, since the merge trims
            # to it anyway.
            overflowing = len(buffered) >= settings.redis.candle_history
            if not batch.is_last and not overflowing:
                return
            if overflowing and not batch.is_last:
                log.warning(
                    "Flushing the %s %s warm-up batch at %d bars without its last bar "
                    "(expected %d) — the window size is the cap",
                    candle.symbol,
                    candle.timeframe,
                    len(buffered),
                    batch.total,
                )
            pending = self.batches.pop(series, {})
            ordered = sorted(pending)
            held_before = await self._context.state.count_candles(candle.symbol, candle.timeframe)
            log.log(
                logging.INFO if len(pending) >= batch.total else logging.WARNING,
                "Warm-up batch closed %s %s on bar %d/%d: %d of %d open time(s) buffered%s, span "
                "%s..%s. Merging into Redis by open time (window held %d)",
                candle.symbol,
                candle.timeframe,
                batch.index,
                batch.total,
                len(pending),
                batch.total,
                "" if len(pending) >= batch.total else " — FEWER THAN ANNOUNCED",
                ordered[0].isoformat(),
                ordered[-1].isoformat(),
                held_before,
            )
            held_after = await self._context.state.merge_history_candles(
                candle.symbol, candle.timeframe, [pending[moment] for moment in ordered]
            )
            if not held_after:
                # The merge gave up and said why; the window is as it was.
                return
            log.info(
                "Warm-up merge done %s %s: Redis window %d -> %d bar(s) (%+d new open "
                "times, %d overwritten in place)",
                candle.symbol,
                candle.timeframe,
                held_before,
                held_after,
                held_after - held_before,
                len(pending) - (held_after - held_before),
            )
