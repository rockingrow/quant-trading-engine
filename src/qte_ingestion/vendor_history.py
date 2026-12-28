"""Asks a vendor in another process for the history the windows are missing.

Which series are owed, whether the vendor answers, and when to ask again. The
ingestion service starts without the vendor and keeps the task that runs
:meth:`VendorHistory.run_history_loop`; see the service's docstring for why
nothing is asked on a timer while the vendor is offline.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

from qte_ingestion.backfill import HistoryBackfiller
from qte_ingestion.context import IngestionContext
from qte_ingestion.settings import ingestion_settings
from qte_shared.interfaces.market_data import HistoryNotServed, HistoryOffline
from qte_shared.logging_setup import get_logger
from qte_shared.market_data_plan import SymbolFeed
from qte_shared.models import Candle
from qte_shared.symbols import SymbolSpec
from qte_shared.timeframes import timeframe_seconds

log = get_logger(__name__)


class VendorHistory:
    """The history owed to the windows, and the requests that pay it."""

    def __init__(
        self,
        context: IngestionContext,
        *,
        subscriptions_of: Callable[[str], list[SymbolFeed]],
    ) -> None:
        self._context = context
        self._subscriptions_of = subscriptions_of
        self.reset()

    def reset(self) -> None:
        """Forget what an earlier start owed and learned."""
        #: The backfiller that warms each provider's series.
        self.backfillers: dict[str, HistoryBackfiller] = {}
        #: Series whose history has been asked for and not answered yet.
        self.owed: dict[tuple[str, str], SymbolSpec] = {}
        self.wake = asyncio.Event()
        #: True from a request that found no vendor to the vendor's next
        #: announcement: while it is set nothing is asked on a timer.
        self.offline = False
        #: When each series last had a gap topped up inline.
        self.gap_asked_at: dict[tuple[str, str], datetime] = {}

    def backfiller_for(self, symbol: str) -> HistoryBackfiller | None:
        """The backfiller that can re-ask *symbol*'s history, if any can."""
        backfillers = getattr(self, "backfillers", None)
        if not backfillers:
            return None
        provider_name = self._context.symbol_providers.get(symbol)
        if not provider_name and len(backfillers) == 1:
            provider_name = next(iter(backfillers))
        backfiller = backfillers.get(provider_name or "")
        return backfiller if backfiller is not None and backfiller.retryable else None

    def _spec_for(self, symbol: str) -> SymbolSpec | None:
        return next(
            (feed.spec for feed in self._context.subscriptions if feed.symbol == symbol), None
        )

    async def watch_vendor(self, provider_name: str, backfiller: HistoryBackfiller) -> None:
        """Have *provider_name*'s vendor wake the history loop when it connects."""

        async def vendor_online() -> None:
            await self.handle_vendor_online(provider_name)

        try:
            watching = await backfiller.watch_online(vendor_online)
        except Exception as failure:  # noqa: BLE001 - logged; windows are checked again later
            log.warning(
                "Cannot listen for %r announcing itself (%s) — its windows are checked "
                "again only when a live bar arrives, or by the probe if one is configured",
                provider_name,
                failure,
            )
            return
        if watching:
            log.info("Listening for %r to announce that it is connected", provider_name)

    async def handle_vendor_online(self, provider_name: str) -> None:
        """The vendor says it is connected: check every one of its windows.

        Every planned series is queued, not only the ones owed from boot. The
        vendor may have been down across closes it will never publish, and the
        check itself is one Redis read per series: a window that is full and
        current is left alone without a request being sent.
        """
        self.offline = False
        queued = []
        for feed in self._subscriptions_of(provider_name):
            for timeframe in feed.timeframes:
                self.owed[(feed.symbol, timeframe)] = feed.spec
                queued.append(f"{feed.symbol} {timeframe}")
        log.info(
            "%r is connected — checking Redis for %s and requesting the windows that are short",
            provider_name,
            ", ".join(queued) or "nothing planned",
        )
        self.wake.set()

    async def warm_series(
        self, spec: SymbolSpec, timeframe: str, *, before: datetime | None = None
    ) -> bool:
        """Check one series against Redis and ask for it if short.

        True when there is nothing left to ask. That covers a final refusal as
        well as an answer: a symbol the vendor does not carry is settled, and
        asking again would only repeat the log.
        """
        series = (spec.symbol, timeframe)
        backfiller = self.backfiller_for(spec.symbol)
        if backfiller is None:
            self.owed.pop(series, None)
            return True
        try:
            await backfiller.backfill_series(spec, timeframe, before=before)
        except asyncio.CancelledError:
            raise
        except HistoryOffline as silence:
            self.offline = True
            log.warning(
                "History for %s %s cannot be asked for: %s. Waiting for the vendor to "
                "announce itself.",
                spec.symbol,
                timeframe,
                silence,
            )
            return False
        except HistoryNotServed as refusal:
            log.warning(
                "No history for %s %s: %s. Its window fills from live closes only.",
                spec.symbol,
                timeframe,
                refusal,
            )
        except Exception as failure:  # noqa: BLE001 - logged; one series must not stop the others
            log.warning(
                "History for %s %s is still not available: %s", spec.symbol, timeframe, failure
            )
            return False
        self.owed.pop(series, None)
        return True

    async def run_history_loop(self) -> None:
        """Check and request every series that is owed its history.

        Three waits, for three situations. Nothing owed: sleep until something
        is. The vendor not connected: sleep until it announces itself, with no
        timer (``history_offline_probe_interval`` adds one for a vendor that
        cannot announce). The vendor connected but not ready (a terminal still
        logging in): ask again shortly, backing off.

        The merge each request ends in is checked against the staging
        watermark, so it is safe beside the live path.
        """
        delay = ingestion_settings.history_retry_interval
        while True:
            if not self.owed:
                self.wake.clear()
                await self.wake.wait()
                delay = ingestion_settings.history_retry_interval
            elif self.offline:
                self.wake.clear()
                probe = ingestion_settings.history_offline_probe_interval
                try:
                    await asyncio.wait_for(self.wake.wait(), timeout=probe or None)
                except TimeoutError:
                    log.info("Probing for the history vendor (no announcement heard)")
                delay = ingestion_settings.history_retry_interval
            elif self.wake.is_set():
                # Woken on purpose — an announcement, a gap: act now.
                self.wake.clear()
            else:
                await asyncio.sleep(delay)
                delay = min(delay * 2, ingestion_settings.history_retry_max_interval)
            for (_, timeframe), spec in list(self.owed.items()):
                settled = await self.warm_series(spec, timeframe)
                if self.offline:
                    # Nobody to ask: the rest would hear the same silence.
                    break
                if settled:
                    log.info(
                        "History for %s %s settled; %d series still owed",
                        spec.symbol,
                        timeframe,
                        len(self.owed),
                    )

    async def fill_gap_before(self, candle: Candle) -> None:
        """Fetch the bars a live close does not follow, before it is staged.

        The ingester publishes nothing it found already closed when it started,
        so after it has been down the next bar arrives with the closes in
        between missing — and nothing else would ever fetch them. Asked for
        here, ahead of staging, the runner reads a whole window when this
        bar's event reaches it. Only bars older than *candle* are merged: the
        merge raises the staging watermark to its newest bar, and one that
        included *candle* would have it dropped as its own duplicate.

        A market's session break looks the same and costs one request, which
        comes back with nothing new. A failure never holds the bar back: it is
        staged as it is and the series is left with the retry loop.
        """
        backfiller = self.backfiller_for(candle.symbol)
        if backfiller is None:
            return
        newest = await self._context.state.get_candles(candle.symbol, candle.timeframe, count=1)
        step = timedelta(seconds=timeframe_seconds(candle.timeframe))
        if newest and candle.open_time - newest[-1].open_time <= step:
            # The next bucket, or one already held: nothing is missing.
            return
        series = (candle.symbol, candle.timeframe)
        moment = datetime.now(UTC)
        asked_at = self.gap_asked_at.get(series)
        cooldown = ingestion_settings.history_gap_cooldown
        if asked_at is not None and (moment - asked_at).total_seconds() < cooldown:
            return
        self.gap_asked_at[series] = moment
        spec = self._spec_for(candle.symbol)
        if spec is None:
            return
        log.info(
            "%s %s bar open_time=%s does not follow the newest stored bar (%s) — asking for "
            "the bars in between before it is staged",
            candle.symbol,
            candle.timeframe,
            candle.open_time.isoformat(),
            newest[-1].open_time.isoformat() if newest else "none held",
        )
        if not await self.warm_series(spec, candle.timeframe, before=candle.open_time):
            self.owed[series] = spec
            if not self.offline:
                self.wake.set()
