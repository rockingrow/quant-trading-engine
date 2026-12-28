"""What the operator asks ingestion for: status, warm-up, flush.

Request/reply over NATS, answered here because ingestion owns both halves of the
state these touch: the vendor request protocol and the staging watermark.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime

from qte_ingestion.context import SERVICE_NAME, IngestionContext
from qte_ingestion.vendor_history import VendorHistory
from qte_shared.bus import ControlRouter
from qte_shared.config import settings
from qte_shared.logging_setup import get_logger
from qte_shared.models import Candle
from qte_shared.symbols import SymbolSpec

log = get_logger(__name__)


class OperatorControl:
    """Answers the ingestion control subject."""

    def __init__(self, context: IngestionContext, vendor: VendorHistory) -> None:
        self._context = context
        self._vendor = vendor
        self._control = self._build_control_router()

    async def on_control_message(self, msg) -> None:
        """Answer the operator: what is feeding, warm this up, flush that.

        Request/reply over NATS, the same shape the runner answers on its own
        subject. These three actions have to be served *here* rather than by
        whoever asked, because ingestion owns both halves of the state they
        touch: the vendor request protocol, and the staging watermark that
        decides whether a replayed bar counts as a duplicate.
        """
        await self._control.dispatch(msg, reply_bus=self._context.bus)

    def _build_control_router(self) -> ControlRouter:
        router = ControlRouter(SERVICE_NAME)

        async def report_status(command: dict) -> dict:
            return await self._status_payload()

        async def warm_windows(command: dict) -> dict:
            return await self._warmup_on_request(command.get("symbols"))

        async def flush_windows(command: dict) -> dict:
            return await self._flush_on_request(command.get("symbols"))

        router.register("ping", report_status)
        router.register("status", report_status)
        router.register("warmup", warm_windows)
        router.register("flush", flush_windows)
        return router

    async def _status_payload(self) -> dict:
        """What is subscribed, and how full each series' window is in Redis."""
        series = []
        for feed in self._context.subscriptions:
            for timeframe in feed.timeframes:
                held = await self._context.state.count_candles(feed.symbol, timeframe)
                newest = await self._newest_bar(feed.symbol, timeframe)
                series.append(
                    {
                        "symbol": feed.symbol,
                        "timeframe": timeframe,
                        "provider": feed.provider or self._context.scope.provider,
                        "market": feed.market,
                        "bars": held,
                        # What a full window is: the same figure the
                        # backfiller fills to.
                        "target": settings.redis.candle_history,
                        "newest_bar": newest.open_time.isoformat() if newest else None,
                        "owed": (feed.symbol, timeframe) in self._vendor.owed,
                    }
                )
        return {
            "service": SERVICE_NAME,
            "namespace": self._context.scope.namespace,
            "providers": list(self._context.providers),
            "vendor_offline": self._vendor.offline,
            "series": series,
        }

    async def _newest_bar(self, symbol: str, timeframe: str) -> Candle | None:
        held = await self._context.state.get_candles(symbol, timeframe, count=1)
        return held[-1] if held else None

    def _requested_series(self, symbols) -> tuple[list[tuple[SymbolSpec, str]], list[str]]:
        """Resolve a symbol list against what is actually subscribed.

        ``None`` or an empty list means every subscribed series -- the ``all``
        the bot offers. A name nothing feeds is reported back rather than
        silently ignored: it is almost always a typo, and pretending to have
        warmed it would be worse than saying so.
        """
        wanted = {str(name).upper() for name in symbols} if symbols else None
        resolved: list[tuple[SymbolSpec, str]] = []
        for feed in self._context.subscriptions:
            if wanted is not None and feed.symbol.upper() not in wanted:
                continue
            for timeframe in feed.timeframes:
                resolved.append((feed.spec, timeframe))
        known = {feed.symbol.upper() for feed in self._context.subscriptions}
        unknown = sorted(wanted - known) if wanted else []
        return resolved, unknown

    async def _warmup_on_request(self, symbols) -> dict:
        """Ask the vendor for these windows again, now, and report what came back.

        Forced: an operator asking by hand wants the request to go out even
        when Redis looks full, because what they are usually checking is
        whether what it holds is right.
        """
        resolved, unknown = self._requested_series(symbols)
        warmed: list[dict] = []
        for spec, timeframe in resolved:
            backfiller = self._vendor.backfiller_for(spec.symbol)
            if backfiller is None:
                warmed.append(
                    {
                        "symbol": spec.symbol,
                        "timeframe": timeframe,
                        "error": "no history source is configured for this symbol",
                    }
                )
                continue
            before = await self._context.state.count_candles(spec.symbol, timeframe)
            try:
                await backfiller.backfill_series(spec, timeframe, force=True)
            except asyncio.CancelledError:
                raise
            except Exception as failure:  # noqa: BLE001 - logged; one series must not stop the others
                log.warning(
                    "Requested warm-up of %s %s failed: %s", spec.symbol, timeframe, failure
                )
                warmed.append(
                    {"symbol": spec.symbol, "timeframe": timeframe, "error": str(failure)}
                )
                continue
            after = await self._context.state.count_candles(spec.symbol, timeframe)
            self._vendor.owed.pop((spec.symbol, timeframe), None)
            warmed.append(
                {
                    "symbol": spec.symbol,
                    "timeframe": timeframe,
                    "bars_before": before,
                    "bars": after,
                }
            )
        return {"warmed": warmed, "unknown": unknown}

    async def _flush_on_request(self, symbols) -> dict:
        """Drop these windows from Redis, and forget what was built on them.

        Three things go together or none of them does: the stored bars, the
        staging watermark that `discard_candle_state` clears with them, and the
        resampler's in-flight bucket. A window flushed while its resampler
        still holds a half-built bar would publish that bar next, as a close
        with no history behind it; re-marking the join point drops it instead.
        """
        resolved, unknown = self._requested_series(symbols)
        flushed: list[dict] = []
        joined_at = datetime.now(UTC)
        for spec, timeframe in resolved:
            held = await self._context.state.count_candles(spec.symbol, timeframe)
            await self._context.state.discard_candle_state(spec.symbol, timeframe)
            self._vendor.owed[(spec.symbol, timeframe)] = spec
            self._vendor.gap_asked_at.pop((spec.symbol, timeframe), None)
            flushed.append({"symbol": spec.symbol, "timeframe": timeframe, "dropped": held})
        for spec, _ in resolved:
            resampler = self._context.resamplers.get(spec.symbol)
            if resampler is not None:
                resampler.mark_joined(joined_at)
        if flushed:
            log.warning(
                "Flushed %d window(s) on request: %s",
                len(flushed),
                ", ".join(f"{row['symbol']} {row['timeframe']}" for row in flushed),
            )
        return {"flushed": flushed, "unknown": unknown}
