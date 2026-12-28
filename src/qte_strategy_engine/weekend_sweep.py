"""Closes what is open on a pair whose market is shutting.

The bar path asks :meth:`WeekendSweep.flatten` as the backtest replay does; the
loop here covers the moments no bar arrives for. Both send an ordinary ``FLAT``
through :meth:`RunnerHooks.flatten_cycle`.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from zoneinfo import ZoneInfo

from qte_shared.logging_setup import get_logger
from qte_strategy_engine.delivery import DeliveryPipeline
from qte_strategy_engine.runner_context import RunnerContext, RunnerHooks
from qte_strategy_engine.settings import RunnerSettings
from qte_strategy_engine.slot import StrategySlot
from qte_strategy_engine.wider_levels import WiderLevelWatch

log = get_logger(__name__)


class WeekendSweep:
    """The runner's own weekend flat, on a bar and between bars."""

    def __init__(
        self,
        context: RunnerContext,
        hooks: RunnerHooks,
        delivery: DeliveryPipeline,
        wider_levels: WiderLevelWatch,
        *,
        settings_for_runner: RunnerSettings,
        market_zone: ZoneInfo,
    ) -> None:
        self._context = context
        self._hooks = hooks
        self.delivery = delivery
        self._wider_levels = wider_levels
        self._settings = settings_for_runner
        self._market_zone = market_zone

    async def flatten(self, slot: StrategySlot, price: float, moment: datetime) -> None:
        """Close whatever is open on *slot*, because its market is shutting.

        Then what only a worker on a wider risk level may still hold: the book closed
        it, but the gap is that worker's too.
        """
        for uxid in slot.factory.open_cycles(slot.symbol):
            log.warning(
                "Weekend flat: closing %s on %s uxid=%s at %s — window %s (%s)",
                slot.strategy.name,
                slot.symbol,
                uxid,
                moment,
                slot.weekend_flat.describe(),
                self._market_zone.key,
            )
            await self._hooks.flatten_cycle(slot, uxid, price, moment, reason="WEEKEND_FLAT")
        await self._wider_levels.flatten(slot, moment)

    async def run_sweep_loop(self) -> None:
        """Flatten a shut market even when no candle closes to prompt it.

        The bar-driven path in :meth:`StrategyRunner.feed_candle_serialized` is the one the
        backtest also takes, so the two drivers decide alike on every bar. It is
        not enough on its own: a feed that stalls at 16:50 on a Friday delivers
        no further close, and the position rides through the weekend. This loop
        covers exactly the moments a backtest has no bar for, which is why it
        can exist without the replay drifting from the runner.

        ``QTE_RUNNER__WEEKEND_FLAT_SWEEP_INTERVAL=0`` turns it off and leaves
        only the bar-driven path.
        """
        while not self._context.stopping.is_set():
            await asyncio.sleep(self._settings.weekend_flat_sweep_interval)
            for strategy_slot in self._context.slots:
                if not strategy_slot.weekend_flat.enabled or not strategy_slot.buffer:
                    continue
                try:
                    async with strategy_slot.lock:
                        await self.sweep_one_slot(strategy_slot)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    # One pair whose ownership check or delivery failed must not
                    # stop the sweep reaching the others; the next interval
                    # retries it, and the window is open for hours.
                    log.exception(
                        "Weekend-flat sweep failed for %s %s; retrying at the next interval",
                        strategy_slot.strategy.name,
                        strategy_slot.symbol,
                    )

    async def sweep_one_slot(self, strategy_slot: StrategySlot) -> None:
        """One slot's share of :meth:`run_sweep_loop`, under its lock.

        The moment tested is the wall clock and not a bar time: the whole point
        is that no bar arrived. The price on the intent is the last close this
        pair saw, which is the only price the runner has when the feed is the
        thing that stopped — a ``FLAT`` carries no size or level to the broker,
        so it is the audit trail that reads it rather than the fill.
        """
        moment = datetime.now(UTC)
        if not strategy_slot.weekend_flat.covers(moment, self._market_zone):
            return
        if strategy_slot.key in self.delivery.uncertain_pairs:
            return
        await self._hooks.check_ownership()
        if await self._hooks.live_delivery_paused():
            return
        await self.flatten(strategy_slot, strategy_slot.buffer[-1].close, moment)
