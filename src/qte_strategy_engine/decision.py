"""From a market event to the intents a strategy asked for.

The live counterpart of the loop in :mod:`qte_backtest.replay`, and the two must
decide the same things on the same bars. The order here is part of that: the bar
joins the window and is recorded, resting orders fill, and only then is the
strategy asked. What it answers passes the calendar gate and goes to
:meth:`RunnerHooks.emit`.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import UTC, datetime
from zoneinfo import ZoneInfo

from nats.aio.msg import Msg

from qte_shared.logging_setup import get_logger
from qte_shared.models import Candle, CandleClosedEvent, TickEvent
from qte_shared.strategies.strategy_base import (
    EndedCycle,
    StrategyContext,
    as_intents,
    candles_to_frame,
    held_cycles,
)
from qte_shared.strategies.strategy_settings import gate_entries
from qte_shared.timeframes import CLOCK_TOLERANCE, bucket_close, normalize_timeframe
from qte_strategy_engine.admission import AdmissionGate
from qte_strategy_engine.bracket_watch import BracketWatch
from qte_strategy_engine.delivery import DeliveryPipeline
from qte_strategy_engine.history_sync import HistorySync
from qte_strategy_engine.runner_context import SERVICE_NAME, RunnerContext, RunnerHooks
from qte_strategy_engine.slot import StrategySlot
from qte_strategy_engine.weekend_sweep import WeekendSweep

log = get_logger(__name__)


class DecisionPath:
    """Feeds closed bars and ticks to the slots they belong to."""

    def __init__(
        self,
        context: RunnerContext,
        hooks: RunnerHooks,
        *,
        delivery: DeliveryPipeline,
        history: HistorySync,
        bracket_watch: BracketWatch,
        admission: AdmissionGate,
        weekend: WeekendSweep,
        market_zone: ZoneInfo,
    ) -> None:
        self._context = context
        self._hooks = hooks
        self.delivery = delivery
        self.history = history
        self.bracket_watch = bracket_watch
        self.admission = admission
        self.weekend = weekend
        self._market_zone = market_zone
        #: The slots each candle subject feeds, by ``(symbol, timeframe)``.
        self.by_subject: dict[tuple[str, str], list[StrategySlot]] = defaultdict(list)

    async def on_candle_message(self, msg: Msg) -> None:
        event = CandleClosedEvent.model_validate_json(msg.data)
        if (event.symbol, event.timeframe) != (event.candle.symbol, event.candle.timeframe):
            raise ValueError("Candle envelope does not match its market data")
        slots = self.by_subject.get((event.symbol, normalize_timeframe(event.timeframe)), [])
        for slot in slots:
            await self.feed_candle(slot, event.candle)

    async def feed_candle(self, slot: StrategySlot, candle: Candle) -> None:
        if not self._context.scope.accepts(candle.origin):
            log.warning("Ignored candle with missing or foreign provenance")
            return
        async with slot.lock:
            if slot.buffer and candle.open_time <= slot.buffer[-1].open_time:
                return
            await self.history.sync_history(slot, before_open=candle.open_time)
            await self.history.feed_if_current(slot, candle)

    async def feed_candle_serialized(self, slot: StrategySlot, candle: Candle) -> None:
        if not self._context.scope.accepts(candle.origin):
            return
        await self._hooks.check_ownership()
        if slot.buffer and candle.open_time <= slot.buffer[-1].open_time:
            # A redelivery or a duplicate close. Acting on it twice would open a
            # second position on a signal the strategy already made once.
            log.debug(
                "Ignoring non-advancing candle %s %s at %s",
                slot.strategy.name,
                slot.symbol,
                candle.open_time,
            )
            return
        slot.buffer.append(candle)
        # Recorded before the strategy runs, not after it: a crash in between
        # costs this one decision, where recording afterwards would let the next
        # start's catch-up decide the same bar a second time.
        await self.history.record_decided(slot, candle)
        # Before the warm-up, the bar gate and the paused-delivery checks: the
        # broker fills its resting orders whatever this runner is doing, and the
        # strategy must be asked with a filled cycle already gone.
        await self.bracket_watch.apply_bar(slot, candle)

        if not slot.is_warm:
            log.debug(
                "Still warming %s/%s: %d/%d",
                slot.strategy.name,
                slot.symbol,
                len(slot.buffer),
                slot.warmup,
            )
            return

        # After the window was stored and the bar recorded, before the strategy
        # is consulted: a paused pair keeps a window it can trade on the moment
        # it is allowed again. See :mod:`qte_strategy_engine.bar_gate`.
        if await self.admission.bar_is_gated(slot):
            return

        if slot.key in self.delivery.uncertain_pairs or await self._hooks.live_delivery_paused():
            return

        context = self.strategy_context(slot, candle.open_time)
        if not slot.started:
            # Read here and not with the cycles: the catch-up books bracket
            # fills after those are restored, and they are exits too.
            context.recent_exits = await self.recent_exits(slot)
            slot.strategy.on_start(context)
            slot.started = True

        frame = candles_to_frame(list(slot.buffer))
        try:
            result = slot.strategy.on_candle_closed(frame, context)
        except Exception:
            # A crashing plugin must not take the runner down with it — the
            # other strategies are still trading.
            log.exception(
                "Strategy %s raised on %s %s", slot.strategy.name, slot.symbol, candle.open_time
            )
            await self._context.events.record_event(
                service=SERVICE_NAME,
                event="strategy_error",
                level="ERROR",
                payload={"strategy": slot.strategy.name, "symbol": slot.symbol},
            )
            return

        # When the decision was made, and so what the payload carries. A bar is
        # keyed by the time it *opened*, so stamping that put a signal on the
        # wire already one whole timeframe old — and the broker's replay to a
        # reconnecting worker drops anything older than its retry window (60s
        # by default), which meant a missed M15 signal could never be caught
        # up. The tick path already stamps the tick's own time; this is the
        # bar path catching up with it.
        #
        # `context.now` deliberately stays the bar's open time: the frame is
        # indexed on open times and the weekend gate below is calibrated
        # against them in both drivers, so moving it would shift every
        # strategy's calendar and change backtest results.
        decided_at = bucket_close(candle.open_time, slot.timeframe)

        # The market this pair trades shuts before the next bar the strategy
        # could manage a position on, so its entries are dropped here rather
        # than in the strategy: the gate belongs to the calendar, and without
        # it the FLAT below and the next entry would take turns every bar until
        # the close. The replay calls the same function.
        entry_gate = gate_entries(
            as_intents(result), slot.weekend_flat, context.now, self._market_zone
        )
        for blocked in entry_gate.blocked:
            log.info(
                "Blocked %s for %s %s at %s: inside the weekend-flat window %s (%s)",
                blocked.action.value,
                slot.strategy.name,
                slot.symbol,
                context.now,
                slot.weekend_flat.describe(),
                self._market_zone.key,
            )
        for intent in entry_gate.allowed:
            await self._hooks.emit(slot, intent, candle.close, decided_at)

        if entry_gate.market_is_shut:
            # After the strategy's own exits, not before them: a bar that hit
            # the stop stopped out, and the flat is what is left over.
            await self.weekend.flatten(slot, candle.close, decided_at)

    @staticmethod
    def strategy_context(slot: StrategySlot, moment: datetime) -> StrategyContext:
        """What the strategy is told on one decision: the pair, the clock and its cycles."""
        positions = slot.factory.positions_for(slot.symbol)
        open_uxids = tuple(position.signal_uxid for position in positions)
        return StrategyContext(
            symbol=slot.symbol,
            timeframe=slot.timeframe,
            now=moment,
            mode="live",
            params=slot.strategy.params,
            open_uxid=open_uxids[-1] if open_uxids else None,
            open_uxids=open_uxids,
            open_positions=held_cycles(positions),
        )

    async def recent_exits(self, slot: StrategySlot) -> tuple[EndedCycle, ...]:
        """The pair's cycles that ended inside the window it is about to be shown.

        An unreadable table costs the strategy its memory of them — a cooldown
        may be missing — and is reported; it must not cost it the decision, which
        may be an exit.
        """
        try:
            return tuple(
                await self._context.signals.recent_exits(
                    slot.strategy.name, slot.symbol, since=slot.buffer[0].open_time
                )
            )
        except Exception:
            log.exception(
                "Could not read the recent exits of %s %s: it starts without the cooldown "
                "and losing streak they would have left",
                slot.strategy.name,
                slot.symbol,
            )
            return ()

    async def on_tick_message(self, msg: Msg) -> None:
        event = TickEvent.model_validate_json(msg.data)
        if event.symbol != event.tick.symbol or not self._context.scope.accepts(event.tick.origin):
            log.warning("Ignored tick with missing or foreign provenance")
            return
        if event.tick.ts.tzinfo is None or (
            not event.tick.origin.synthetic and event.tick.ts > datetime.now(UTC) + CLOCK_TOLERANCE
        ):
            return
        price = event.tick.price
        for slot in self._context.slots:
            if (
                slot.symbol != event.symbol
                or not slot.started
                or slot.key in self.delivery.uncertain_pairs
            ):
                continue
            if self._context.bar_gate.blocks(symbol=slot.symbol, strategy=slot.strategy.name):
                # `/prevent` pauses the pair, not only its closed bars: a
                # tick-driven strategy must not go on trading behind it. The
                # gate held in memory is read, refreshed on every bar and on
                # the control broadcast — a Redis GET per tick would cost more
                # than everything else this handler does.
                continue
            async with slot.lock:
                await self._hooks.check_ownership()
                if await self._hooks.live_delivery_paused():
                    continue
                context = self.strategy_context(slot, event.tick.ts)
                try:
                    result = slot.strategy.on_tick(price, context)
                except Exception:
                    log.exception(
                        "Strategy %s raised on tick for %s", slot.strategy.name, slot.symbol
                    )
                    continue
                # The same calendar gate the candle path applies. A tick-driven
                # entry into a market that is shutting is the same mistake, and
                # exits still pass so a position can always be got out of.
                entry_gate = gate_entries(
                    as_intents(result), slot.weekend_flat, event.tick.ts, self._market_zone
                )
                for blocked in entry_gate.blocked:
                    log.info(
                        "Blocked tick %s for %s %s: inside the weekend-flat window %s",
                        blocked.action.value,
                        slot.strategy.name,
                        slot.symbol,
                        slot.weekend_flat.describe(),
                    )
                for intent in entry_gate.allowed:
                    await self._hooks.emit(slot, intent, price, event.tick.ts)
