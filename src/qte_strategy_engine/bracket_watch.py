"""Book the broker's resting bracket fills from the runner's own bars.

Every entry carries its stop and targets to the broker, which rests them as
orders and fills them without QTE ever being told — QTE takes no execution
feedback (``docs/broker-contract.md``). Before this collaborator existed a cycle
left the live book only when QTE itself sent a close, so every cycle its bracket
closed stayed open in the factory, Redis, ``open_positions`` and Telegram
forever, while the replay — whose fill simulator closes the bracket — dropped
it. Live and backtest disagreed about what was open from the first fill on.

:class:`BracketWatch` closes that gap with the replay's own rule
(:mod:`qte_shared.strategies.brackets`), applied to every closed bar that joins a
slot's window, before the strategy decides on it:

* on a live or caught-up close, from :meth:`StrategyRunner.feed_candle_serialized`;
* on a missed close kept as history only, from :meth:`HistorySync.feed_if_current`;
* on start, over the bars Redis still holds since each restored cycle's entry
  (:meth:`BracketWatch.walk_restored`), so a fill while the runner was down is
  booked too.

What it does with a fill is **book it**: the factory, Redis and
Postgres through :meth:`DeliveryPipeline.track_cycle`, an ``engine_events`` row
``bracket_filled``, and the cycle's Telegram message. The notifier can send an
exit chart to the broker. No outbox row or closing signal is created.

A short's stop and targets are buys, filled at the ask, and the bars are bid.
A bar that carries its spread (:attr:`Candle.spread`, every MT5 bar once its
symbol has a ``[provider].points`` entry) is judged on its own ask —
``low + spread`` and ``high + spread`` — which is the fill the broker made, give
or take the spread at that tick being wider than the bar's minimum. This is the
one place live departs from the replay's rule. A bar without one (stored before
bars carried it, or from a feed that has none) falls back to the bid clearing a
short's target by that symbol's margin (:meth:`RunnerSettings.short_target_margin`).
A target the bid touched but the rule did not book is logged once and left open.
A late backfill that inserts a bar between bars already fed is not re-checked.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Mapping
from datetime import datetime

from qte_shared.config import settings
from qte_shared.logging_setup import get_logger
from qte_shared.models import Candle, OpenPosition
from qte_shared.strategies.brackets import (
    BracketFill,
    apply_bar,
    first_bar_to_check,
    is_finished,
    target_inside_margin,
)
from qte_shared.timeframes import bucket_close
from qte_strategy_engine.db.repository import BRACKET_FILLED_EVENT
from qte_strategy_engine.delivery import DeliveryPipeline
from qte_strategy_engine.runner_context import SERVICE_NAME, RunnerContext
from qte_strategy_engine.settings import RunnerSettings, runner_settings
from qte_strategy_engine.slot import StrategySlot
from qte_strategy_engine.wider_levels import WiderLevelWatch

log = get_logger(__name__)

EVENT_NAME = BRACKET_FILLED_EVENT


class BracketWatch:
    """Applies each closed bar to every open cycle's resting bracket."""

    def __init__(
        self,
        context: RunnerContext,
        delivery: DeliveryPipeline,
        wider_levels: WiderLevelWatch,
        *,
        settings: RunnerSettings | None = None,
    ) -> None:
        self._context = context
        self._delivery = delivery
        #: Where a cycle goes when its own bracket ends it and a wider one may not.
        self._wider_levels = wider_levels
        #: Read at call time, so the kill switch reaches the next bar.
        self._settings = settings or runner_settings
        #: Outbox time of each restored cycle's entry, kept from the start-up walk
        #: so a bar that reaches :meth:`apply_bar` later — a window that arrived
        #: after start, merged history — still tells a legacy cycle's entry bar
        #: (stamped at its *open*) from the bars after it.
        self._entry_staged_at: dict[str, datetime] = {}
        #: (uxid, target) already reported as reached inside the margin, so a
        #: price that lingers there is said once.
        self._reported_inside_margin: set[tuple[str, float]] = set()
        #: Bars that closed while their pair's delivery was unreconciled, oldest
        #: first. The broker filled its orders on them all the same.
        self._waiting_bars: dict[tuple[str, str], deque[Candle]] = {}

    @property
    def enabled(self) -> bool:
        return self._settings.bracket_watch == "on"

    async def apply_bar(self, slot: StrategySlot, candle: Candle) -> None:
        """Book whatever of each open cycle's bracket *candle* filled.

        Called with the slot lock held, once per bar that joins the window, and
        before the strategy decides on it — so the strategy is asked with the
        cycle already gone. A pair whose delivery is still unreconciled is left
        for the outbox to settle first; its cycles may be mid-transition. Its bars
        wait, and are applied in order before the first one that follows: the
        outbox settles most deliveries by itself, so nothing else would look at
        them again.
        """
        if not self.enabled:
            return
        if slot.key in self._delivery.uncertain_pairs:
            waiting = self._waiting_bars.setdefault(
                slot.key, deque(maxlen=settings.redis.candle_history)
            )
            waiting.append(candle)
            return
        waiting = self._waiting_bars.get(slot.key)
        while waiting:
            # Dropped only once applied; applying one twice books nothing twice.
            await self._apply_to_open_cycles(slot, waiting[0])
            waiting.popleft()
        await self._apply_to_open_cycles(slot, candle)

    async def _apply_to_open_cycles(self, slot: StrategySlot, candle: Candle) -> None:
        await self._wider_levels.apply_bar(slot, candle)
        for position in slot.factory.positions_for(slot.symbol):
            admits = first_bar_to_check(
                position,
                slot.timeframe,
                entry_staged_at=self._entry_staged_at.get(position.signal_uxid),
            )
            if admits(candle.open_time):
                await self._apply(slot, position, candle)

    async def walk_restored(
        self, slot: StrategySlot, entry_staged_at: Mapping[str, datetime]
    ) -> None:
        """Book the fills a restored cycle had while this runner was not watching.

        Walks the whole retention Redis holds — not the slot's window, which may
        be shorter than a cycle's age — up to the newest bar the slot was fed.
        Anything newer reaches :meth:`apply_bar` through the catch-up.
        *entry_staged_at* is the outbox time of each cycle's entry, which is what
        places the entry bar for a cycle stamped by an older build.
        """
        if not self.enabled:
            return
        self._entry_staged_at.update(entry_staged_at)
        positions = slot.factory.positions_for(slot.symbol)
        if not positions:
            return
        stored = await self._context.state.get_candles(
            slot.symbol, slot.timeframe, settings.redis.candle_history
        )
        candles = sorted(
            (candle for candle in stored if self._context.scope.accepts(candle.origin)),
            key=lambda candle: candle.open_time,
        )
        newest_fed = slot.buffer[-1].open_time if slot.buffer else None
        if newest_fed is not None:
            candles = [candle for candle in candles if candle.open_time <= newest_fed]

        for position in positions:
            admits = first_bar_to_check(
                position, slot.timeframe, entry_staged_at=entry_staged_at.get(position.signal_uxid)
            )
            if (
                candles
                and position.bracket_checked_through is None
                and candles[0].open_time > position.opened_at
            ):
                log.warning(
                    "Cannot check %s %s uxid=%s for fills before %s: Redis holds no older bar. "
                    "A fill before then stays unbooked; the bars that are held are walked.",
                    slot.strategy.name,
                    slot.symbol,
                    position.signal_uxid,
                    candles[0].open_time.isoformat(),
                )
            for candle in candles:
                if not admits(candle.open_time):
                    continue
                finished = await self._apply(slot, position, candle)
                if finished:
                    break
                # After a partial fill the predicate moves past this bar.
                admits = first_bar_to_check(position, slot.timeframe)

    async def _apply(self, slot: StrategySlot, position: OpenPosition, candle: Candle) -> bool:
        """Apply one bar to one cycle; persist and report a fill. Whether it ended."""
        short_margin = (
            0.0
            if candle.spread is not None
            else self._settings.short_target_margin(slot.symbol, candle.close)
        )
        fills = apply_bar(
            position,
            open_time=candle.open_time,
            high=candle.high,
            low=candle.low,
            short_margin=short_margin,
            spread=candle.spread,
        )
        if not any(bracket_fill.terminal for bracket_fill in fills):
            self._note_inside_margin(slot, position, candle, short_margin)
        if not fills:
            return False
        position.bracket_checked_through = candle.open_time
        finished = is_finished(fills, position)
        if finished:
            slot.factory.forget_cycle(slot.symbol, position.signal_uxid)
            self._entry_staged_at.pop(position.signal_uxid, None)
        persisted = await self._delivery.track_cycle(slot, position.signal_uxid)
        if not persisted:
            log.error(
                "Booked a bracket fill on %s %s uxid=%s but could not persist it; the next "
                "start re-walks it from the stored state",
                slot.strategy.name,
                slot.symbol,
                position.signal_uxid,
            )
        bar_close = bucket_close(candle.open_time, slot.timeframe)
        for bracket_fill in fills:
            await self._report(slot, position, bracket_fill, bar_close)
        if finished:
            # After the report: the event it writes is what a restart finds it by.
            await self._wider_levels.begin(slot, position, candle)
        return finished

    def _note_inside_margin(
        self, slot: StrategySlot, position: OpenPosition, candle: Candle, short_margin: float
    ) -> None:
        """Say once that the bid touched a short's target but the rule did not book it."""
        level = target_inside_margin(
            position, low=candle.low, short_margin=short_margin, spread=candle.spread
        )
        if level is None or (position.signal_uxid, level) in self._reported_inside_margin:
            return
        self._reported_inside_margin.add((position.signal_uxid, level))
        if candle.spread is not None:
            log.info(
                "Short target %s of %s %s uxid=%s was touched by the bid on the %s bar %s "
                "(low %s) but not by its ask (low + spread %s = %s): not filled, not booked",
                level,
                slot.strategy.name,
                slot.symbol,
                position.signal_uxid,
                slot.timeframe,
                candle.open_time.isoformat(),
                candle.low,
                candle.spread,
                candle.low + candle.spread,
            )
            return
        log.warning(
            "Short target %s of %s %s uxid=%s was reached by the bid on the %s bar %s (low %s) "
            "but not cleared by the %.6g fallback margin (the bar carries no spread): not "
            "booked. Check the broker; if it filled there, this cycle stays open here until "
            "price clears the margin or reaches the stop",
            level,
            slot.strategy.name,
            slot.symbol,
            position.signal_uxid,
            slot.timeframe,
            candle.open_time.isoformat(),
            candle.low,
            short_margin,
        )

    async def _report(
        self,
        slot: StrategySlot,
        position: OpenPosition,
        bracket_fill: BracketFill,
        bar_close: datetime,
    ) -> None:
        log.warning(
            "Bracket filled at the broker, inferred from the %s bar %s: %s on %s %s uxid=%s "
            "at %s qty=%s remaining=%s — no trading signal sent",
            slot.timeframe,
            bracket_fill.bar_open_time.isoformat(),
            bracket_fill.action.value,
            slot.strategy.name,
            slot.symbol,
            position.signal_uxid,
            bracket_fill.level,
            bracket_fill.quantity,
            position.remaining,
        )
        await self._context.events.record_event(
            service=SERVICE_NAME,
            event=EVENT_NAME,
            level="WARNING",
            payload={
                "strategy": slot.strategy.name,
                "symbol": slot.symbol,
                "signal_uxid": position.signal_uxid,
                "action": bracket_fill.action.value,
                "level": bracket_fill.level,
                "quantity": bracket_fill.quantity,
                "remaining": position.remaining,
                "terminal": bracket_fill.terminal,
                "bar_open_time": bracket_fill.bar_open_time.isoformat(),
                "filled_by": bar_close.isoformat(),
            },
        )
        self._context.telegram.note_bracket_fill(
            strategy=slot.strategy.name,
            symbol=slot.symbol,
            timeframe=slot.timeframe,
            signal_uxid=position.signal_uxid,
            bracket_fill=bracket_fill,
            filled_by=bar_close,
        )


__all__ = ["EVENT_NAME", "BracketWatch"]
