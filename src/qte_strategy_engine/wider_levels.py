"""Cycles the book is done with, but a worker on a wider risk level may still hold.

A pair's own bracket is what QTE trades: when it fills, the cycle leaves the book
and the strategy goes on as in the replay (:mod:`qte_strategy_engine.bracket_watch`).
A worker whose owner picked a higher risk level (:mod:`qte_shared.strategies.risk_levels`)
has a wider stop and target, so at that moment its position is still open. Without a
record of it, the weekend flat would pass it by and leave it open over the gap.

:class:`WiderLevelWatch` is that record, **beside** the book and never in it: the
strategy, the position ceiling and every listing see the cycle as closed. A cycle
stays here until the widest level it was offered at has filled too, and only two
things act on it, each with a ``FLAT`` naming it:

* the weekend flat, through :class:`~qte_strategy_engine.weekend_sweep.WeekendSweep`;
* an operator's ``/flat``.

A strategy's own exit is not forwarded. A strategy that mirrors its bracket emits one
on the very bar that filled the default, which would close every wider level there
and make it the default with another size.

Whether a worker really holds the position is unknown: QTE takes no execution
feedback. A ``FLAT`` for a cycle nobody holds closes nothing, so in doubt a cycle
stays.

Nothing is stored for it. On start the cycles are read back from the audit trail
(a booked terminal fill, no close sent since) and walked over the bars Redis holds.
Those of a pair no slot drives any more are read from there too, by
:meth:`~qte_strategy_engine.recovery.PositionRecovery.orphan_wider_cycles`.
"""

from __future__ import annotations

from datetime import datetime

from qte_shared.config import settings
from qte_shared.logging_setup import get_logger
from qte_shared.models import Candle, OpenPosition
from qte_shared.strategies.brackets import apply_bar
from qte_strategy_engine.db.repository import WIDER_LEVELS_FILLED_EVENT
from qte_strategy_engine.delivery_status import DELIVERED, UNFINISHED
from qte_strategy_engine.recovery import PositionRecovery
from qte_strategy_engine.runner_context import SERVICE_NAME, RunnerContext
from qte_strategy_engine.settings import RunnerSettings, runner_settings
from qte_strategy_engine.slot import StrategySlot

log = get_logger(__name__)


class WiderLevelWatch:
    """Follows a cycle from its own bracket's fill to its widest level's."""

    def __init__(
        self,
        context: RunnerContext,
        recovery: PositionRecovery,
        *,
        settings: RunnerSettings | None = None,
    ) -> None:
        self._context = context
        self._recovery = recovery
        self._settings = settings or runner_settings
        #: (strategy, symbol) → {signal_uxid → the cycle at its widest level}.
        self._held: dict[tuple[str, str], dict[str, OpenPosition]] = {}

    def cycles(self, slot: StrategySlot) -> tuple[str, ...]:
        """The cycles of *slot* a wider level may still hold, oldest first."""
        return tuple(self._held.get(slot.key, {}))

    async def begin(self, slot: StrategySlot, position: OpenPosition, candle: Candle) -> None:
        """Follow *position*, whose own bracket ended on *candle*.

        The bar is applied to the wider bracket as well: it may have run through both.
        """
        if position.widest_sl is None:
            return
        followed = _at_widest_level(position, checked_through=candle.open_time)
        self._held.setdefault(slot.key, {})[position.signal_uxid] = followed
        if not await self._advance(slot, followed, candle):
            log.info(
                "%s %s uxid=%s left the book; a worker on a wider risk level may hold it until "
                "sl=%s or tp=%s",
                slot.strategy.name,
                slot.symbol,
                position.signal_uxid,
                followed.sl,
                followed.tp,
            )

    async def apply_bar(self, slot: StrategySlot, candle: Candle) -> None:
        """Drop the cycles whose widest level *candle* filled."""
        for followed in list(self._held.get(slot.key, {}).values()):
            checked_through = followed.bracket_checked_through
            if checked_through is None or candle.open_time > checked_through:
                await self._advance(slot, followed, candle)

    async def restore(self, slot: StrategySlot) -> None:
        """Read the pair's cycles back after a restart, and walk the bars since.

        Bars older than Redis holds cannot be checked; such a cycle stays, and the
        ``FLAT`` it may get for nothing is harmless. An unreadable audit trail is
        reported and does not stop the start: the book itself does not need it.
        """
        try:
            stored = await self._context.signals.wider_level_cycles(slot.strategy.name, slot.symbol)
        except Exception:
            log.exception(
                "Could not read which cycles of %s %s a wider risk level may still hold: the "
                "weekend flat will not reach those opened before this start",
                slot.strategy.name,
                slot.symbol,
            )
            stored = []
        for position in stored:
            self._held.setdefault(slot.key, {}).setdefault(
                position.signal_uxid,
                _at_widest_level(position, checked_through=position.bracket_checked_through),
            )
        if not self._held.get(slot.key):
            return
        candles = await self._context.state.get_candles(
            slot.symbol, slot.timeframe, settings.redis.candle_history
        )
        newest_fed = slot.buffer[-1].open_time if slot.buffer else None
        for candle in sorted(candles, key=lambda each: each.open_time):
            if newest_fed is not None and candle.open_time > newest_fed:
                break
            if self._context.scope.accepts(candle.origin):
                await self.apply_bar(slot, candle)
        log.info(
            "%s %s: %d closed cycle(s) may still be held at a wider risk level",
            slot.strategy.name,
            slot.symbol,
            len(self.cycles(slot)),
        )

    async def flatten(self, slot: StrategySlot, moment: datetime) -> dict[str, str | None]:
        """Send a ``FLAT`` for each of them. Uxid → why it was not closed, or ``None``.

        One that was not confirmed stays, and the next call tries again. The price is
        the last close the pair saw: the audit trail reads it, not the fill.
        """
        price = slot.buffer[-1].close if slot.buffer else None
        outcomes: dict[str, str | None] = {}
        for uxid, followed in list(self._held.get(slot.key, {}).items()):
            refusal = await self._close(followed.model_copy(update={"price": price}), moment)
            outcomes[uxid] = refusal
            if refusal is None:
                self._drop(slot, uxid)
            else:
                log.error(
                    "Could not close %s %s uxid=%s for the workers on a wider risk level: %s",
                    slot.strategy.name,
                    slot.symbol,
                    uxid,
                    refusal,
                )
        return outcomes

    async def _close(self, followed: OpenPosition, moment: datetime) -> str | None:
        """Send one ``FLAT``, unless an earlier one arrived or is still under way.

        The outbox settles an ambiguous send by itself, and nothing here hears of it:
        a new ``FLAT`` on top would be a second close of the same trade.
        """
        try:
            earlier = await self._context.signals.newest_close_status(followed.signal_uxid)
        except Exception:
            log.exception("Could not read the closes sent for uxid=%s", followed.signal_uxid)
            return "the audit trail could not be read"
        if earlier in DELIVERED:
            return None
        if earlier in UNFINISHED:
            return "an earlier close of it is still being reconciled"
        return await self._recovery.flatten_orphan_cycle(followed, moment, left_book=True)

    async def _advance(self, slot: StrategySlot, followed: OpenPosition, candle: Candle) -> bool:
        """Apply one bar to one cycle. Whether its widest level is done with it."""
        fills = apply_bar(
            followed,
            open_time=candle.open_time,
            high=candle.high,
            low=candle.low,
            short_margin=(
                0.0
                if candle.spread is not None
                else self._settings.short_target_margin(slot.symbol, candle.close)
            ),
            spread=candle.spread,
        )
        if not fills:
            return False
        self._drop(slot, followed.signal_uxid)
        await self._context.events.record_event(
            service=SERVICE_NAME,
            event=WIDER_LEVELS_FILLED_EVENT,
            payload={
                "strategy": slot.strategy.name,
                "symbol": slot.symbol,
                "signal_uxid": followed.signal_uxid,
                "action": fills[-1].action.value,
                "level": fills[-1].level,
                "bar_open_time": candle.open_time.isoformat(),
            },
        )
        return True

    def _drop(self, slot: StrategySlot, signal_uxid: str) -> None:
        held = self._held.get(slot.key, {})
        held.pop(signal_uxid, None)
        if not held:
            self._held.pop(slot.key, None)


def _at_widest_level(position: OpenPosition, *, checked_through: datetime | None) -> OpenPosition:
    """*position* as the widest level holds it: one stop, one final target, no known size.

    Without the first target, which a worker takes only on a ``TP1`` signal.
    """
    return OpenPosition(
        state_namespace=position.state_namespace,
        signal_uxid=position.signal_uxid,
        strategy=position.strategy,
        symbol=position.symbol,
        action=position.action,
        opened_at=position.opened_at,
        price=position.price,
        sl=position.widest_sl,
        tp=position.widest_tp,
        bracket_checked_through=checked_through,
    )


__all__ = ["WiderLevelWatch"]
