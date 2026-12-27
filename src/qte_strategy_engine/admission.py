"""Whether a pair may be decided on, and whether an entry may be opened.

The three things that hold a strategy back without asking it: ``/prevent`` pauses
its bars (:mod:`qte_shared.bar_gate`), ``/entries`` and ``/weekend`` stop its new
positions (:mod:`qte_shared.entry_gate`), and
``QTE_ACCOUNT__MAX_OPEN_POSITIONS`` caps them across the account. A close is
never held back here.
"""

from __future__ import annotations

import math
import time
from datetime import datetime

from qte_shared.bar_gate import BAR_GATE_FLAG, BarGate
from qte_shared.config import AccountSettings, settings
from qte_shared.entry_gate import ENTRY_GATE_FLAG, EntryGate
from qte_shared.logging_setup import get_logger
from qte_shared.strategies.strategy_base import SignalIntent
from qte_strategy_engine.runner_context import SERVICE_NAME, RunnerContext
from qte_strategy_engine.slot import StrategySlot

log = get_logger(__name__)

#: Seconds a blocked strategy may be refused from the gate in memory before the
#: stored one is read again. Only a strategy deciding on ticks asks that often.
ENTRY_GATE_REREAD_SECONDS = 5.0


class AdmissionGate:
    """The operator's gates and the account ceiling, as the runner applies them."""

    def __init__(
        self, context: RunnerContext, *, account_settings: AccountSettings | None = None
    ) -> None:
        self._context = context
        #: An override for this runner alone; without one, :attr:`_account`
        #: reads the process settings at each decision.
        self._account_override = account_settings
        #: Entries past the account ceiling but not yet in any slot's book.
        #: See :meth:`StrategyRunner.emit`; without it two pairs closing a bar on
        #: the same boundary would each read the book before the other had grown.
        self.entries_in_flight = 0
        #: The newest bar each pair held when an operator's block last refused it.
        self._refused_on_bar: dict[tuple[str, str], datetime] = {}
        #: When the entry gate was last asked of Redis, on the monotonic clock.
        self._entry_gate_read_at = -math.inf

    @property
    def _account(self) -> AccountSettings:
        """The account settings, read at each decision rather than held."""
        return self._account_override or settings.account

    async def bar_is_gated(self, slot: StrategySlot) -> bool:
        """Whether this pair is paused, re-read from Redis for this bar.

        One GET per closed bar per pair, which on an M15 book is a handful an
        hour — cheap enough to buy the property that matters: a ``/prevent``
        takes effect on the next bar even if the NATS broadcast was missed.
        """
        await self.refresh_bar_gate()
        if not self._context.bar_gate.blocks(symbol=slot.symbol, strategy=slot.strategy.name):
            return False
        log.info(
            "Paused: not deciding %s on %s %s (gate: %s)",
            slot.strategy.name,
            slot.symbol,
            slot.timeframe,
            self._context.bar_gate.describe(),
        )
        return True

    async def refresh_bar_gate(self) -> None:
        """Re-read the stored gate. A Redis failure keeps the last known one."""
        try:
            stored = await self._context.state.get_flag(BAR_GATE_FLAG, None)
        except Exception:  # noqa: BLE001 - an unreadable gate keeps the last one
            log.warning(
                "Could not read the bar gate; keeping %s", self._context.bar_gate.describe()
            )
            return
        self._context.bar_gate = BarGate.from_payload(stored)

    async def refresh_entry_gate(self) -> None:
        """Re-read the stored entry gate. A Redis failure keeps the last known one."""
        self._entry_gate_read_at = time.monotonic()
        try:
            stored = await self._context.state.get_flag(ENTRY_GATE_FLAG, None)
        except Exception:  # noqa: BLE001 - an unreadable gate keeps the last one
            log.warning(
                "Could not read the entry gate; keeping %s", self._context.entry_gate.describe()
            )
            return
        self._context.entry_gate = EntryGate.from_payload(stored)

    async def entry_is_blocked(self, slot: StrategySlot, intent: SignalIntent) -> bool:
        """Whether an operator stopped this strategy from opening positions.

        Re-read from Redis for each entry, so ``/entries`` and ``/weekend`` hold
        from the next one even if the NATS broadcast was missed. A blocked strategy
        that decides on ticks asks again on every one of them, so its repeats
        within a bar add no audit row and read Redis every few seconds only.
        """
        newest_bar = slot.buffer[-1].open_time if slot.buffer else None
        is_repeat = newest_bar is not None and self._refused_on_bar.get(slot.key) == newest_bar
        gate_age = time.monotonic() - self._entry_gate_read_at
        if (
            is_repeat
            and gate_age < ENTRY_GATE_REREAD_SECONDS
            and self._context.entry_gate.blocks(slot.strategy.name)
        ):
            return True
        await self.refresh_entry_gate()
        if not self._context.entry_gate.blocks(slot.strategy.name):
            return False
        if is_repeat:
            return True
        if newest_bar is not None:
            self._refused_on_bar[slot.key] = newest_bar
        log.warning(
            "Refused %s for %s %s: an operator stopped new positions (%s)",
            intent.action.value,
            slot.strategy.name,
            slot.symbol,
            self._context.entry_gate.describe(),
        )
        await self._context.events.record_event(
            service=SERVICE_NAME,
            event="entry_refused_by_operator",
            level="WARNING",
            payload={
                "strategy": slot.strategy.name,
                "symbol": slot.symbol,
                "action": intent.action.value,
                "weekend_mode": self._context.entry_gate.weekend,
            },
        )
        return True

    async def account_is_full(self, slot: StrategySlot, intent: SignalIntent) -> bool:
        """Whether one more position would exceed what the account will hold.

        ``QTE_ACCOUNT__MAX_OPEN_POSITIONS`` is the engine's copy of a limit the
        broker account enforces across every strategy and symbol *together* —
        the worker that places the orders counts them all as one budget. Zero,
        the default, means the engine was never told the number and does not
        invent one.

        It is a ceiling on the account and not on a pair. A per-pair cap would
        not help: the pairs in a mapping each stay inside their own book and
        overrun the account between them.

        The count is this process's own book, summed over every slot in memory
        — the same source :meth:`PositionRecovery.flush_stale_positions` treats as
        authoritative, and no database round trip on the trade path. So it
        counts what *this engine* opened, not what the account holds: a
        position placed by hand, or an entry the worker refused for some other
        reason, is invisible here. This keeps the engine inside its own budget;
        it does not prove the two books equal. Only execution feedback could,
        and the engine deliberately does not subscribe to it — see
        ``docs/broker-contract.md``.

        Refused out loud, deliberately. The per-pair cap that used to live
        upstream of here skipped its bar in silence, which made a book that had
        quietly stopped trading unreadable in the logs.
        """
        ceiling = self._account.max_open_positions
        if ceiling <= 0:
            return False
        held = (
            sum(len(other.factory.open_cycles(other.symbol)) for other in self._context.slots)
            + self.entries_in_flight
        )
        if held < ceiling:
            return False
        log.warning(
            "Refused %s for %s %s: the account already holds %d position(s) against a "
            "ceiling of %d (QTE_ACCOUNT__MAX_OPEN_POSITIONS), counted across every "
            "strategy and symbol together",
            intent.action.value,
            slot.strategy.name,
            slot.symbol,
            held,
            ceiling,
        )
        await self._context.events.record_event(
            service=SERVICE_NAME,
            event="entry_refused_account_full",
            level="WARNING",
            payload={
                "strategy": slot.strategy.name,
                "symbol": slot.symbol,
                "action": intent.action.value,
                "open_positions": held,
                "ceiling": ceiling,
            },
        )
        return True
