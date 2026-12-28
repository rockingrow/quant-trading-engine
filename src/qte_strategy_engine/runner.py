"""The live loop: NATS candle closes in, broker signals out.

    NATS QTE.candle.closed.* → strategy.on_candle_closed → SignalFactory
        → BrokerSink (JetStream SIGNALS.<strategy> | HTTP webhook)
        → Postgres audit + QTE.signal.emitted mirror

The runner is the only component that knows this is *live*. Strategies see the
same frame and the same context object the backtest hands them, which is what
makes a backtested edge and a traded edge the same code path.

This class is the coordinator: it owns the lifecycle, the subscriptions and
:meth:`StrategyRunner.emit`, and hands the rest to collaborators that share one
:class:`~qte_strategy_engine.runner_context.RunnerContext`. What one of them
needs from the runner it asks for through
:class:`~qte_strategy_engine.runner_context.RunnerHooks`:

* :class:`~qte_strategy_engine.ownership.OwnershipGuard` — the ownership claim
  and the shadow switch;
* :class:`~qte_strategy_engine.slot_builder.SlotBuilder` — one slot per mapped
  pair;
* :class:`~qte_strategy_engine.decision.DecisionPath` — a bar or a tick to the
  intents a strategy asked for;
* :class:`~qte_strategy_engine.admission.AdmissionGate` — the operator's gates
  and the account ceiling;
* :class:`~qte_strategy_engine.weekend_sweep.WeekendSweep` — the weekend flat;
* :class:`~qte_strategy_engine.delivery.DeliveryPipeline` — the signal outbox;
* :class:`~qte_strategy_engine.recovery.PositionRecovery` — restore, stale flush,
  orphan settlement;
* :class:`~qte_strategy_engine.history_sync.HistorySync` — warm-up and catch-up;
* :class:`~qte_strategy_engine.control_plane.ControlPlane` — ``qte-control`` and
  the bot.

Three ordering rules matter here:

* **Stage, publish, then commit.** A durable outbox row is written before the
  broker call. Its UUID is the stable delivery id, so an ambiguous timeout can
  be retried without manufacturing a second command or a ghost local cycle.
* **Warm from Redis, not from the feed.** On boot the runner pulls its
  indicator window out of Redis rather than waiting hours for live candles to
  accumulate, so a restart resumes trading on the next close.
* **Catch up before listening.** Core NATS does not replay, so a close
  published while the runner was down or still starting never arrives. Each
  pair records the newest bar it was fed, and on boot every newer bar in Redis
  is fed as a close — decided on while at most ``QTE_RUNNER__CATCH_UP_MAX_AGE``
  old, kept as history otherwise — with every slot held, so a live close cannot
  overtake it.

One decision here is the runner's own rather than a strategy's. While a
strategy's declared weekend window is open — see
:mod:`qte_shared.strategies.strategy_settings` — its entries are dropped and any
open cycle is closed with a ``FLAT``, because a market that is shut cannot be
stopped out of. The backtest replay applies the identical rule, so the two still
decide the same things; the periodic sweep that also flattens between bars is
the one part with no replay counterpart, and it only fires at moments a backtest
has no bar for.

``QTE_ACCOUNT__MAX_OPEN_POSITIONS`` is the runner's other own decision, and this
one has no replay counterpart at all: a backtest replays one strategy and the
ceiling counts every strategy and symbol on the account together. It is off by
default for that reason — a configured ceiling makes the traded book a subset of
the replayed one, which is a divergence an operator chooses knowingly because
the account enforces its own limit whatever the engine believes.

An operator can also stop new positions, for one strategy or for all of them
(``/entries`` and ``/weekend``, see :mod:`qte_shared.entry_gate`). :meth:`emit`
drops the entry and nothing else: the strategy still decides on every bar, so
its open cycles keep their targets, stops and exits.

Position state is written twice on purpose. The cycle a pair is holding goes to
Redis (hot, read on every bar) *and* to Postgres (durable), and boot reads both
and settles where they differ. A re-provisioned cache would otherwise be
indistinguishable from "flat", and the runner would mint a second cycle against
a position the broker still has open. The strategy is told the whole of each
cycle it holds on every decision, so one opened before a restart is managed on.

Restoring a cycle is the right answer for a restart. Age alone closes nothing:
a strategy can be right to hold a cycle for days, so the stale flush
(``QTE_RUNNER__FLUSH_STALE_POSITIONS``) is ``off`` unless an operator asks for
it. What *is* closed on start is a cycle the mapping table no longer claims —
nothing would decide on it — see :mod:`qte_strategy_engine.recovery`.
"""

from __future__ import annotations

import asyncio
import contextlib
from datetime import UTC, datetime
from typing import Any

from nats.aio.msg import Msg

from qte_shared.bus import NatsBus, Subjects
from qte_shared.cache import RedisState
from qte_shared.config import AccountSettings, settings
from qte_shared.db import EventRepository
from qte_shared.logging_setup import get_logger
from qte_shared.models import (
    Candle,
    SignalAction,
)
from qte_shared.notifications import ServiceStatusNotifier, TelegramErrorNotifier
from qte_shared.strategies.strategy_base import (
    SignalIntent,
    overrides_on_tick,
)
from qte_strategy_engine.admission import AdmissionGate
from qte_strategy_engine.bracket_watch import BracketWatch
from qte_strategy_engine.broker_sink import BrokerSink
from qte_strategy_engine.control_plane import ControlPlane, RunnerIdentity
from qte_strategy_engine.db import OpenPositionRepository, SignalRepository
from qte_strategy_engine.decision import DecisionPath
from qte_strategy_engine.delivery import DeliveryPipeline
from qte_strategy_engine.history_sync import HistorySync
from qte_strategy_engine.ownership import OwnershipGuard
from qte_strategy_engine.preflight import run_preflight_audit
from qte_strategy_engine.recovery import PositionRecovery
from qte_strategy_engine.runner_context import (
    SERVICE_NAME,
    RunnerContext,
    provider_is_synthetic,
)
from qte_strategy_engine.settings import RunnerSettings, runner_settings
from qte_strategy_engine.slot import StrategySlot
from qte_strategy_engine.slot_builder import SlotBuilder
from qte_strategy_engine.telegram_notify import TelegramLifecycleNotifier
from qte_strategy_engine.weekend_sweep import WeekendSweep
from qte_strategy_engine.wider_levels import WiderLevelWatch

log = get_logger(__name__)


def _context_attribute(field_name: str) -> property:
    """A runner attribute that reads and writes the shared :class:`RunnerContext`.

    So ``runner.signals = repository`` — a test, or a driver swapping a
    collaborator — reaches every collaborator holding the context, instead of
    leaving them on the old one.
    """

    def read_attribute(runner: StrategyRunner) -> Any:
        return getattr(runner.context, field_name)

    def write_attribute(runner: StrategyRunner, replacement: Any) -> None:
        setattr(runner.context, field_name, replacement)

    return property(read_attribute, write_attribute, doc=f"The shared context's ``{field_name}``.")


class StrategyRunner:
    """Loads the plugins, subscribes, and drives them for the process lifetime."""

    def __init__(
        self,
        sink: BrokerSink | None = None,
        *,
        account_settings: AccountSettings | None = None,
        settings_for_runner: RunnerSettings | None = None,
    ) -> None:
        scope = settings.state_scope
        #: Connections, repositories and the shared book, held by every
        #: collaborator by reference. The properties below write through to it.
        self.context = RunnerContext(
            bus=NatsBus(name="qte-strategy-runner", recover=True),
            state=RedisState(),
            subjects=Subjects(),
            events=EventRepository(),
            signals=SignalRepository(),
            positions=OpenPositionRepository(),
            sink=sink or BrokerSink(),
            #: Position-lifecycle notifications. A no-op unless a bot token and
            #: at least one chat id are configured, and never on the trade path:
            #: the emit path only queues an update for its background worker.
            telegram=TelegramLifecycleNotifier(),
            scope=scope,
        )
        self._settings = settings_for_runner or runner_settings
        #: ERROR logs forwarded to the same bot, de-duplicated. Also a no-op
        #: unless QTE_TELEGRAM__LOG_ERRORS_ENABLED is on.
        self.telegram_errors = TelegramErrorNotifier()
        #: The 'UP' / 'DOWN' message `make start` and `make stop` produce.
        self.status = ServiceStatusNotifier(SERVICE_NAME)
        # Refuses a synthetic feed outside dev state before anything connects.
        for provider_name in scope.providers:
            scope.origin(provider=provider_name, synthetic=provider_is_synthetic(provider_name))
        #: The zone every slot's weekend window is read in. One value for the
        #: process, resolved once — the backtest reads the same setting.
        self._market_zone = settings.engine.market_zone
        #: Whether this process may send: the claim and the shadow switch.
        self.ownership = OwnershipGuard(self.context, self, settings_for_runner=self._settings)
        self._tasks: list[asyncio.Task[Any]] = []
        self._started_at = datetime.now(UTC)
        self._cleaned = False

        # The collaborators. Each depends on the context and on the narrow
        # RunnerHooks protocol this class implements, never on the runner.
        self.delivery = DeliveryPipeline(self.context, self, settings=self._settings)
        self.recovery = PositionRecovery(self.context, self, self.delivery, settings=self._settings)
        self.history = HistorySync(self.context, self, settings=self._settings)
        self.wider_levels = WiderLevelWatch(self.context, self.recovery, settings=self._settings)
        self.bracket_watch = BracketWatch(
            self.context, self.delivery, self.wider_levels, settings=self._settings
        )
        self.admission = AdmissionGate(self.context, account_settings=account_settings)
        self.weekend = WeekendSweep(
            self.context,
            self,
            self.delivery,
            self.wider_levels,
            settings_for_runner=self._settings,
            market_zone=self._market_zone,
        )
        self.decisions = DecisionPath(
            self.context,
            self,
            delivery=self.delivery,
            history=self.history,
            bracket_watch=self.bracket_watch,
            admission=self.admission,
            weekend=self.weekend,
            market_zone=self._market_zone,
        )
        self.slot_builder = SlotBuilder(
            self.context,
            self.history,
            settings_for_runner=self._settings,
            market_zone=self._market_zone,
            add_slot=self._add_slot,
        )
        self.control = ControlPlane(
            self.context,
            self,
            self.delivery,
            self.recovery,
            self.wider_levels,
            RunnerIdentity(owner_id=self.ownership.owner_id, started_at=self._started_at),
        )

    # ── The shared context, as attributes ─────────────────────────────

    bus = _context_attribute("bus")
    state = _context_attribute("state")
    subjects = _context_attribute("subjects")
    events = _context_attribute("events")
    signals = _context_attribute("signals")
    positions = _context_attribute("positions")
    sink = _context_attribute("sink")
    telegram = _context_attribute("telegram")
    slots = _context_attribute("slots")
    _scope = _context_attribute("scope")
    _bar_gate = _context_attribute("bar_gate")
    _entry_gate = _context_attribute("entry_gate")
    _stopping = _context_attribute("stopping")

    # ── Startup ───────────────────────────────────────────────────────

    async def start(self) -> None:
        # First, before anything is connected. The pre-flight audit may refuse
        # to trade this book, and a refusal should cost nothing to unwind —
        # there is no sense opening NATS, Redis and the broker for strategies
        # we are about to reject. Off by configuration is the same call.
        run_preflight_audit()
        self._cleaned = False
        self.context.history_started_at = datetime.now(UTC)

        try:
            # First of all, so everything below is covered: a refused ownership
            # claim or an unreachable Redis is exactly the error worth a message,
            # and it is logged long before this method returns.
            await self.telegram_errors.start(SERVICE_NAME)
            await self.bus.connect()
            await self.state.connect()
            await self.ownership.acquire()
            await self.refresh_shadow_mode()
            await self.refresh_bar_gate()
            await self.refresh_entry_gate()
            await self.sink.start()
            await self.telegram.start()

            self.slot_builder.build()
            if not self.slots:
                raise RuntimeError(
                    f"No strategies loaded from {settings.engine.strategies_dir}. Clone your "
                    "private strategy repo into __strategies__/ (see docs/strategies.md)."
                )

            self._validate_tick_publication()
            await self._restore_state()
            await self.delivery.recover_pending_deliveries()
            # After recovery, so the outbox has reconciled every ambiguous
            # delivery and the book is what it says it is. Before the
            # subscriptions below, so no live close races the flush and no
            # strategy is ever asked to decide a bar against a stale position.
            await self.recovery.flush_stale_positions()
            # Independent of the flush above and of its mode: one closes what is
            # merely old, this closes what the mapping table no longer claims.
            await self.recovery.settle_orphan_positions()
            # Every slot is held while the subscriptions go live and the missed
            # closes are replayed. A close that arrives meanwhile waits for the
            # replay, then finds its bar already fed and is ignored, so no bar is
            # decided on twice or behind a newer one.
            async with contextlib.AsyncExitStack() as held_slots:
                for strategy_slot in self.slots:
                    await held_slots.enter_async_context(strategy_slot.lock)
                await self._subscribe()
                await self.history.catch_up()
            self._tasks.append(
                asyncio.create_task(self.delivery.retry_loop(), name="signal-outbox-retry")
            )
            self._tasks.append(
                asyncio.create_task(self.history.run_loop(), name="runner-history-sync")
            )
            if self._settings.book_check_interval > 0:
                self._tasks.append(
                    asyncio.create_task(self.recovery.book_check_loop(), name="runner-book-check")
                )
            if self._settings.weekend_flat_sweep_interval > 0 and any(
                strategy_slot.weekend_flat.enabled for strategy_slot in self.slots
            ):
                self._tasks.append(
                    asyncio.create_task(self.weekend.run_sweep_loop(), name="runner-weekend-flat")
                )

            await self.events.record_event(
                service=SERVICE_NAME,
                event="started",
                payload={
                    "strategies": [slot.strategy.describe() for slot in self.slots],
                    "shadow_mode": self.sink.shadow_mode,
                    "transport": self.sink.transport,
                },
            )
            log.info(
                "Runner started slots=%d shadow_mode=%s transport=%s telegram status=%s",
                len(self.slots),
                self.sink.shadow_mode,
                self.sink.transport,
                self.status.describe(),
            )
            # Last, so "UP" means every dependency answered and the book is
            # loaded — the announcement is worth exactly what it implies.
            await self.status.announce_started(
                {
                    "Book": self._scope.namespace,
                    "Strategies": [
                        f"{slot.symbol} {slot.timeframe} {slot.strategy.name}"
                        for slot in self.slots
                    ],
                    "Transport": self.sink.transport,
                    "Shadow mode": "ON" if self.sink.shadow_mode else "OFF — trading live",
                }
            )
        except BaseException:
            await self._close_resources(record_event=False)
            raise

    def _add_slot(self, slot: StrategySlot) -> None:
        """Take a slot the builder made, and index it by what feeds it."""
        self.slots.append(slot)
        self.decisions.by_subject[(slot.symbol, slot.timeframe)].append(slot)

    async def refresh_shadow_mode(self) -> None:
        """Read the durable shadow switch; see :class:`OwnershipGuard`."""
        await self.ownership.refresh_shadow_mode()

    async def live_delivery_paused(self) -> bool:
        """Whether a live book is currently holding its deliveries back."""
        return await self.ownership.live_delivery_paused()

    async def check_ownership(self) -> None:
        """Return only on a fresh reading that this process owns the book."""
        await self.ownership.check_ownership()

    async def refresh_bar_gate(self) -> None:
        """Re-read the stored gate. A Redis failure keeps the last known one."""
        await self.admission.refresh_bar_gate()

    async def refresh_entry_gate(self) -> None:
        """Re-read the stored entry gate. A Redis failure keeps the last known one."""
        await self.admission.refresh_entry_gate()

    async def _restore_state(self) -> None:
        """Refill candle buffers and the open cycle each slot was holding.

        A slot that has been fed before takes only the bars up to the newest one
        it was fed. Anything Redis holds beyond that closed while this runner was
        not listening, and :meth:`HistorySync.catch_up` feeds it as a close rather than
        leaving it in the window as history nobody decided on.
        """
        allow_future = provider_is_synthetic()
        for strategy_slot in self.slots:
            candles = await self.history.stored_history(strategy_slot, allow_future=allow_future)
            decided = await self.history.decided_open_time(strategy_slot, allow_future=allow_future)
            if decided is not None:
                candles = [candle for candle in candles if candle.open_time <= decided]
            strategy_slot.buffer.extend(candles)
            await self.recovery.restore_position(strategy_slot)
            # Before anything decides on this pair: a stop or target the broker
            # filled while this runner was down is booked now, so the cycle is
            # not carried into the catch-up as if it were still open.
            restored_ids = strategy_slot.factory.open_cycles(strategy_slot.symbol)
            if restored_ids and self.bracket_watch.enabled:
                staged_at = await self.signals.entry_staged_at(restored_ids)
                await self.bracket_watch.walk_restored(strategy_slot, staged_at)
            if self.bracket_watch.enabled:
                await self.wider_levels.restore(strategy_slot)
            log.info(
                "Warm-up %s/%s %s: %d/%d candles from Redis",
                strategy_slot.strategy.name,
                strategy_slot.symbol,
                strategy_slot.timeframe,
                len(strategy_slot.buffer),
                strategy_slot.warmup,
            )

    # ── Stale positions ───────────────────────────────────────────────

    def _wants_ticks(self) -> bool:
        return self._settings.subscribe_ticks or any(
            overrides_on_tick(strategy_slot.strategy) for strategy_slot in self.slots
        )

    def _validate_tick_publication(self) -> None:
        """Reject a book whose tick callbacks would never receive market data."""
        if self._wants_ticks() and not settings.market_stream.publish_ticks:
            raise RuntimeError(
                "Runner requires ticks, but QTE_INGESTION__PUBLISH_TICKS is false. "
                "Set it to true for both ingestion and runner before starting this book."
            )

    async def _subscribe(self) -> None:
        for symbol, timeframe in sorted(self.decisions.by_subject):
            await self.bus.subscribe(
                self.subjects.candle_closed(symbol, timeframe),
                self.decisions.on_candle_message,
                queue=self._settings.queue_group,
            )
        await self.bus.subscribe(self.subjects.engine_control(), self._on_control_message)

        if self._wants_ticks():
            await self.bus.subscribe(self.subjects.tick_wildcard(), self.decisions.on_tick_message)
            log.info("Tick subscription active — tick publication is required")

    # ── Message handlers ──────────────────────────────────────────────

    async def feed_candle_serialized(self, slot: StrategySlot, candle: Candle) -> None:
        """Feed one closed bar to its slot and let the strategy decide on it."""
        await self.decisions.feed_candle_serialized(slot, candle)

    async def apply_bracket(self, slot: StrategySlot, candle: Candle) -> None:
        """Book the resting-order fills of a bar that joins the window undecided."""
        await self.bracket_watch.apply_bar(slot, candle)

    async def flatten_cycle(
        self, slot: StrategySlot, uxid: str, price: float, moment: datetime, *, reason: str
    ) -> None:
        """Close one open cycle with a ``FLAT``, whatever asked for it.

        Emitted as an ordinary intent on the ordinary path, so it is staged in
        the outbox, sized, delivered and audited exactly like a strategy's own
        exit — there is no second delivery route to keep correct. One FLAT per
        cycle, each naming its own: with several open, an unnamed close would be
        ambiguous and the factory refuses it.

        A pair that is already flat produces nothing, which is what makes the
        callers safe to run on every bar, from the sweep and from an operator's
        ``/flat``.
        """
        await self.emit(
            slot,
            SignalIntent(
                action=SignalAction.FLAT,
                symbol=slot.symbol,
                price=price,
                reason=reason,
                signal_uxid=uxid,
            ),
            price,
            moment,
        )

    async def _on_control_message(self, msg: Msg) -> None:
        """The control subject's handler; :class:`ControlPlane` answers it."""
        await self.control.dispatch(msg)

    # ── Emission ──────────────────────────────────────────────────────

    async def emit(
        self,
        slot: StrategySlot,
        intent: SignalIntent,
        fallback_price: float | None,
        moment: datetime,
    ) -> None:
        """Deliver one intent, holding a slot against the account ceiling.

        Entries only. A close is never held up by a full book: a position that
        cannot be got out of is a worse failure than one more than the account
        wanted, and every close here is closing something the book already has.

        The reservation is what makes the ceiling hold. Two pairs whose bars
        close on the same boundary are two tasks inside this method at once,
        and neither one's entry reaches a book until several awaits later —
        both would read the same count and both would open. Counting the
        entries in flight closes that window, and ``finally`` gives the slot
        straight back to an intent the factory refused or a delivery that never
        landed. A committed entry is briefly counted twice, in its book and in
        flight, which errs towards refusing rather than overfilling.

        Ownership is checked here once for every intent, entry or close — the
        pipeline does not repeat it, and keeps only the two checks that sit
        right against the broker boundary.
        """
        # Before the ceiling, not after it: `check_ownership` is the kill
        # switch, and a refusal is itself an effect — it writes an audit row. A
        # runner that has lost its claim must find that out here rather than go
        # quiet behind a full book.
        await self.check_ownership()
        if intent.action.is_entry:
            if await self.admission.entry_is_blocked(slot, intent):
                return
            if await self.admission.account_is_full(slot, intent):
                return
            self.admission.entries_in_flight += 1
            try:
                await self.delivery.emit_intent(slot, intent, fallback_price, moment)
            finally:
                self.admission.entries_in_flight -= 1
            return
        await self.delivery.emit_intent(slot, intent, fallback_price, moment)

    # ── Shutdown ──────────────────────────────────────────────────────

    def request_stop(self) -> None:
        self._stopping.set()

    async def run_forever(self) -> None:
        try:
            await self.start()
            await self._stopping.wait()
        finally:
            await self.stop()

    async def stop(self) -> None:
        await self._close_resources(record_event=True)

    async def _close_resources(self, *, record_event: bool) -> None:
        """Release acquired resources in reverse order; safe after partial start."""
        if getattr(self, "_cleaned", False):
            return
        cleanup_failed = False
        self._stopping.set()
        for task in self._tasks:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            except Exception:
                cleanup_failed = True
                log.exception("Task cleanup failed during runner shutdown")
        self._tasks.clear()
        for slot in self.slots:
            with contextlib.suppress(Exception):
                slot.strategy.on_stop()
        if record_event:
            with contextlib.suppress(Exception):
                await self.events.record_event(service=SERVICE_NAME, event="stopped")
        # Announced here rather than in `stop`, so a shutdown that began with a
        # failed start is reported too — that is the one an operator is least
        # likely to be watching a terminal for. Before the notifiers below
        # close their clients, and awaited rather than queued: a worker that is
        # about to be cancelled would never send it.
        with contextlib.suppress(Exception):
            await self.status.announce_stopped()
        # Drain callbacks before releasing ownership: a queued close must not
        # run alongside the next owner. Uncertain cleanup retains the claim.
        for close in (
            self.bus.close,
            self.telegram.stop,
            self.telegram_errors.stop,
            self.status.aclose,
            self.sink.stop,
        ):
            try:
                await close()
            except Exception:
                cleanup_failed = True
                log.exception("Resource cleanup failed during runner shutdown")
        if self.ownership.acquired and not cleanup_failed:
            try:
                await self.state.release_runner(self.ownership.owner_id)
                self.ownership.acquired = False
            except Exception:
                cleanup_failed = True
                log.exception("Could not release runner ownership")
        elif self.ownership.acquired:
            # Retaining the claim is the decision above, but it was silent: the
            # next start reports only that a claim is held, and by then this
            # container — and the cleanup failure that explains it — is gone
            # with its logs. Name it here, and record it where it outlives the
            # container.
            log.warning(
                "Retaining the runner ownership claim because shutdown cleanup failed "
                "owner_id=%s namespace=%s — the next container is refused until "
                "`qte-control owner clear` removes it",
                self.ownership.owner_id,
                self._scope.namespace,
            )
            with contextlib.suppress(Exception):
                await self.events.record_event(
                    service=SERVICE_NAME,
                    event="ownership_retained",
                    level="WARNING",
                    payload={
                        "owner_id": self.ownership.owner_id,
                        "namespace": self._scope.namespace,
                    },
                )
        try:
            await self.state.close()
        except Exception:
            cleanup_failed = True
            log.exception("Redis cleanup failed during runner shutdown")
        self._cleaned = not cleanup_failed
        log.info("Runner stopped")


__all__ = ["SERVICE_NAME", "StrategyRunner", "StrategySlot"]
