"""The live runner commits position state only after broker delivery — and
then writes it where a restart can find it again.

Two rules are pinned here. Delivery first: a signal the broker never accepted
must leave no trace, or the runner ends up holding a position that does not
exist (or forgetting one that does). Then persistence: what it *does* hold goes
to Redis and Postgres both, and boot prefers the cache and falls back to the
table — because an empty cache is otherwise indistinguishable from being flat.
"""

from __future__ import annotations

import logging
import uuid
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from qte_shared.config import settings
from qte_shared.models import TERMINAL_ACTIONS, OpenPosition, SignalAction
from qte_shared.strategies.signal_factory import SignalFactory
from qte_shared.strategies.signal_serialization import signal_record
from qte_shared.strategies.sizing import PositionSizer
from qte_shared.strategies.strategy_base import SignalIntent, StrategyBase
from qte_strategy_engine.broker_sink import DeliveryResult
from qte_strategy_engine.runner import StrategyRunner, StrategySlot

MOMENT = datetime(2026, 5, 1, tzinfo=UTC)


class ProbeStrategy(StrategyBase):
    name = "DELIVERY_PROBE"
    timeframe = "M15"
    warmup = 1

    def on_candle_closed(self, df, context):
        return None


class FailedSink:
    shadow_mode = False
    # Like the real sink: the process switch, read when asked.
    force_shadow_mode = property(lambda self: settings.broker.force_shadow_mode)
    transport = "nats"

    def set_shadow_mode(self, enabled):
        self.shadow_mode = enabled

    async def send(self, signal, *, delivery_id=None):
        return DeliveryResult(status="failed", transport="nats", detail="no ack")


class RecordingSignals:
    def __init__(self, pending=None):
        self.rows = []
        self.pending = list(pending or [])
        self._by_id = {}

    async def stage_signal(self, signal, **delivery):
        delivery_id = str(uuid.uuid4())
        metadata = {**delivery, "delivery_id": delivery_id, "delivery_status": "prepared"}
        self.rows.append((signal, metadata))
        self._by_id[delivery_id] = metadata
        self.pending.append(
            SimpleNamespace(
                namespace=settings.state_scope.namespace,
                id=uuid.UUID(delivery_id),
                created_at=datetime.now(UTC),
                strategy=signal.strategy,
                symbol=signal.symbol,
                payload={"payload": signal_record(signal)},
                inputs={"__qte_outbox__": delivery.get("recovery_context", {})},
                delivery_status="prepared",
                transport=delivery["transport"],
                shadow=delivery["shadow"],
            )
        )
        return delivery_id

    async def mark_delivery(self, delivery_id, *, status, error=None):
        metadata = self._by_id.get(delivery_id)
        if metadata is not None:
            metadata.update(delivery_status=status, delivery_error=error)
        for row in self.pending:
            if str(row.id) == delivery_id:
                row.delivery_status = status
                row.delivery_error = error
        return True

    async def pending_deliveries(
        self,
        page_limit=100,
        *,
        statuses=("prepared", "pending", "unknown", "sent_pending", "shadow_pending"),
        after_cursor=None,
        include_ids=(),
    ):
        candidates = sorted(self.pending, key=lambda record: (record.created_at, record.id))
        return [
            record
            for record in candidates
            if (record.delivery_status in statuses or str(record.id) in include_ids)
            and (after_cursor is None or (record.created_at, record.id) > after_cursor)
        ][:page_limit]

    async def ended_cycles(self, cycle_ids):
        """Which of them a delivered terminal close is on record for."""
        return {
            signal.signal_uxid
            for signal, metadata in self.rows
            if signal.signal_uxid in cycle_ids
            and signal.position.action in TERMINAL_ACTIONS
            and metadata["delivery_status"] in ("sent", "shadow")
        }

    async def recent_exits(self, strategy, symbol, *, since):
        return []

    async def wider_level_cycles(self, strategy=None, symbol=None):
        return []

    async def newest_close_status(self, signal_uxid):
        closes = [
            metadata["delivery_status"]
            for signal, metadata in self.rows
            if signal.signal_uxid == signal_uxid and signal.position.action in TERMINAL_ACTIONS
        ]
        return closes[-1] if closes else None

    @staticmethod
    def recovery_context(row):
        return row.inputs.get("__qte_outbox__", {})

    async def get_delivery(self, delivery_id):
        return next((record for record in self.pending if str(record.id) == delivery_id), None)

    async def cycle_timeframes(self, cycle_ids):
        """The timeframe each staged signal was published on, by cycle id."""
        wanted = set(cycle_ids)
        return {
            signal.signal_uxid: signal.timeframe
            for signal, _ in self.rows
            if signal.signal_uxid in wanted and signal.timeframe
        }


class RecordingBus:
    def __init__(self):
        self.messages = []

    async def publish(self, subject, payload):
        self.messages.append((subject, payload))


async def test_failed_entry_delivery_does_not_create_a_ghost_live_cycle():
    runner = StrategyRunner(sink=FailedSink())
    runner.state = FakeState()
    runner.state.owner_id = runner.ownership.owner_id
    runner.ownership.acquired = True
    runner.signals = RecordingSignals()
    runner.bus = RecordingBus()
    factory = SignalFactory("DELIVERY_PROBE", timeframe="M15", token="test")
    slot = StrategySlot(ProbeStrategy(), "XAUUSD", factory)

    await runner.emit(
        slot,
        SignalIntent(action=SignalAction.LONG, price=2000.0, quantity=1.0, sl=1990.0),
        fallback_price=2000.0,
        moment=datetime(2026, 5, 1, tzinfo=UTC),
    )

    assert factory.open_cycle("XAUUSD") is None
    assert runner.signals.rows[0][1]["delivery_status"] == "failed"
    assert runner.bus.messages[0][1]["delivery"]["status"] == "failed"


# ── Position state is written twice and read back in order ───────────────
#
# Redis is the hot copy and Postgres the durable one. The failure this guards
# against is a re-provisioned cache reading as "flat": the runner would mint a
# second cycle against a position the broker is still carrying, and nothing
# would ever close the first.


class AcceptingSink:
    shadow_mode = False
    # Like the real sink: the process switch, read when asked.
    force_shadow_mode = property(lambda self: settings.broker.force_shadow_mode)
    transport = "nats"

    def __init__(self):
        self.delivery_ids = []

    def set_shadow_mode(self, enabled):
        self.shadow_mode = enabled

    async def send(self, signal, *, delivery_id=None):
        self.delivery_ids.append(delivery_id)
        return DeliveryResult(status="sent", transport="nats")


class FakeState:
    """The parts of RedisState the runner touches for cycle state."""

    def __init__(self, held: dict | None = None) -> None:
        self.held = dict(held or {})
        self.cleared: list[tuple[str, str]] = []
        self.flags = {}
        self.owner_id = None

    async def get_flag(self, flag_name, default=None):
        return self.flags.get(flag_name, default)

    async def set_flag(self, flag_name, flag_value):
        self.flags[flag_name] = flag_value

    async def claim_runner(self, owner_id):
        if self.owner_id is not None:
            return False
        self.owner_id = owner_id
        return True

    async def reclaim_runner(self, instance_token, owner_id):
        if self.owner_id is None or not self.owner_id.startswith(f"{instance_token}:"):
            return False
        self.owner_id = owner_id
        return True

    async def runner_owner(self):
        return self.owner_id

    async def owns_runner(self, owner_id):
        return self.owner_id == owner_id

    async def release_runner(self, owner_id):
        if self.owner_id != owner_id:
            return False
        self.owner_id = None
        return True

    async def get_open_position(self, strategy, symbol):
        return self.held.get((strategy, symbol))

    async def get_open_positions_for(self, strategy, symbol):
        held = self.held.get((strategy, symbol))
        return [held] if held is not None else []

    async def set_open_position(self, position):
        self.held[(position.strategy, position.symbol)] = position

    async def clear_open_cycle(self, strategy, symbol):
        self.held.pop((strategy, symbol), None)
        self.cleared.append((strategy, symbol))

    async def clear_open_position(self, strategy, symbol, signal_uxid):
        held = self.held.get((strategy, symbol))
        if held is not None and held.signal_uxid == signal_uxid:
            self.held.pop((strategy, symbol))
        self.cleared.append((strategy, symbol))


class FakePositions:
    """The same, for the ``open_positions`` table."""

    def __init__(self, held: dict | None = None) -> None:
        self.held = dict(held or {})
        self.cleared: list[tuple[str, str]] = []

    async def get(self, strategy, symbol):
        return self.held.get((strategy, symbol))

    async def list_for(self, strategy, symbol):
        held = self.held.get((strategy, symbol))
        return [held] if held is not None else []

    async def read_for(self, strategy, symbol):
        return await self.list_for(strategy, symbol)

    async def upsert(self, position):
        self.held[(position.strategy, position.symbol)] = position
        return True

    async def clear(self, strategy, symbol, signal_uxid=None):
        held = self.held.get((strategy, symbol))
        if held is not None and signal_uxid in (None, held.signal_uxid):
            self.held.pop((strategy, symbol))
        self.cleared.append((strategy, symbol))
        return True

    async def list_open(self, strategy=None):
        return [
            position
            for (held_strategy, _), position in self.held.items()
            if strategy is None or held_strategy == strategy
        ]


def _runner(state=None, positions=None, sink=None):
    runner = StrategyRunner(sink=sink or AcceptingSink())
    runner.signals = RecordingSignals()
    runner.bus = RecordingBus()
    runner.state = state or FakeState()
    runner.state.owner_id = runner.ownership.owner_id
    runner.ownership.acquired = True
    runner.positions = positions or FakePositions()
    return runner


def _slot() -> StrategySlot:
    factory = SignalFactory(
        "DELIVERY_PROBE",
        timeframe="M15",
        token="test",
        sizer=PositionSizer(capital=1000.0, risk_percent=3.0),
    )
    return StrategySlot(ProbeStrategy(), "XAUUSD", factory)


async def _enter(runner, slot, **kwargs):
    await runner.emit(
        slot,
        SignalIntent(
            action=SignalAction.LONG, price=2334.50, sl=2329.50, tp1_percent=30.0, **kwargs
        ),
        fallback_price=2334.50,
        moment=MOMENT,
    )


async def _close(runner, slot, action, price, **kwargs):
    await runner.emit(
        slot,
        SignalIntent(action=action, price=price, **kwargs),
        fallback_price=price,
        moment=MOMENT,
    )


async def test_a_delivered_entry_lands_in_both_redis_and_postgres():
    runner, slot = _runner(), _slot()
    await _enter(runner, slot)

    key = ("DELIVERY_PROBE", "XAUUSD")
    for store in (runner.state.held, runner.positions.held):
        assert store[key].signal_uxid == slot.factory.open_cycle("XAUUSD")
        assert store[key].remaining == pytest.approx(6.0)


async def test_a_partial_close_updates_both_stores_rather_than_clearing_them():
    runner, slot = _runner(), _slot()
    await _enter(runner, slot)
    await _close(runner, slot, SignalAction.TP1, 2345.0)

    key = ("DELIVERY_PROBE", "XAUUSD")
    assert runner.state.held[key].remaining == pytest.approx(4.2)
    assert runner.positions.held[key].remaining == pytest.approx(4.2)
    assert runner.state.cleared == []


async def test_a_terminal_close_clears_both_stores():
    runner, slot = _runner(), _slot()
    await _enter(runner, slot)
    await _close(runner, slot, SignalAction.TP2, 2350.0)

    assert runner.state.held == {}
    assert runner.positions.held == {}
    assert runner.state.cleared == runner.positions.cleared == [("DELIVERY_PROBE", "XAUUSD")]


async def test_a_tp1_taking_the_whole_entry_clears_the_cycle_like_any_other_exit():
    # The exit rule, end to end: TP1 is a partial by contract and an exit by
    # arithmetic, and only the second reading leaves the runner able to trade.
    runner, slot = _runner(), _slot()
    await _enter(runner, slot)
    await _close(runner, slot, SignalAction.TP1, 2345.0, quantity=6.0)

    assert slot.factory.open_cycle("XAUUSD") is None
    assert runner.state.held == {}
    assert runner.positions.held == {}


async def test_a_failed_delivery_persists_nothing_at_all():
    runner, slot = _runner(sink=FailedSink()), _slot()
    await _enter(runner, slot)

    assert runner.state.held == {}
    assert runner.positions.held == {}


class UnknownSink(AcceptingSink):
    async def send(self, signal, *, delivery_id=None):
        self.delivery_ids.append(delivery_id)
        return DeliveryResult(status="unknown", transport="nats", detail="ack timed out")


class UnwritableOutbox(RecordingSignals):
    async def stage_signal(self, signal, **delivery):
        return None


async def test_an_unknown_delivery_does_not_commit_and_blocks_the_pair():
    sink = UnknownSink()
    runner, slot = _runner(sink=sink), _slot()

    await _enter(runner, slot)

    assert slot.factory.open_cycle("XAUUSD") is None
    assert runner.state.held == {}
    assert runner.signals.rows[0][1]["delivery_status"] == "unknown"
    assert slot.key in runner.delivery.uncertain_pairs


async def test_a_signal_is_not_sent_when_the_durable_outbox_cannot_be_written():
    sink = AcceptingSink()
    runner, slot = _runner(sink=sink), _slot()
    runner.signals = UnwritableOutbox()

    await _enter(runner, slot)

    assert sink.delivery_ids == []
    assert slot.factory.open_cycle("XAUUSD") is None


class RecordingTelegram:
    """Stands in for the lifecycle notifier: records, sends nothing."""

    def __init__(self) -> None:
        self.noted = []
        self.drawn = []

    def note_signal(
        self, signal, *, delivery_id, delivery_status, transport, detail=None, draw_chart=True
    ):
        self.noted.append((signal.position.action, delivery_status, delivery_id, detail))
        self.drawn.append(draw_chart)


async def test_every_delivered_action_is_handed_to_the_telegram_notifier():
    """One queued update per action, so the cycle's message can be edited."""
    runner, slot = _runner(), _slot()
    runner.telegram = RecordingTelegram()

    await _enter(runner, slot)
    await _close(runner, slot, SignalAction.TP2, 2350.0)

    assert [(action, status) for action, status, _, _ in runner.telegram.noted] == [
        (SignalAction.LONG, "sent"),
        (SignalAction.TP2, "sent"),
    ]
    delivery_ids = [delivery_id for _, _, delivery_id, _ in runner.telegram.noted]
    assert len(set(delivery_ids)) == 2, "each action carries its own outbox id"


async def test_a_failed_delivery_is_reported_to_the_chat_with_its_reason():
    """The chat must show the action the broker refused, not hide it."""
    runner, slot = _runner(sink=FailedSink()), _slot()
    runner.telegram = RecordingTelegram()

    await _enter(runner, slot)

    [(action, status, _, detail)] = runner.telegram.noted
    assert (action, status, detail) == (SignalAction.LONG, "failed", "no ack")


# ── Restoring after a restart ────────────────────────────────────────────


def _held(**kwargs) -> OpenPosition:
    defaults = {
        "state_namespace": settings.state_scope.namespace,
        "signal_uxid": "9F2C4B7E18A3D605",
        "strategy": "DELIVERY_PROBE",
        "symbol": "XAUUSD",
        "action": SignalAction.LONG,
        "price": 2334.50,
        "quantity": 6.0,
        "remaining": 4.2,
    }
    return OpenPosition(**{**defaults, **kwargs})


async def test_boot_reads_the_cycle_out_of_redis():
    key = ("DELIVERY_PROBE", "XAUUSD")
    runner = _runner(state=FakeState({key: _held()}))
    slot = _slot()

    await runner.recovery.restore_position(slot)

    restored = slot.factory.open_position("XAUUSD")
    assert restored.signal_uxid == "9F2C4B7E18A3D605"
    assert restored.remaining == pytest.approx(4.2)


async def test_an_empty_cache_falls_back_to_the_table_and_re_seeds_it():
    # A flushed Redis is indistinguishable from "flat" without this.
    key = ("DELIVERY_PROBE", "XAUUSD")
    runner = _runner(state=FakeState(), positions=FakePositions({key: _held()}))
    slot = _slot()

    await runner.recovery.restore_position(slot)

    assert slot.factory.open_cycle("XAUUSD") == "9F2C4B7E18A3D605"
    assert runner.state.held[key].signal_uxid == "9F2C4B7E18A3D605"


async def test_nothing_stored_anywhere_means_the_slot_really_is_flat():
    runner, slot = _runner(), _slot()
    await runner.recovery.restore_position(slot)
    assert slot.factory.open_position("XAUUSD") is None


async def test_a_restored_runner_closes_the_position_at_the_size_that_is_left():
    key = ("DELIVERY_PROBE", "XAUUSD")
    runner = _runner(state=FakeState({key: _held()}))
    slot = _slot()
    await runner.recovery.restore_position(slot)

    await _close(runner, slot, SignalAction.SL, 2329.50)

    signal, _ = runner.signals.rows[0]
    assert signal.signal_uxid == "9F2C4B7E18A3D605"
    assert signal.position.quantity == pytest.approx(4.2)
    assert runner.state.held == {}


async def test_startup_replays_a_pending_signal_with_its_original_delivery_id():
    delivery_id = uuid.uuid4()
    source = _slot()
    intent = SignalIntent(action=SignalAction.LONG, price=2334.50, sl=2329.50)
    signal = source.factory.build(intent, symbol="XAUUSD", moment=MOMENT, commit=False)
    row = SimpleNamespace(
        namespace=settings.state_scope.namespace,
        id=delivery_id,
        created_at=datetime.now(UTC),
        strategy=signal.strategy,
        symbol=signal.symbol,
        payload=signal.to_envelope(),
        inputs={"__qte_outbox__": source.factory.pending_delivery_context("XAUUSD")},
        delivery_status="prepared",
        delivery_error=None,
        transport="nats",
        shadow=False,
    )
    sink = AcceptingSink()
    runner, slot = _runner(sink=sink), _slot()
    runner.signals = RecordingSignals([row])
    runner.slots = [slot]

    await runner.delivery.recover_pending_deliveries()

    assert sink.delivery_ids == [str(delivery_id)]
    assert slot.factory.open_cycle("XAUUSD") == signal.signal_uxid
    assert row.delivery_status == "sent"
    assert runner.state.held[("DELIVERY_PROBE", "XAUUSD")].applied_delivery_ids == [
        str(delivery_id)
    ]


async def test_a_pending_shadow_signal_cannot_turn_live_during_recovery():
    delivery_id = uuid.uuid4()
    source = _slot()
    signal = source.factory.build(
        SignalIntent(action=SignalAction.LONG, price=2334.50, sl=2329.50),
        symbol="XAUUSD",
        moment=MOMENT,
        commit=False,
    )
    row = SimpleNamespace(
        namespace=settings.state_scope.namespace,
        id=delivery_id,
        created_at=datetime.now(UTC),
        strategy=signal.strategy,
        symbol=signal.symbol,
        payload=signal.to_envelope(),
        inputs={"__qte_outbox__": source.factory.pending_delivery_context("XAUUSD")},
        delivery_status="pending",
        delivery_error=None,
        transport="nats",
        shadow=True,
    )
    sink = AcceptingSink()
    runner, slot = _runner(sink=sink), _slot()
    runner.signals = RecordingSignals([row])
    runner.slots = [slot]

    await runner.delivery.recover_pending_deliveries()

    assert sink.delivery_ids == []
    assert row.delivery_status == "pending"
    assert slot.factory.open_cycle("XAUUSD") is None
    assert slot.key in runner.delivery.uncertain_pairs


def test_replaying_the_same_partial_close_does_not_reduce_position_twice():
    factory = _slot().factory
    entry = factory.build(
        SignalIntent(action=SignalAction.LONG, price=2334.50, sl=2329.50),
        symbol="XAUUSD",
        moment=MOMENT,
        commit=False,
    )
    factory.commit(entry, delivery_id="entry-id")
    partial = factory.build(
        SignalIntent(action=SignalAction.TP1, price=2345.0),
        symbol="XAUUSD",
        moment=MOMENT,
        commit=False,
    )

    factory.commit(partial, delivery_id="partial-id")
    remaining = factory.open_position("XAUUSD").remaining
    factory.commit(partial, delivery_id="partial-id")

    assert factory.open_position("XAUUSD").remaining == remaining


@pytest.fixture(autouse=True)
def live_state_scope(monkeypatch):
    """Exercise broker paths with an explicitly selected live book and fake transports."""
    from qte_shared.config import settings

    monkeypatch.setattr(settings, "env", "prod")
    monkeypatch.setattr(settings.state_config, "execution_mode", "live")


class RecordingStatus:
    """Stands in for the service UP/DOWN announcement."""

    def __init__(self) -> None:
        self.announced: list[str] = []

    async def announce_started(self, details=None):
        self.announced.append("UP")

    async def announce_stopped(self, details=None, *, reason=None):
        self.announced.append("DOWN")

    async def aclose(self):
        pass

    def describe(self) -> str:
        return "test"


class RecordingEvents:
    """The audit trail, without a database behind it."""

    def __init__(self) -> None:
        self.recorded: list[str] = []
        self.details: list[dict] = []

    async def record_event(self, *, service, event, level="INFO", payload=None):
        self.recorded.append(event)
        self.details.append({"event": event, "level": level, "payload": payload})


class ClosingStub:
    """Anything the shutdown path only closes."""

    def __init__(self) -> None:
        self.closed = False

    async def close(self):
        self.closed = True

    async def stop(self, **keywords):
        self.closed = True

    async def aclose(self):
        self.closed = True


async def test_a_shutdown_tells_the_chat_the_service_went_down():
    """`make stop` has to produce a message, not just a quiet container exit."""
    runner = _runner()
    runner.ownership.acquired = False
    runner.events = RecordingEvents()
    runner.status = RecordingStatus()
    runner.bus = ClosingStub()
    runner.sink = ClosingStub()
    runner.telegram = ClosingStub()
    runner.telegram_errors = ClosingStub()
    runner.state = ClosingStub()

    await runner._close_resources(record_event=True)

    assert runner.events.recorded == ["stopped"]
    assert runner.status.announced == ["DOWN"]
    assert runner.telegram.closed and runner.telegram_errors.closed and runner.sink.closed


async def test_the_announcement_survives_a_chat_that_cannot_be_reached():
    """A Telegram outage must not stop a runner from shutting down."""

    class FailingStatus(RecordingStatus):
        async def announce_stopped(self, details=None, *, reason=None):
            raise RuntimeError("Bot API is unreachable")

    runner = _runner()
    runner.ownership.acquired = False
    runner.events = RecordingEvents()
    runner.status = FailingStatus()
    runner.bus = ClosingStub()
    runner.sink = ClosingStub()
    runner.telegram = ClosingStub()
    runner.telegram_errors = ClosingStub()
    runner.state = ClosingStub()

    await runner._close_resources(record_event=False)

    assert runner.sink.closed, "shutdown carried on past the failed announcement"


class OwnedState(ClosingStub):
    """State that records whether the shutdown released the ownership claim."""

    def __init__(self, owner_id) -> None:
        super().__init__()
        self.owner_id = owner_id
        self.released: list[str] = []

    async def release_runner(self, owner_id):
        self.released.append(owner_id)
        self.owner_id = None
        return True


def _shutdown_runner(sink=None):
    runner = _runner()
    runner.state = OwnedState(runner.ownership.owner_id)
    runner.events = RecordingEvents()
    runner.status = RecordingStatus()
    runner.bus = ClosingStub()
    runner.sink = sink or ClosingStub()
    runner.telegram = ClosingStub()
    runner.telegram_errors = ClosingStub()
    return runner


async def test_a_clean_shutdown_releases_the_ownership_claim():
    """The release is what lets the next container start without an operator."""
    runner = _shutdown_runner()

    await runner._close_resources(record_event=False)

    assert runner.state.released == [runner.ownership.owner_id]
    assert "ownership_retained" not in runner.events.recorded


async def test_a_failed_cleanup_keeps_the_claim_and_records_why(caplog):
    """Retaining the claim is deliberate; losing the reason with the container is not.

    The next start reports only that a claim is held. Without this the operator
    has nothing left to explain it: the container whose log carried the cleanup
    failure is gone by the time the refusal shows up.
    """

    class FailingSink(ClosingStub):
        async def stop(self, **keywords):
            raise RuntimeError("the broker client would not close")

    runner = _shutdown_runner(sink=FailingSink())

    with caplog.at_level(logging.WARNING):
        await runner._close_resources(record_event=False)

    assert runner.state.released == [], "a failed cleanup must not release the claim"
    retained = [entry for entry in runner.events.details if entry["event"] == "ownership_retained"]
    assert retained, "the retained claim left no audit row"
    assert retained[0]["level"] == "WARNING"
    assert retained[0]["payload"]["owner_id"] == runner.ownership.owner_id
    assert "qte-control owner clear" in caplog.text
