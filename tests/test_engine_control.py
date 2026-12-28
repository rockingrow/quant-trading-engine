"""Executable spec for the control actions the Telegram bot and CLI call.

Request/reply over NATS is the whole control plane in this repository — there
is no HTTP endpoint to test instead — so these go at the handlers directly,
with a message double standing in for the reply subject.

Two services answer: the runner (``status``, ``flat``, ``set_bar_gate``) and
ingestion (``status``, ``warmup``, ``flush``). What each must get right is the
same in both cases: answer only when asked, say plainly what it refused, and
never let a bad request through as a silent no-op.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

from test_runner_delivery import (
    AcceptingSink,
    FailedSink,
    FakeState,
    RecordingSignals,
    _runner,
    _slot,
)

from qte_shared.bar_gate import BAR_GATE_FLAG, BarGate
from qte_shared.config import settings
from qte_shared.models import Candle, SignalAction
from qte_shared.strategies.strategy_base import SignalIntent, StrategyBase

BAR_LENGTH = timedelta(minutes=15)
MOMENT = datetime(2026, 5, 1, tzinfo=UTC)


class ControlMessage:
    """The parts of a NATS message a control handler touches."""

    def __init__(self, payload: dict, *, reply: str = "reply.subject") -> None:
        self.data = json.dumps(payload).encode()
        self.reply = reply


class ReplyBus:
    """Captures what a handler publishes to the reply subject."""

    def __init__(self) -> None:
        self.messages: list[tuple[str, dict]] = []
        self.published: list[tuple[str, dict]] = []
        self.nc = self

    async def publish(self, subject, payload=None):
        # Two shapes meet here: the handler's reply (bytes, through ``nc``) and
        # the runner's own event publishes (a dict, through the bus).
        if isinstance(payload, bytes):
            self.messages.append((subject, json.loads(payload)))
        else:
            self.published.append((subject, payload))

    async def subscribe(self, subject, handler, queue: str = ""):
        return None

    async def close(self):
        return None


class ProbeStrategy(StrategyBase):
    name = "DELIVERY_PROBE"
    timeframe = "M15"
    warmup = 1
    max_history = 50

    def on_candle_closed(self, candles_frame, context):
        return None


def _bar(open_time: datetime, close: float = 2340.0) -> Candle:
    return Candle(
        origin=settings.state_scope.origin(),
        symbol="XAUUSD",
        timeframe="M15",
        open_time=open_time,
        open=close,
        high=close,
        low=close,
        close=close,
        tick_count=5,
    )


def _ready_runner(*, with_bar: bool = True):
    """A runner with one warm slot, a reply bus and nothing real behind it."""
    runner = _runner(state=FakeState(), sink=AcceptingSink())
    runner.signals = RecordingSignals()
    runner.bus = ReplyBus()
    slot = _slot()
    slot.strategy = ProbeStrategy()
    runner.slots = [slot]
    if with_bar:
        slot.buffer.append(_bar(MOMENT))
    return runner, slot


async def _ask(runner, payload: dict, *, reply: str = "reply.subject") -> dict | None:
    await runner._on_control_message(ControlMessage(payload, reply=reply))
    replies = [body for subject, body in runner.bus.messages if subject == reply]
    return replies[-1] if replies else None


# ── The runner: status ────────────────────────────────────────────────────


async def test_status_reports_every_slot_and_whether_it_can_decide():
    runner, slot = _ready_runner()

    answer = await _ask(runner, {"action": "status"})

    assert answer is not None
    assert answer["namespace"] == settings.state_scope.namespace
    [reported] = answer["strategies"]
    assert reported["strategy"] == "DELIVERY_PROBE"
    assert reported["symbol"] == "XAUUSD"
    assert reported["timeframe"] == "M15"
    assert reported["bars"] == 1 and reported["warmup"] == 1
    assert reported["warm"] is True
    assert reported["ready"] is True
    assert reported["open_cycles"] == []


async def test_status_says_why_a_cold_slot_is_not_ready():
    runner, _ = _ready_runner(with_bar=False)

    answer = await _ask(runner, {"action": "status"})

    [reported] = answer["strategies"]
    assert reported["warm"] is False and reported["ready"] is False
    assert reported["bars"] == 0


async def test_status_marks_a_paused_pair():
    runner, _ = _ready_runner()
    runner.state.flags[BAR_GATE_FLAG] = BarGate().prevent(symbol="XAUUSD").to_payload()

    answer = await _ask(runner, {"action": "status"})

    [reported] = answer["strategies"]
    assert reported["gated"] is True and reported["ready"] is False
    assert answer["gate"]["symbols"] == ["XAUUSD"]


async def test_status_marks_a_pair_an_unreconciled_delivery_is_blocking():
    runner, slot = _ready_runner()
    runner.delivery.uncertain_pairs.add(slot.key)

    answer = await _ask(runner, {"action": "status"})

    [reported] = answer["strategies"]
    assert reported["uncertain"] is True and reported["ready"] is False


async def test_a_broadcast_with_no_reply_subject_is_answered_with_nothing():
    """``set_shadow_mode`` is a fan-out; a status request is not."""
    runner, _ = _ready_runner()
    await runner._on_control_message(ControlMessage({"action": "status"}, reply=""))
    assert runner.bus.messages == []


async def test_an_unknown_action_changes_nothing_and_says_so():
    # Answered rather than ignored: a silent request reads as "no runner
    # answered" to a caller that waits out its timeout.
    runner, _ = _ready_runner()
    answer = await _ask(runner, {"action": "reboot"})
    assert "unknown action" in answer["control_error"]
    assert "flat" in answer["actions"]


async def test_an_unparseable_message_is_answered_with_an_error():
    runner, _ = _ready_runner()
    message = ControlMessage({"action": "status"})
    message.data = b"{not json"
    await runner._on_control_message(message)
    [(_, answer)] = runner.bus.messages
    assert "not valid JSON" in answer["control_error"]


# ── The runner: the bar gate ──────────────────────────────────────────────


async def test_set_bar_gate_rereads_the_stored_flag_rather_than_trusting_the_message():
    """The caller stored it; a delayed broadcast must not overwrite a newer one."""
    runner, _ = _ready_runner()
    runner.state.flags[BAR_GATE_FLAG] = BarGate().prevent(everything=True).to_payload()

    answer = await _ask(runner, {"action": "set_bar_gate", "gate": {"everything": False}})

    assert answer["gate"]["everything"] is True
    assert runner._bar_gate.blocks(symbol="ANY", strategy="ANY")


# ── The runner: FLAT ──────────────────────────────────────────────────────


async def _open_a_cycle(runner, slot) -> str:
    await runner.emit(
        slot,
        SignalIntent(action=SignalAction.LONG, price=2334.50, sl=2329.50),
        fallback_price=2334.50,
        moment=MOMENT,
    )
    cycles = slot.factory.open_cycles(slot.symbol)
    assert cycles, "the probe never opened a cycle"
    return cycles[-1]


async def test_flat_closes_the_named_symbol_and_reports_the_cycle():
    runner, slot = _ready_runner()
    uxid = await _open_a_cycle(runner, slot)

    answer = await _ask(runner, {"action": "flat", "scope": {"symbol": "xauusd"}})

    assert [row["signal_uxid"] for row in answer["closed"]] == [uxid]
    assert answer["refused"] == []
    assert slot.factory.open_cycles(slot.symbol) == ()


async def test_flat_closes_by_strategy_name_too():
    runner, slot = _ready_runner()
    await _open_a_cycle(runner, slot)

    answer = await _ask(runner, {"action": "flat", "scope": {"strategy": "DELIVERY_PROBE"}})

    assert len(answer["closed"]) == 1


async def test_flat_on_everything_closes_what_is_open():
    runner, slot = _ready_runner()
    await _open_a_cycle(runner, slot)

    answer = await _ask(runner, {"action": "flat", "scope": {"everything": True}})

    assert len(answer["closed"]) == 1


async def test_flat_goes_out_as_an_ordinary_flat_signal():
    """No second delivery route: the outbox and the audit see a normal exit."""
    runner, slot = _ready_runner()
    await _open_a_cycle(runner, slot)

    await _ask(runner, {"action": "flat", "scope": {"everything": True}})

    entry_signal, flat_signal = (row[0] for row in runner.signals.rows)
    assert entry_signal.position.action is SignalAction.LONG
    assert flat_signal.position.action is SignalAction.FLAT
    # The FLAT names the cycle it closes, which is what lets the broker group
    # the whole trade and what the factory refuses to go without.
    assert flat_signal.signal_uxid == entry_signal.signal_uxid
    # And it is labelled, so the audit trail distinguishes an operator's close
    # from a strategy's exit and from the weekend flat.
    reasons = [payload.get("reason") for _, payload in runner.bus.published]
    assert reasons[-1] == "MANUAL_FLAT"


async def test_flat_closes_a_cycle_whose_strategy_is_no_longer_mapped():
    """The book is the authority, not the slots this runner happens to hold.

    A strategy unmapped while it still held a position leaves a row no factory
    knows about. Skipping it is what let ``/flat`` answer "nothing was open"
    while ``/positions`` kept listing the trade and the broker heard nothing.
    """
    runner, slot = _ready_runner()
    uxid = await _open_a_cycle(runner, slot)
    runner.slots.clear()

    answer = await _ask(runner, {"action": "flat", "scope": {"everything": True}})

    assert [row["signal_uxid"] for row in answer["closed"]] == [uxid]
    assert answer["refused"] == []
    flat_signal = runner.signals.rows[-1][0]
    assert flat_signal.position.action is SignalAction.FLAT
    assert flat_signal.signal_uxid == uxid
    assert flat_signal.timeframe == "15"
    assert await runner.positions.list_open() == []


async def test_flat_on_an_unmapped_strategy_keeps_the_row_when_the_broker_refuses(monkeypatch):
    """A book that forgot a position the broker may still carry is worse."""
    # A live book: a paper one never reaches the sink, so a refusal needs one.
    monkeypatch.setattr(settings, "env", "prod")
    monkeypatch.setattr(settings.state_config, "execution_mode", "live")
    runner, slot = _ready_runner()
    uxid = await _open_a_cycle(runner, slot)
    runner.slots.clear()
    runner.sink = FailedSink()

    answer = await _ask(runner, {"action": "flat", "scope": {"everything": True}})

    assert answer["closed"] == []
    assert [row["signal_uxid"] for row in answer["refused"]] == [uxid]
    assert "failed" in answer["refused"][0]["reason"]
    assert [position.signal_uxid for position in await runner.positions.list_open()] == [uxid]


async def test_flat_on_an_unmapped_strategy_keeps_the_row_when_the_outbox_cannot_mark_it():
    """A cleared book against an unmarked outbox row is unrecoverable.

    No slot drives the pair, so the retry loop can never reconcile the row it
    would be left with -- the position has to stay until something can.
    """
    runner, slot = _ready_runner()
    uxid = await _open_a_cycle(runner, slot)
    runner.slots.clear()

    async def failing_mark(delivery_id, *, status, error=None):
        return False

    runner.signals.mark_delivery = failing_mark

    answer = await _ask(runner, {"action": "flat", "scope": {"everything": True}})

    assert answer["closed"] == []
    assert "outbox" in answer["refused"][0]["reason"]
    assert [position.signal_uxid for position in await runner.positions.list_open()] == [uxid]


async def test_flat_reports_a_malformed_row_instead_of_losing_the_whole_reply():
    """One row the broker's schema cannot express must not abort the request.

    The operator would lose the report of every cycle already closed and could
    not tell which half of the ``/flat`` took effect.
    """
    runner, slot = _ready_runner()
    uxid = await _open_a_cycle(runner, slot)
    runner.slots.clear()
    stored = (await runner.positions.list_open())[0]
    # A price no broker payload accepts: `PositionBlock` forbids non-finite
    # numbers, and the model validates on construction.
    object.__setattr__(stored, "price", float("inf"))

    answer = await _ask(runner, {"action": "flat", "scope": {"everything": True}})

    assert answer["closed"] == []
    assert [row["signal_uxid"] for row in answer["refused"]] == [uxid]
    assert "broker payload" in answer["refused"][0]["reason"]


async def test_flat_on_an_unmapped_strategy_reports_a_remaining_size_of_zero_as_zero():
    """``or None`` would say "size unknown" where the book says "none left"."""
    runner, slot = _ready_runner()
    await _open_a_cycle(runner, slot)
    runner.slots.clear()
    stored = (await runner.positions.list_open())[0]
    object.__setattr__(stored, "remaining", 0.0)

    await _ask(runner, {"action": "flat", "scope": {"everything": True}})

    assert runner.signals.rows[-1][0].position.quantity == 0.0


async def test_flat_on_an_unmapped_strategy_needs_the_timeframe_of_its_cycle():
    """No timeframe, no truthful payload — said plainly instead of guessed."""
    runner, slot = _ready_runner()
    uxid = await _open_a_cycle(runner, slot)
    runner.slots.clear()
    runner.signals.rows.clear()

    answer = await _ask(runner, {"action": "flat", "scope": {"everything": True}})

    assert answer["closed"] == []
    assert "timeframe" in answer["refused"][0]["reason"]
    assert [position.signal_uxid for position in await runner.positions.list_open()] == [uxid]


async def test_flat_leaves_a_pair_that_is_not_in_scope_alone():
    runner, slot = _ready_runner()
    await _open_a_cycle(runner, slot)

    answer = await _ask(runner, {"action": "flat", "scope": {"symbol": "EURUSD"}})

    assert answer == {"closed": [], "refused": []}
    assert slot.factory.open_cycles(slot.symbol)


async def test_flat_without_a_scope_is_refused_rather_than_read_as_everything():
    runner, slot = _ready_runner()
    await _open_a_cycle(runner, slot)

    answer = await _ask(runner, {"action": "flat", "scope": {}})

    assert "scope" in answer["error"]
    assert slot.factory.open_cycles(slot.symbol), "nothing was closed"


async def test_flat_refuses_a_pair_whose_delivery_is_unreconciled():
    runner, slot = _ready_runner()
    await _open_a_cycle(runner, slot)
    runner.delivery.uncertain_pairs.add(slot.key)

    answer = await _ask(runner, {"action": "flat", "scope": {"everything": True}})

    assert answer["closed"] == []
    [refusal] = answer["refused"]
    assert "unreconciled" in refusal["reason"]
    assert slot.factory.open_cycles(slot.symbol), "the cycle is still open"


async def test_a_cycle_that_is_still_open_afterwards_is_reported_not_claimed():
    """The reply says what actually happened, not what was attempted.

    A delivery that never completes leaves the cycle open -- the factory only
    commits a transition the broker took -- and the operator has to be told
    that, because the next thing they do depends on it.
    """
    runner, slot = _ready_runner()
    await _open_a_cycle(runner, slot)
    slot.factory.commit = lambda *arguments, **keywords: None

    answer = await _ask(runner, {"action": "flat", "scope": {"everything": True}})

    assert answer["closed"] == []
    [refusal] = answer["refused"]
    assert refusal["reason"] == "the close was not delivered"
    assert slot.factory.open_cycles(slot.symbol), "the cycle is still open"


# ── Audit fixes: an empty window, the tick path, the mirror ─────────────


async def test_flat_closes_a_restored_cycle_before_any_bar_has_arrived():
    """After a restart over a weekend the window can be empty; /flat still works.

    The audit price falls back to the entry's, as it does for stale and orphan
    closes; a FLAT carries no level to the broker.
    """
    runner, slot = _ready_runner()
    uxid = await _open_a_cycle(runner, slot)
    slot.buffer.clear()

    answer = await _ask(runner, {"action": "flat", "scope": {"everything": True}})

    assert [row["signal_uxid"] for row in answer["closed"]] == [uxid]
    flat_signal = runner.signals.rows[-1][0]
    assert flat_signal.position.action is SignalAction.FLAT
    assert flat_signal.position.price == 2334.50


async def test_a_prevented_pair_is_not_asked_about_ticks():
    from types import SimpleNamespace

    from qte_shared.models import Tick, TickEvent

    runner, slot = _ready_runner()
    slot.started = True
    ticks_seen: list[float] = []
    slot.strategy.on_tick = lambda price, context: ticks_seen.append(price)

    def tick_message(price: float):
        tick = Tick(
            symbol="XAUUSD",
            ts=datetime.now(UTC),
            last=price,
            origin=settings.state_scope.origin(),
        )
        event = TickEvent(symbol="XAUUSD", tick=tick)
        return SimpleNamespace(data=event.model_dump_json().encode())

    runner._bar_gate = BarGate().prevent(symbol="XAUUSD")
    await runner.decisions.on_tick_message(tick_message(2341.0))
    assert ticks_seen == []

    runner._bar_gate = BarGate()
    await runner.decisions.on_tick_message(tick_message(2342.0))
    assert ticks_seen == [2342.0]


async def test_a_failed_mirror_publish_does_not_stop_the_next_intent():
    runner, slot = _ready_runner()

    class MirrorDown(ReplyBus):
        async def publish(self, subject, payload=None):
            raise ConnectionError("QTE NATS is down")

    runner.bus = MirrorDown()
    uxid = await _open_a_cycle(runner, slot)
    await runner.flatten_cycle(slot, uxid, 2340.0, MOMENT, reason="MANUAL_FLAT")

    actions = [row[0].position.action for row in runner.signals.rows]
    assert actions == [SignalAction.LONG, SignalAction.FLAT]
    assert slot.factory.open_cycles(slot.symbol) == ()
