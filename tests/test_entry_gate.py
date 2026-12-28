"""Executable spec for ``/entries`` and ``/weekend``.

The property everything rests on is asserted through the runner: a blocked
strategy opens nothing, and is otherwise untouched. It is still asked about every
bar and every one of its exits still leaves, which is what sets this apart from
``/prevent``. Then the bot half: the block is stored before anything is closed,
and nothing is closed unless the runner confirmed the block.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from aiogram.exceptions import TelegramNetworkError
from test_bar_gate import GateState, _bar
from test_bot_forecast import FakeMessage
from test_runner_delivery import AcceptingSink, FakePositions, RecordingSignals, _runner, _slot

from qte_bot import handlers, presenters
from qte_bot.engine_client import EngineClient
from qte_bot.pagination import PageStore
from qte_shared.entry_gate import ENTRY_GATE_FLAG, EntryGate
from qte_shared.models import SignalAction, TickEvent
from qte_shared.strategies.mapping import Pairing, SymbolMapping
from qte_shared.strategies.strategy_base import SignalIntent, StrategyBase
from qte_shared.timeframes import floor_to_bucket
from qte_strategy_engine.admission import ENTRY_GATE_REREAD_SECONDS

STRATEGY = "DELIVERY_PROBE"
OTHER = "OTHER_PROBE"
BAR_LENGTH = timedelta(minutes=15)

# ── The gate ──────────────────────────────────────────────────────────────


def test_the_two_scopes_do_not_undo_each_other():
    gate = EntryGate()
    assert not gate.blocks(STRATEGY)
    assert gate.switch_strategy(STRATEGY, blocked=True)
    assert not gate.switch_strategy(STRATEGY, blocked=True), "it was already so"
    assert gate.switch_weekend(enabled=True)
    assert gate.blocks(STRATEGY) and gate.blocks(OTHER)
    gate.switch_weekend(enabled=False)
    assert gate.blocks(STRATEGY) and not gate.blocks(OTHER)


def test_a_gate_survives_a_round_trip_and_a_malformed_one_blocks_nothing():
    gate = EntryGate(strategies={STRATEGY}, weekend=True)
    assert EntryGate.from_payload(gate.to_payload()) == gate
    for payload in (None, "weekend", 7, {"strategies": STRATEGY}, {"weekend": "yes"}):
        assert EntryGate.from_payload(payload) == EntryGate()


# ── Through the runner ────────────────────────────────────────────────────


class EagerStrategy(StrategyBase):
    """Enters whenever it is flat, and takes TP1 on the first bar it holds."""

    name = STRATEGY
    timeframe = "M15"
    warmup = 1
    max_history = 50

    def __init__(self) -> None:
        super().__init__()
        self.asked = 0

    def on_candle_closed(self, candles_frame, context):
        self.asked += 1
        return self._decide(context, SignalAction.TP1)

    def on_tick(self, price, context):
        return self._decide(context, SignalAction.TP2)

    @staticmethod
    def _decide(context, exit_action):
        if context.open_uxid:
            return SignalIntent(action=exit_action, price=2350.0, signal_uxid=context.open_uxid)
        return SignalIntent(action=SignalAction.LONG, price=2340.0, sl=2330.0, tp1_percent=30.0)


class RecordingEvents:
    def __init__(self) -> None:
        self.names: list[str] = []

    async def record_event(self, *, service, event, level="INFO", payload=None):
        self.names.append(event)


def _gated_runner(gate: EntryGate | None = None):
    state = GateState()
    if gate is not None:
        state.flags[ENTRY_GATE_FLAG] = gate.to_payload()
    runner = _runner(state=state, sink=AcceptingSink(), positions=FakePositions())
    runner.signals = RecordingSignals()
    runner.events = RecordingEvents()
    slot = _slot()
    slot.strategy = EagerStrategy()
    runner.slots = [slot]
    return runner, slot


async def _next_bar(runner, slot):
    opened = (
        slot.buffer[-1].open_time + BAR_LENGTH
        if slot.buffer
        else floor_to_bucket(datetime.now(UTC), "M15") - BAR_LENGTH
    )
    await runner.feed_candle_serialized(slot, _bar(opened))


def _open_cycles(slot):
    return list(slot.factory.open_cycles("XAUUSD"))


@pytest.mark.parametrize("gate", [EntryGate(strategies={STRATEGY}), EntryGate(weekend=True)])
async def test_a_blocked_strategy_is_asked_but_opens_nothing(gate):
    runner, slot = _gated_runner(gate)
    await _next_bar(runner, slot)
    assert slot.strategy.asked == 1
    assert _open_cycles(slot) == [] and runner.positions.held == {}
    assert runner.events.names == ["entry_refused_by_operator"]


async def test_another_strategy_s_block_changes_nothing():
    runner, slot = _gated_runner(EntryGate(strategies={OTHER}))
    await _next_bar(runner, slot)
    assert len(_open_cycles(slot)) == 1


async def test_an_open_position_is_still_managed_by_its_strategy():
    """The difference from ``/prevent``: the strategy's own TP1 still leaves."""
    runner, slot = _gated_runner()
    await _next_bar(runner, slot)
    entered = runner.positions.held[(STRATEGY, "XAUUSD")].remaining
    runner.state.flags[ENTRY_GATE_FLAG] = EntryGate(weekend=True).to_payload()

    await _next_bar(runner, slot)

    assert runner.positions.held[(STRATEGY, "XAUUSD")].remaining < entered


@pytest.mark.parametrize(
    "action",
    [action for action in SignalAction if not action.is_entry],
    ids=lambda each: each.value,
)
async def test_every_kind_of_exit_passes_the_gate(action):
    runner, slot = _gated_runner(EntryGate(strategies={STRATEGY}, weekend=True))
    delivered = []

    async def record(_slot, intent, _price, _moment):
        delivered.append(intent.action)

    runner.delivery.emit_intent = record
    await runner.emit(slot, SignalIntent(action=action), 2340.0, datetime.now(UTC))
    assert delivered == [action]


async def test_a_tick_entry_is_blocked_too():
    runner, slot = _gated_runner(EntryGate(weekend=True))
    slot.started = True
    candle = _bar(floor_to_bucket(datetime.now(UTC), "M15"))
    tick = {
        "symbol": "XAUUSD",
        "last": 2340.0,
        "ts": datetime.now(UTC).isoformat(),
        "origin": candle.origin.model_dump(mode="json"),
    }
    event = TickEvent.model_validate({"symbol": "XAUUSD", "tick": tick})
    await runner.decisions.on_tick_message(SimpleNamespace(data=event.model_dump_json().encode()))
    assert runner.events.names == ["entry_refused_by_operator"]
    assert _open_cycles(slot) == []


async def test_a_tick_strategy_is_refused_once_a_bar_in_the_audit_trail():
    runner, slot = _gated_runner(EntryGate(weekend=True))
    entry = SignalIntent(action=SignalAction.LONG, price=2340.0, sl=2330.0)
    slot.buffer.append(_bar(floor_to_bucket(datetime.now(UTC), "M15")))
    for _ in range(3):
        await runner.emit(slot, entry, 2340.0, datetime.now(UTC))
    assert runner.events.names == ["entry_refused_by_operator"]

    # Lifted within the same bar, with the control message missed: Redis is read
    # again once the gate in memory is a few seconds old.
    runner.state.flags[ENTRY_GATE_FLAG] = EntryGate().to_payload()
    await runner.emit(slot, entry, 2340.0, datetime.now(UTC))
    assert _open_cycles(slot) == []
    runner.admission._entry_gate_read_at -= ENTRY_GATE_REREAD_SECONDS
    await runner.emit(slot, entry, 2340.0, datetime.now(UTC))
    assert len(_open_cycles(slot)) == 1


async def test_a_flat_waits_for_an_entry_still_being_delivered():
    runner, slot = _gated_runner()
    delivering, accepted = asyncio.Event(), asyncio.Event()
    emit_intent = runner.delivery.emit_intent

    async def slow_entry(slot, intent, price, moment):
        if intent.action.is_entry:
            delivering.set()
            await accepted.wait()
        await emit_intent(slot, intent, price, moment)

    runner.delivery.emit_intent = slow_entry
    runner.recovery.orphan_positions = _no_orphans
    runner.recovery.orphan_wider_cycles = _no_orphans

    async def enter():
        async with slot.lock:
            await _next_bar(runner, slot)

    entering = asyncio.create_task(enter())
    await delivering.wait()
    flattening = asyncio.create_task(runner.control.flat_on_request({"everything": True}))
    await asyncio.sleep(0)
    accepted.set()
    await entering
    reply = await flattening
    assert len(reply["closed"]) == 1 and _open_cycles(slot) == []


async def _no_orphans(*_arguments):
    return []


async def test_a_flat_reports_an_entry_whose_delivery_is_unknown():
    """It is in no book, and the broker may have taken it all the same."""
    runner, slot = _gated_runner()
    runner.recovery.orphan_positions = _no_orphans
    runner.recovery.orphan_wider_cycles = _no_orphans
    runner.delivery.uncertain_pairs.add(slot.key)
    reply = await runner.control.flat_on_request({"everything": True})
    [refused] = reply["refused"]
    assert "unreconciled delivery" in refused["reason"] and reply["closed"] == []


async def test_a_busy_pair_holding_nothing_does_not_delay_a_close():
    runner, holding = _gated_runner()
    runner.recovery.orphan_positions = _no_orphans
    runner.recovery.orphan_wider_cycles = _no_orphans
    await _next_bar(runner, holding)
    busy = _slot()
    busy.symbol = "EURUSD"
    runner.slots = [busy, holding]
    async with busy.lock:
        flattening = asyncio.create_task(runner.control.flat_on_request({"everything": True}))
        for _ in range(50):
            await asyncio.sleep(0)
        assert _open_cycles(holding) == [] and not flattening.done()
    assert len((await flattening)["closed"]) == 1


@pytest.mark.parametrize(
    ("fault", "reason"),
    [
        ({"uncertain": True}, "unreconciled delivery"),
        ({"delivery_paused": True}, "shadow mode"),
        ({}, "still managed"),
    ],
)
def test_the_block_does_not_hide_a_fault_that_stops_the_exits(fault, reason):
    row = {"strategy": STRATEGY, "symbol": "XAUUSD", "warm": True, "entries_blocked": True}
    status = {"strategies": [{**row, **fault}], **fault}
    assert reason in "\n".join(presenters.runner_status(status).page_texts)


async def test_lifting_the_block_takes_effect_on_the_next_bar():
    runner, slot = _gated_runner(EntryGate(weekend=True))
    await _next_bar(runner, slot)
    runner.state.flags[ENTRY_GATE_FLAG] = EntryGate().to_payload()
    await _next_bar(runner, slot)
    assert len(_open_cycles(slot)) == 1


async def test_an_unreadable_redis_keeps_the_last_known_block():
    runner, slot = _gated_runner(EntryGate(weekend=True))
    await runner.refresh_entry_gate()

    async def refuse(*_arguments, **_keywords):
        raise RuntimeError("Redis is unreachable")

    runner.state.get_flag = refuse
    await runner.refresh_entry_gate()
    assert runner.context.entry_gate.weekend


async def test_status_says_the_pair_opens_nothing_and_why():
    runner, _slot_under_test = _gated_runner(EntryGate(strategies={STRATEGY}, weekend=True))
    status = await runner.control.status_payload()
    [reported] = status["strategies"]
    assert reported["entries_blocked"] is True and reported["ready"] is False
    shown = "\n".join(presenters.runner_status(status).page_texts)
    assert "Weekend mode is ON" in shown and "No new positions" in shown


# ── From the chat ─────────────────────────────────────────────────────────


class EngineBus:
    """The runner's control subject, noting what was stored when each request came."""

    def __init__(self, state: GateState) -> None:
        self.state = state
        self.silent: set[str] = set()
        #: The gate the runner still holds when its own read of Redis failed.
        self.held: dict | None = None
        self.asked: list[tuple[str, dict]] = []

    async def request(self, subject, payload, timeout=5.0):
        action = payload["action"]
        self.asked.append((action, dict(self.state.flags.get(ENTRY_GATE_FLAG) or {}), payload))
        if action in self.silent:
            raise TimeoutError
        if action == "status":
            return {"strategies": [{"strategy": STRATEGY}, {"strategy": OTHER}]}
        if action == "flat":
            closed = {"strategy": STRATEGY, "symbol": "XAUUSD", "signal_uxid": "A1"}
            return {"closed": [closed], "refused": []}
        return {"entry_gate": self.held or self.state.flags.get(ENTRY_GATE_FLAG)}


class Chat:
    """An operator's chat: type a command, then press what it offers."""

    def __init__(self) -> None:
        self.state = GateState()
        self.bus = EngineBus(self.state)
        self.engine = EngineClient(
            bus=self.bus, state=self.state, signals=object(), positions=object()
        )
        self.engine.open_positions = self._open_positions
        self.message = FakeMessage()

    async def _open_positions(self):
        return [{"strategy": STRATEGY}, {"strategy": STRATEGY}, {"strategy": OTHER}]

    async def entries(self, argument: str = "") -> None:
        asked = FakeMessage()
        command = SimpleNamespace(args=argument or None)
        await handlers.ask_entries(asked, command, self.engine, PageStore())
        [self.message] = asked.answers

    async def weekend(self) -> None:
        asked = FakeMessage()
        await handlers.ask_weekend(asked, self.engine, PageStore())
        [self.message] = asked.answers

    async def press(self, label: str) -> None:
        [callback_data] = [sent for text, sent in self.message.buttons.items() if label in text]
        await self.send(callback_data)

    async def send(self, callback_data: str) -> None:
        async def acknowledge(*_arguments, **_keywords):
            return None

        call = SimpleNamespace(
            data=callback_data,
            message=self.message,
            answer=acknowledge,
            from_user=SimpleNamespace(id=1),
        )
        handler = (
            handlers.choose_entries if callback_data.startswith("ent:") else handlers.choose_weekend
        )
        await handler(call, self.engine, PageStore())

    @property
    def stored(self) -> EntryGate:
        return EntryGate.from_payload(self.state.flags.get(ENTRY_GATE_FLAG))

    def flats(self) -> list[dict]:
        return [payload["scope"] for action, _, payload in self.bus.asked if action == "flat"]


@pytest.fixture
def chat(monkeypatch) -> Chat:
    monkeypatch.setattr(handlers, "Message", FakeMessage)
    return Chat()


async def test_a_strategy_is_blocked_and_its_positions_are_kept(chat):
    await chat.entries()
    assert len(chat.message.buttons) == 2
    await chat.press(STRATEGY)
    assert "Open now: 2" in chat.message.text and chat.stored == EntryGate()
    await chat.press("Block, keep")
    assert chat.stored == EntryGate(strategies={STRATEGY})
    assert chat.flats() == []
    assert presenters.OPEN_POSITIONS_STAY in chat.message.text


async def test_the_flat_covers_that_strategy_and_comes_after_the_block(chat):
    await chat.entries(STRATEGY.lower())
    await chat.press("FLAT")
    [(_, stored_then, payload)] = [entry for entry in chat.bus.asked if entry[0] == "flat"]
    assert stored_then["strategies"] == [STRATEGY]
    assert payload["scope"] == {"everything": False, "symbol": None, "strategy": STRATEGY}
    assert "Closed 1" in chat.message.answers[0].text


async def test_a_blocked_strategy_is_offered_only_its_release(chat):
    chat.state.flags[ENTRY_GATE_FLAG] = EntryGate(strategies={STRATEGY, OTHER}).to_payload()
    await chat.entries(STRATEGY)
    assert not any("Block" in label for label in chat.message.buttons)
    await chat.press("Allow")
    assert chat.stored == EntryGate(strategies={OTHER})


async def test_weekend_mode_is_switched_on_with_a_flat_and_off_again(chat):
    await chat.weekend()
    assert "Open now: 3" in chat.message.text
    await chat.press("FLAT")
    assert chat.stored.weekend
    assert chat.flats() == [{"everything": True, "symbol": None, "strategy": None}]
    await chat.weekend()
    await chat.press("off")
    assert not chat.stored.weekend and len(chat.flats()) == 1


async def test_cancelling_changes_nothing(chat):
    await chat.weekend()
    await chat.press("Cancel")
    await chat.entries(STRATEGY)
    await chat.press("Cancel")
    assert len(chat.message.buttons) == 2, "back at the list"
    assert ENTRY_GATE_FLAG not in chat.state.flags and chat.flats() == []


@pytest.mark.parametrize("broken", ["get_flag", "set_flag"])
async def test_a_block_that_cannot_be_stored_closes_nothing(chat, broken):
    await chat.weekend()

    async def refuse(*_arguments, **_keywords):
        raise RuntimeError("Redis is unreachable")

    setattr(chat.state, broken, refuse)
    await chat.press("FLAT")
    assert chat.message.text == presenters.NO_ENTRY_GATE and chat.flats() == []


async def test_a_block_no_runner_confirmed_is_kept_but_closes_nothing(chat):
    chat.bus.silent = {"set_entry_gate"}
    await chat.weekend()
    await chat.press("FLAT")
    assert chat.stored.weekend and chat.flats() == []
    assert "Nothing was closed" in chat.message.text


async def test_a_runner_still_holding_the_old_gate_is_not_a_confirmation(chat):
    chat.bus.held = EntryGate().to_payload()
    await chat.weekend()
    await chat.press("FLAT")
    assert chat.stored.weekend and chat.flats() == []
    assert "Nothing was closed" in chat.message.text


async def test_a_failed_progress_edit_does_not_cost_the_flat(chat):
    await chat.weekend()

    async def refuse(*_arguments, **_keywords):
        raise TelegramNetworkError(method=None, message="timed out")

    chat.message.edit_text = refuse
    await chat.press("FLAT")
    assert len(chat.flats()) == 1 and "Closed 1" in chat.message.answers[0].text


async def test_a_flat_without_an_answer_is_not_reported_as_done(chat):
    chat.bus.silent = {"flat"}
    await chat.weekend()
    await chat.press("FLAT")
    assert chat.message.answers[0].text == presenters.FLAT_UNCONFIRMED


async def test_a_silent_runner_still_leaves_the_mounted_strategies_to_block(chat):
    chat.bus.silent = {"status"}

    async def mounted():
        return [STRATEGY]

    chat.engine.mounted_strategy_names = mounted
    await chat.entries()
    assert "not answering" in chat.message.text and len(chat.message.buttons) == 1


async def test_a_silent_runner_with_no_mount_record_leaves_the_mapped_strategies(chat):
    async def mounted():
        return []

    async def mapping():
        return SymbolMapping(pairings=(Pairing(symbol="XAUUSD", strategy=STRATEGY),))

    chat.engine.mounted_strategy_names = mounted
    chat.engine.strategy_mapping = mapping
    await chat.entries()
    await chat.press(STRATEGY)
    chat.bus.silent = {"status", "set_entry_gate"}
    await chat.press("Block, keep")
    assert chat.stored.strategies == {STRATEGY}


async def test_an_unreadable_mapping_still_leaves_the_mounted_strategies(chat):
    async def mounted():
        return [STRATEGY]

    async def mapping():
        raise ValueError("not a table")

    chat.bus.silent = {"status"}
    chat.engine.mounted_strategy_names = mounted
    chat.engine.strategy_mapping = mapping
    assert await chat.engine.strategy_names() == ([STRATEGY], False)


async def test_a_button_for_a_strategy_that_is_gone_changes_nothing(chat):
    await chat.send("ent:block:gone")
    assert chat.message.text == handlers.STALE_BUTTON
    assert ENTRY_GATE_FLAG not in chat.state.flags


async def test_a_message_too_old_to_edit_acts_on_nothing(chat, monkeypatch):
    await chat.weekend()
    monkeypatch.setattr(handlers, "Message", int)
    await chat.press("Block, keep")
    assert ENTRY_GATE_FLAG not in chat.state.flags


@pytest.mark.parametrize(
    "wider, offered",
    [([], False), ([{"symbol": "XAUUSD", "strategy": OTHER}], True), (None, True)],
)
async def test_a_flat_is_offered_for_what_only_a_wider_risk_level_holds(
    chat, monkeypatch, wider, offered
):
    """Such a trade is in no table of open positions, and an unreadable one may exist."""

    async def nothing_open():
        return []

    async def wider_level_cycles():
        return wider

    async def known_names(_engine):
        return ["XAUUSD"], [STRATEGY], True

    monkeypatch.setattr(handlers, "_known_names", known_names)
    chat.engine.open_positions = nothing_open
    chat.engine.wider_level_cycles = wider_level_cycles
    asked = FakeMessage()
    await handlers.ask_flat(asked, SimpleNamespace(args="all"), chat.engine, PageStore())
    [answer] = asked.answers
    assert ("Nothing is open" in answer.text) is not offered
    assert ("wider risk level" in answer.text) is offered
