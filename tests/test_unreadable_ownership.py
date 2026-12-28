"""An ownership claim that cannot be read is not one that was lost.

A single dropped Redis connection used to stop the runner while its log said it
had skipped a pass. Now every caller waits for a reading, and nothing is decided
or sent until there is one. What did not change is pinned here as well: a claim
that is read and belongs to somebody else stops the runner at once.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError
from test_runner_catch_up import CandleStore, build_runner, completed_bars
from test_runner_delivery import FakeState, _enter, _runner, _slot

from qte_shared.config import settings
from qte_shared.models import SignalAction
from qte_shared.strategies.strategy_base import SignalIntent
from qte_strategy_engine.settings import RunnerSettings, runner_settings


@pytest.fixture(autouse=True)
def live_book_read_quickly(monkeypatch):
    monkeypatch.setattr(settings, "env", "prod")
    monkeypatch.setattr(settings.state_config, "execution_mode", "live")
    monkeypatch.setattr("qte_strategy_engine.ownership.OWNERSHIP_REREAD_SECONDS", 0.01)


class FlakyClaim:
    """Replaces a state's ``owns_runner``: unreadable while :attr:`is_down`."""

    def __init__(self, state: FakeState) -> None:
        self._read = state.owns_runner
        self.is_down = True
        self.failures = 0
        self.failures_left: int | None = None
        state.owns_runner = self

    async def __call__(self, owner_id: str) -> bool:
        await asyncio.sleep(0)
        if self.is_down and self.failures_left != 0:
            self.failures += 1
            if self.failures_left is not None:
                self.failures_left -= 1
            raise RedisConnectionError("Connection closed by server")
        return await self._read(owner_id)

    async def failed(self, times: int) -> None:
        async with asyncio.timeout(2):
            while self.failures < times:
                await asyncio.sleep(0.005)


def flat(runner, strategy_slot):
    return runner.emit(
        strategy_slot, SignalIntent(action=SignalAction.FLAT), 2340.0, datetime.now(UTC)
    )


def test_the_shipped_grace():
    assert RunnerSettings.model_fields["ownership_read_grace"].default == 60.0


async def test_one_failed_read_costs_the_sync_loop_nothing(monkeypatch):
    """Through the real ``sync_history``: a stand-in for it is what hid the fault."""
    candle_store = CandleStore(completed_bars(2))
    runner, strategy_slot, _ = build_runner(monkeypatch, candle_store)
    runner.slots.append(strategy_slot)
    candle_store.owner_id = runner.ownership.owner_id
    runner.ownership.acquired = True
    monkeypatch.setattr(runner_settings, "history_sync_interval", 0.01)
    claim = FlakyClaim(candle_store)
    claim.failures_left = 1

    loop_task = asyncio.create_task(runner.history.run_loop())
    try:
        async with asyncio.timeout(2):
            while not strategy_slot.buffer:
                await asyncio.sleep(0.01)
        assert claim.failures == 1
        assert not runner._stopping.is_set()
        assert not loop_task.done()
    finally:
        loop_task.cancel()
        await asyncio.gather(loop_task, return_exceptions=True)


async def test_an_exit_under_way_is_held_and_then_sent(caplog):
    runner, strategy_slot = _runner(), _slot()
    await _enter(runner, strategy_slot)
    claim = FlakyClaim(runner.state)

    leaving = asyncio.create_task(flat(runner, strategy_slot))
    await claim.failed(times=3)
    assert len(runner.sink.delivery_ids) == 1, "only the entry has gone out"
    assert len(runner.signals.pending) == 1, "and nothing was staged"
    assert runner.sink.shadow_mode is True
    assert not runner._stopping.is_set()

    claim.is_down = False
    with caplog.at_level(logging.INFO):
        await asyncio.wait_for(leaving, timeout=2)
    assert len(runner.sink.delivery_ids) == 2
    assert strategy_slot.factory.open_cycles("XAUUSD") == ()
    assert "ownership confirmed again" in caplog.text


async def test_a_send_already_marked_unknown_waits_for_the_claim(monkeypatch):
    """The last reading before the broker call is the one that counts."""
    runner, strategy_slot = _runner(), _slot()
    claim = FlakyClaim(runner.state)
    claim.is_down = False
    original_mark = runner.signals.mark_delivery

    async def lose_redis_after_marking(delivery_id, *, status, **delivery_fields):
        if status == "unknown":
            claim.is_down = True
        return await original_mark(delivery_id, status=status, **delivery_fields)

    monkeypatch.setattr(runner.signals, "mark_delivery", lose_redis_after_marking)
    entering = asyncio.create_task(_enter(runner, strategy_slot))
    await claim.failed(times=2)
    assert runner.sink.delivery_ids == []
    claim.is_down = False
    await asyncio.wait_for(entering, timeout=2)
    assert len(runner.sink.delivery_ids) == 1


@pytest.mark.parametrize(
    "configured,stored_before,stored_after,expected",
    [
        (False, None, None, False),
        (True, None, None, True),
        (True, False, False, False),
        (False, True, True, True),
        (False, False, True, True),
        (False, True, False, False),
    ],
    ids=[
        "never-stored-live",
        "never-stored-shadow",
        "stored-live",
        "stored-shadow",
        "switched-on-meanwhile",
        "switched-off-meanwhile",
    ],
)
async def test_the_forced_pause_ends_on_the_stored_switch(
    configured, stored_before, stored_after, expected
):
    runner = _runner()
    runner.ownership.configured_shadow_mode = configured
    if stored_before is not None:
        runner.state.flags["shadow_mode"] = stored_before
    await runner.refresh_shadow_mode()
    claim = FlakyClaim(runner.state)

    waiting = asyncio.create_task(runner.check_ownership())
    await claim.failed(times=2)
    assert runner.sink.shadow_mode is True
    if stored_after is not None:
        runner.state.flags["shadow_mode"] = stored_after
    claim.is_down = False
    await asyncio.wait_for(waiting, timeout=2)
    assert runner.sink.shadow_mode is expected


async def test_an_unreadable_switch_keeps_the_pause(monkeypatch):
    """Redis answers the claim but not the flag: not recovered yet."""
    runner = _runner()
    claim = FlakyClaim(runner.state)
    claim.failures_left = 1
    flag_reads = []
    original_flag = runner.state.get_flag

    async def flaky_flag(flag_name, default=None):
        flag_reads.append(runner.sink.shadow_mode)
        if len(flag_reads) < 3:
            raise RedisConnectionError("Connection closed by server")
        return await original_flag(flag_name, default)

    monkeypatch.setattr(runner.state, "get_flag", flaky_flag)
    await asyncio.wait_for(runner.check_ownership(), timeout=2)
    assert flag_reads == [True, True, True]
    assert runner.sink.shadow_mode is False


@pytest.mark.parametrize("grace", [0.0, 0.05])
async def test_a_claim_unreadable_past_the_grace_stops_the_runner(monkeypatch, caplog, grace):
    monkeypatch.setattr(runner_settings, "ownership_read_grace", grace)
    runner, strategy_slot = _runner(), _slot()
    await _enter(runner, strategy_slot)
    claim = FlakyClaim(runner.state)
    with pytest.raises(RedisConnectionError):
        await asyncio.wait_for(flat(runner, strategy_slot), timeout=2)
    assert runner._stopping.is_set()
    assert runner.sink.shadow_mode is True
    assert len(runner.sink.delivery_ids) == 1
    assert "QTE_RUNNER__OWNERSHIP_READ_GRACE" in caplog.text
    if grace == 0:
        assert claim.failures == 1


async def test_the_grace_starts_again_after_a_recovery():
    runner = _runner()
    outage_starts = []
    for _ in range(2):
        claim = FlakyClaim(runner.state)
        waiting = asyncio.create_task(runner.check_ownership())
        await claim.failed(times=2)
        outage_starts.append(runner.ownership.unreadable_since)
        claim.is_down = False
        await asyncio.wait_for(waiting, timeout=2)
        assert runner.ownership.unreadable_since is None
        await asyncio.sleep(0.05)
    assert outage_starts[1] > outage_starts[0]
    assert not runner._stopping.is_set()


async def test_a_claim_taken_during_the_outage_stops_the_runner_on_the_next_reading():
    runner, strategy_slot = _runner(), _slot()
    await _enter(runner, strategy_slot)
    claim = FlakyClaim(runner.state)
    leaving = asyncio.create_task(flat(runner, strategy_slot))
    await claim.failed(times=2)
    runner.state.owner_id = "OTHER_RUNNER"
    claim.is_down = False
    with pytest.raises(RuntimeError, match="no longer owns"):
        await asyncio.wait_for(leaving, timeout=2)
    assert runner._stopping.is_set()
    assert runner.sink.shadow_mode is True
    assert len(runner.sink.delivery_ids) == 1


async def test_a_stop_request_ends_the_wait(monkeypatch):
    monkeypatch.setattr("qte_strategy_engine.ownership.OWNERSHIP_REREAD_SECONDS", 60.0)
    runner = _runner()
    claim = FlakyClaim(runner.state)
    waiting = [asyncio.create_task(runner.check_ownership()) for _ in range(3)]
    await claim.failed(times=3)
    runner.request_stop()
    outcomes = await asyncio.wait_for(asyncio.gather(*waiting, return_exceptions=True), timeout=2)
    assert [type(outcome) for outcome in outcomes] == [RuntimeError] * 3
    assert runner.sink.shadow_mode is True


async def test_callers_waiting_together_all_go_on():
    runner = _runner()
    claim = FlakyClaim(runner.state)
    waiting = [asyncio.create_task(runner.check_ownership()) for _ in range(4)]
    await claim.failed(times=8)
    claim.is_down = False
    await asyncio.wait_for(asyncio.gather(*waiting), timeout=2)
    assert runner.sink.shadow_mode is False
    assert runner.ownership.unreadable_since is None
