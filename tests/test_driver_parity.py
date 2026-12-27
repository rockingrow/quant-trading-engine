"""Live and replay decide on the same candle that completes warm-up."""

from datetime import UTC, datetime, timedelta

import pytest
from test_runner_catch_up import CandleStore, DecisionRecorder, bar_at, build_runner, deliver_live

from qte_backtest.replay import BacktestEngine
from qte_shared.config import settings
from qte_shared.models import SignalAction
from qte_shared.strategies.sizing import PositionSizer
from qte_shared.strategies.strategy_base import SignalIntent, StrategyBase, candles_to_frame
from qte_shared.timeframes import bucket_close, timeframe_seconds
from qte_strategy_engine import decision as decision_module
from qte_strategy_engine import history_sync as history_module
from qte_strategy_engine import runner as runner_module
from qte_strategy_engine import weekend_sweep as sweep_module


@pytest.mark.parametrize("required_bars,extra_bars", [(1, 0), (1, 2), (3, 0), (3, 2), (5, 0)])
async def test_first_decision_and_benchmark_match_live_warmup(
    monkeypatch, required_bars, extra_bars
):
    monkeypatch.setattr(settings.market_data, "provider", "simulator")
    candles = [
        bar_at(datetime(2026, 1, 1, tzinfo=UTC) + timedelta(minutes=15 * offset))
        for offset in range(required_bars + extra_bars)
    ]

    class MarketClock(datetime):
        current_time = candles[0].open_time

        @classmethod
        def now(cls, timezone=None):
            return cls.current_time.astimezone(timezone)

    # The runner and the collaborators it delegates to read the clock; all of
    # them have to see the market's time.
    for clocked_module in (runner_module, history_module, decision_module, sweep_module):
        monkeypatch.setattr(clocked_module, "datetime", MarketClock)
    runner, strategy_slot, live_strategy = build_runner(
        monkeypatch, CandleStore([]), provider="simulator"
    )
    live_strategy.warmup = required_bars
    await runner.start()
    try:
        for candle in candles:
            MarketClock.current_time = candle.open_time + timedelta(minutes=15, seconds=1)
            await deliver_live(runner, candle)
    finally:
        await runner.stop()

    replay_strategy = DecisionRecorder()
    replay_strategy.warmup = required_bars
    replay_result = BacktestEngine(replay_strategy, symbol="XAUUSD").run(candles_to_frame(candles))
    expected = [candle.open_time for candle in candles[required_bars - 1 :]]
    assert strategy_slot.is_warm
    assert live_strategy.decided_on == replay_strategy.decided_on == expected
    assert replay_result.market.benchmark_from == expected[0]
    assert replay_result.market.benchmark_close == candles[required_bars - 1].close


def test_history_one_bar_short_of_warmup_is_rejected():
    strategy = DecisionRecorder()
    strategy.warmup = 3
    candles = [
        bar_at(datetime(2026, 1, 1, tzinfo=UTC) + timedelta(minutes=15 * offset))
        for offset in range(2)
    ]
    with pytest.raises(ValueError, match="warm-up"):
        BacktestEngine(strategy, symbol="XAUUSD").run(candles_to_frame(candles))


# ── What time a signal carries ───────────────────────────────────────────


class EntryOnEveryBar(StrategyBase):
    """Enters whenever it is flat, so every bar produces a payload to inspect."""

    name = "STAMP_PROBE"
    timeframe = "M15"
    warmup = 1

    def on_candle_closed(self, candles_frame, context):
        if context.open_uxid is not None:
            return None
        return SignalIntent(action=SignalAction.LONG, price=2000.0, sl=1990.0)


def test_a_signal_is_stamped_when_its_bar_closed_not_when_it_opened():
    """A bar is keyed by its open time, but the decision happens at its close.

    Stamping the open put a signal on the wire already one whole timeframe old.
    That is not cosmetic: the broker replays to a reconnecting worker only the
    signals younger than its retry window — 60 seconds by default — and the
    worker drops the rest as stale, so a missed M15 signal (900 seconds old at
    birth) could never be caught up. The live runner's half of this rule is
    pinned in ``test_weekend_flat`` against the same helper.
    """
    opens = [
        datetime(2026, 1, 2, 9, tzinfo=UTC) + timedelta(minutes=15 * offset) for offset in range(3)
    ]
    result = BacktestEngine(
        EntryOnEveryBar(),
        symbol="XAUUSD",
        timeframe="M15",
        starting_equity=10_000.0,
        default_quantity=0.1,
        sizer=PositionSizer(capital=10_000.0, risk_percent=1.0),
    ).run(candles_to_frame([bar_at(moment) for moment in opens]))

    entries = [signal for signal in result.signals if signal.position.action.is_entry]
    assert entries, "the probe should have entered"
    assert [signal.timestamp for signal in entries] == [
        bucket_close(signal_open, "M15") for signal_open in opens[: len(entries)]
    ]

    # The property the broker's replay window actually depends on: a signal is
    # current when its bar closes, not a timeframe behind.
    first = entries[0]
    assert (first.timestamp - opens[0]).total_seconds() == timeframe_seconds("M15")
    assert (bucket_close(opens[0], "M15") - first.timestamp).total_seconds() == 0
