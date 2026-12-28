"""The same entry at risk levels 1 to 5 (:mod:`qte_shared.strategies.risk_levels`)."""

from datetime import UTC, datetime
from pathlib import Path

import pandas as pd
import pytest

from qte_backtest import runner as backtest_runner
from qte_shared.config import settings
from qte_shared.models import SignalAction
from qte_shared.strategies.risk_levels import RISK_LEVELS
from qte_shared.strategies.signal_factory import SignalFactory
from qte_shared.strategies.sizing import PositionSizer
from qte_shared.strategies.strategy_base import SignalIntent

MOMENT = datetime(2026, 5, 1, 10, 0, tzinfo=UTC)


def _sizer(**overrides) -> PositionSizer:
    return PositionSizer(**{"capital": 1000.0, "risk_percent": 4.0, **overrides})


def _entry(action=SignalAction.LONG, **overrides) -> SignalIntent:
    fields = {"price": 2334.5, "sl": 2329.5, "tp": 2345.0, **overrides}
    return SignalIntent(action=action, **fields)


def _build(intent: SignalIntent | None = None, *, risk_level=None, **sizer):
    factory = SignalFactory("PROBE", timeframe="M15", sizer=_sizer(**sizer), risk_level=risk_level)
    return factory.build(intent or _entry(), symbol="XAUUSD", moment=MOMENT).position


def test_the_default_keeps_its_fields_and_is_repeated_exactly_as_its_level():
    position = _build()
    assert (position.sl, position.tp, position.quantity) == (2329.5, 2345.0, 8.0)
    assert set(position.risk_levels) == {str(level) for level in RISK_LEVELS}
    default = position.risk_levels["4"]
    assert (default.sl, default.tp, default.quantity) == (2329.5, 2345.0, 8.0)


@pytest.mark.parametrize(
    ("level", "stop", "target", "quantity"),
    [
        ("1", 2332.0, 2339.75, 4.0),
        ("2", 2330.964, 2341.925, 5.656),
        ("5", 2328.91, 2346.239, 8.9445),
    ],
)
def test_a_level_moves_bracket_and_size(level, stop, target, quantity):
    offered = _build().risk_levels[level]
    assert offered.price == 2334.5
    assert offered.sl == pytest.approx(stop, abs=1e-3)
    assert offered.tp == pytest.approx(target, abs=1e-3)
    assert offered.quantity == pytest.approx(quantity, abs=2e-3)
    assert offered.risk_percent == float(level)


@pytest.mark.parametrize("action", [SignalAction.LONG, SignalAction.SHORT])
@pytest.mark.parametrize("default_risk", [0.5, 2.5, 3.0, 5.0])
def test_every_level_risks_its_percent_and_widens_with_it(action, default_risk):
    side = 1 if action is SignalAction.LONG else -1
    intent = _entry(action, sl=2334.5 - 5 * side, tp=None, tp1=2334.5 + 5 * side)
    intent.tp2 = 2334.5 + 10 * side
    levels = _build(intent, risk_percent=default_risk).risk_levels
    distances = []
    for name, level in levels.items():
        stop_distance = (level.price - level.sl) * side
        # Rounded down to the quantity step, so never above the level's own risk.
        money = stop_distance * level.quantity
        assert money <= int(name) * 10 + 1e-6
        assert money == pytest.approx(int(name) * 10, rel=1e-3)
        assert (level.tp2 - level.price) * side == pytest.approx(2 * stop_distance, abs=3e-3)
        distances.append(stop_distance)
    assert distances == sorted(distances) and distances[0] > 0


def test_the_exponent_decides_between_size_and_bracket():
    size_only = _build(level_exponent=0.0).risk_levels["1"]
    assert (size_only.sl, size_only.quantity) == (2329.5, 2.0)
    bracket_only = _build(level_exponent=1.0).risk_levels["1"]
    assert (bracket_only.sl, bracket_only.quantity) == (2333.25, 8.0)


def test_the_account_ceiling_caps_every_level():
    levels = _build(risk_percent=2.0, level_ceiling=3.0).risk_levels
    assert levels["5"] == levels["4"] == levels["3"]
    assert levels["5"].risk_percent == 3.0


def test_a_level_too_small_to_trade_is_left_out_and_the_entry_still_goes():
    position = _build(precision=0, capital=130.0)
    # 1% of 130 over a 2.5 stop is about half a unit.
    assert "1" not in position.risk_levels
    assert position.risk_levels["5"].quantity >= 1


def test_a_level_without_a_bracket_of_its_own_is_offered_on_the_default_one():
    # Left out, a worker would size it at a raw 5%, past the ceiling it cannot know.
    intent = _entry(SignalAction.SHORT, price=10.0, sl=11.0, tp=1.0)
    levels = _build(intent, risk_percent=1.0, level_ceiling=3.0).risk_levels
    assert set(levels) == {"1", "2", "3", "4", "5"}
    assert (levels["5"].sl, levels["5"].tp) == (11.0, 1.0)
    assert (levels["5"].risk_percent, levels["5"].quantity) == (3.0, 30.0)


@pytest.mark.parametrize("exponent", [0.0, 0.5, 1.0])
def test_every_level_above_the_default_is_offered_within_the_ceiling(exponent):
    """The levels a worker could overshoot the ceiling with are never missing."""
    for entry_price, stop in ((10.0, 11.0), (2334.5, 2334.6), (0.5, 0.95)):
        intent = _entry(SignalAction.SHORT, price=entry_price, sl=stop, tp=entry_price / 50)
        levels = _build(
            intent, risk_percent=1.5, level_ceiling=3.5, level_exponent=exponent, precision=2
        ).risk_levels
        assert {"2", "3", "4", "5"} <= set(levels)
        assert all(level.risk_percent <= 3.5 for level in levels.values())


@pytest.mark.parametrize(
    ("default_risk", "stop"),
    [(3.0, 2328.045), (5.0, None)],
)
def test_a_cycle_remembers_its_widest_level_when_that_is_wider(default_risk, stop):
    factory = SignalFactory("PROBE", timeframe="M15", sizer=_sizer(risk_percent=default_risk))
    factory.build(_entry(), symbol="XAUUSD", moment=MOMENT)
    held = factory.open_position("XAUUSD")
    assert held.widest_sl == (None if stop is None else pytest.approx(stop, abs=1e-3))
    assert held.sl == 2329.5


def test_small_prices_keep_their_digits():
    level = _build(_entry(price=1.08234, sl=1.08134, tp=1.08434)).risk_levels["1"]
    assert level.sl == pytest.approx(1.08184, abs=1e-6)


def test_a_close_and_an_unsizeable_entry_carry_none():
    factory = SignalFactory("PROBE", timeframe="M15", sizer=_sizer())
    factory.build(_entry(), symbol="XAUUSD", moment=MOMENT)
    close = factory.build(
        SignalIntent(action=SignalAction.TP, price=2345.0), symbol="XAUUSD", moment=MOMENT
    )
    assert close.position.risk_levels is None


def test_a_replay_at_a_level_trades_its_bracket_and_scales_the_closes():
    factory = SignalFactory("PROBE", timeframe="M15", sizer=_sizer(), risk_level=1)
    intent = _entry(quantity=2.0)
    entry = factory.build(intent, symbol="XAUUSD", moment=MOMENT).position
    assert (entry.sl, entry.tp, entry.quantity, entry.risk_percent) == (2332.0, 2339.75, 4.0, 1.0)
    # The intent is what the replay fills from.
    assert (intent.sl, intent.quantity) == (2332.0, 4.0)
    half = SignalIntent(action=SignalAction.TP1, price=2337.0, quantity=1.0)
    close = factory.build(half, symbol="XAUUSD", moment=MOMENT).position
    assert (close.quantity, close.risk_percent) == (2.0, 1.0)


def test_a_replay_trades_the_default_bracket_where_a_worker_would():
    intent = _entry(SignalAction.SHORT, price=10.0, sl=11.0, tp=1.0)
    entry = _build(intent, risk_level=5, risk_percent=1.0)
    assert (entry.sl, entry.tp, entry.risk_percent, entry.quantity) == (11.0, 1.0, 5.0, 50.0)


async def test_a_persisted_run_states_its_risk_level(monkeypatch, tmp_path):
    recorded = []

    class RecordingRepository:
        async def record_backtest(self, **row):
            recorded.append(row)

    bar_times = pd.date_range("2026-01-05", periods=400, freq="15min", tz="UTC")
    close = [2000.0 + (index % 40) for index in range(len(bar_times))]
    frame = pd.DataFrame({"open": close, "close": close, "volume": 1.0}, index=bar_times)
    frame["high"], frame["low"] = frame["close"] + 2, frame["close"] - 2
    frame.index.name = "open_time"
    history = tmp_path / "history.parquet"
    frame.to_parquet(history)
    monkeypatch.setattr(backtest_runner, "BacktestRepository", RecordingRepository)
    monkeypatch.setattr(settings.postgres, "enabled", True)
    for level in (None, 5):
        await backtest_runner.run_backtest(
            backtest_runner.BacktestRequest(
                strategy="QTE_EXAMPLE_EMA_ATR",
                symbol="XAUUSD",
                timeframe="M15",
                history_file=history,
                risk_level=level,
                persist=True,
                update_strategy_document=False,
            ),
            strategies_dir=Path(__file__).parents[1] / "examples" / "__strategies__",
        )
    assert [row["metrics"]["risk_level"] for row in recorded] == [None, 5]


def test_a_replay_refuses_an_entry_its_level_cannot_trade():
    with pytest.raises(ValueError, match="risk level 1"):
        _build(risk_level=1, precision=0, capital=130.0)
    with pytest.raises(ValueError, match="risk_level must be one of"):
        SignalFactory("PROBE", risk_level=6)


def test_the_mapping_sets_the_exponent_and_it_stays_off_the_payload(monkeypatch):
    monkeypatch.setattr(settings.account, "max_risk_percent", 4.5)
    params = {"risk_percent": 3.0, "risk_level_exponent": 1}
    sizer = PositionSizer.from_settings(params)
    assert (sizer.level_exponent, sizer.level_ceiling) == (1.0, 4.5)
    assert PositionSizer.from_settings({}).level_exponent == 0.5
    signal = SignalFactory("PROBE", inputs=params).build(_entry(), symbol="XAUUSD", moment=MOMENT)
    assert "risk_level_exponent" not in signal.inputs


@pytest.mark.parametrize("unusable", [-0.1, 1.1, "half", True, float("nan")])
def test_an_unusable_exponent_stops_the_pair(unusable):
    with pytest.raises(ValueError, match="risk_level_exponent"):
        PositionSizer.from_settings({"risk_level_exponent": unusable})
