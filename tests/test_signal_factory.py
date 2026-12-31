from datetime import UTC, datetime

import pytest

from qte_shared.config import settings
from qte_shared.models import SignalAction, is_valid_uxid
from qte_shared.strategies.signal_factory import BracketPolicy, SignalFactory
from qte_shared.strategies.sizing import PositionSizer
from qte_shared.strategies.strategy_base import SignalIntent

NOW = datetime(2026, 5, 1, 10, 0, tzinfo=UTC)


def _factory(**kwargs) -> SignalFactory:
    return SignalFactory("MT5_GOLD_SCALP", timeframe="M15", token="tok", **kwargs)


def test_entry_mints_a_cycle_and_the_close_reuses_it():
    # Getting this wrong makes the broker render an exit as a separate trade.
    factory = _factory()
    entry = factory.build(
        SignalIntent(action=SignalAction.LONG, price=2000.0, quantity=1.0, sl=1990.0),
        symbol="XAUUSD",
        moment=NOW,
    )
    close = factory.build(
        SignalIntent(action=SignalAction.TP1, price=2010.0, quantity=0.5),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert is_valid_uxid(entry.signal_uxid)
    assert close.signal_uxid == entry.signal_uxid


def test_a_terminal_close_releases_the_cycle():
    factory = _factory()
    factory.build(
        SignalIntent(action=SignalAction.LONG, price=2000.0, quantity=1.0, sl=1990.0),
        symbol="XAUUSD",
        moment=NOW,
    )
    closed = factory.build(
        SignalIntent(action=SignalAction.TP2, price=2020.0, quantity=1.0, reason="H6_RED_CANDLE"),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert closed.position.action is SignalAction.R_SL
    assert closed.to_envelope()["payload"]["exit_reason"] == "H6_RED_CANDLE"
    assert factory.open_cycle("XAUUSD") is None


@pytest.mark.parametrize("price", [1995.0, 2000.0, 2005.0])
@pytest.mark.parametrize(
    ("action", "reason"),
    [
        (SignalAction.TP, "H6_RED_CANDLE"),
        (SignalAction.TP2, "H6_GREEN_CANDLE"),
        (SignalAction.TP, "STOCH_PEAK"),
        (SignalAction.SL, "CUSTOM_TRIGGER"),
        (SignalAction.R_SL, "ATR_COLLAPSE"),
        (SignalAction.R_SL, " "),
    ],
)
def test_managed_exit_is_r_sl_at_any_profit(price, action, reason):
    factory = _factory()
    entry = factory.build(
        SignalIntent(action=SignalAction.LONG, price=2000.0, quantity=1.0, sl=1990.0),
        symbol="XAUUSD",
        moment=NOW,
    )
    intent = SignalIntent(action=action, price=price, reason=reason)
    closed = factory.build(intent, symbol="XAUUSD", moment=NOW, commit=False)
    assert intent.action is closed.position.action is SignalAction.R_SL
    assert closed.exit_reason == (reason.strip() or "STRATEGY_EXIT")
    assert closed.signal_uxid == entry.signal_uxid
    assert closed.position.quantity == entry.position.quantity
    assert closed.position.is_running is False
    factory.commit(closed)
    assert factory.open_cycle("XAUUSD") is None


@pytest.mark.parametrize(
    ("action", "reason"),
    [
        (SignalAction.TP, "TP"),
        (SignalAction.TP2, "TP2"),
        (SignalAction.TP, ""),
        (SignalAction.SL, "CLOSE_ABOVE_SL"),
        (SignalAction.SL, "CLOSE_BELOW_SL"),
        (SignalAction.TP1, "FIRST_TARGET"),
        (SignalAction.FLAT, "WEEKEND_FLAT"),
    ],
)
def test_brackets_partial_and_flat_keep_their_action(action, reason):
    factory = _factory()
    factory.build(
        SignalIntent(action=SignalAction.LONG, price=2000.0, quantity=1.0, sl=1990.0),
        symbol="XAUUSD",
        moment=NOW,
    )
    result = factory.build(
        SignalIntent(action=action, price=2010.0, quantity=0.5, reason=reason),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert result.position.action is action
    assert result.exit_reason == (reason or None)
    assert (factory.open_cycle("XAUUSD") is not None) == (action is SignalAction.TP1)


def test_tp1_keeps_the_cycle_open_because_part_of_the_position_remains():
    factory = _factory()
    factory.build(
        SignalIntent(action=SignalAction.LONG, price=2000.0, quantity=1.0, sl=1990.0),
        symbol="XAUUSD",
        moment=NOW,
    )
    factory.build(
        SignalIntent(action=SignalAction.TP1, price=2010.0, quantity=0.5),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert factory.open_cycle("XAUUSD") is not None


def test_a_close_with_no_entry_is_refused():
    factory = _factory()
    with pytest.raises(ValueError, match="no cycle to close"):
        factory.build(SignalIntent(action=SignalAction.FLAT), symbol="XAUUSD", moment=NOW)


def test_restore_cycles_lets_a_restarted_runner_close_its_open_trade():
    factory = _factory()
    factory.restore_cycles({"XAUUSD": "9F2C4B7E18A3D605"})
    close = factory.build(
        SignalIntent(action=SignalAction.SL, price=1990.0, quantity=1.0),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert close.signal_uxid == "9F2C4B7E18A3D605"


def test_an_entry_with_no_stop_gets_the_default_bracket():
    # Never let a naked entry reach a worker.
    factory = _factory(bracket=BracketPolicy(sl_pct=1.0, tp1_r=1.0, tp2_r=2.0))
    signal = factory.build(
        SignalIntent(action=SignalAction.LONG, price=2000.0, quantity=1.0),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert signal.position.sl == pytest.approx(1980.0)
    assert signal.position.tp1 == pytest.approx(2020.0)
    assert signal.position.tp2 == pytest.approx(2040.0)


def test_the_strategys_own_levels_are_never_overwritten():
    factory = _factory(bracket=BracketPolicy(sl_pct=1.0))
    signal = factory.build(
        SignalIntent(
            action=SignalAction.LONG, price=2000.0, quantity=1.0, sl=1995.0, tp1=2007.0, tp2=2015.0
        ),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert (signal.position.sl, signal.position.tp1, signal.position.tp2) == (
        1995.0,
        2007.0,
        2015.0,
    )


@pytest.mark.parametrize(
    "action,stop_price,target_price",
    [(SignalAction.LONG, 1990.0, 2050.0), (SignalAction.SHORT, 2010.0, 1950.0)],
)
def test_a_tp2_only_entry_does_not_acquire_an_earlier_target(action, stop_price, target_price):
    signal = _factory().build(
        SignalIntent(action=action, price=2000.0, sl=stop_price, tp2=target_price),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert signal.position.tp1 is None
    assert signal.position.tp2 == target_price


def test_timeframe_is_rendered_the_way_the_broker_stores_it():
    signal = _factory().build(
        SignalIntent(action=SignalAction.LONG, price=2000.0, quantity=1.0, sl=1990.0),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert signal.timeframe == "15"


def test_strategy_params_ride_along_as_inputs_for_the_audit_trail():
    factory = SignalFactory("s", timeframe="M15", token="", inputs={"atr_len": 14})
    signal = factory.build(
        SignalIntent(
            action=SignalAction.LONG,
            price=1.0,
            quantity=1.0,
            sl=0.9,
            inputs={"risk_percent": 2.0},
            indicators={"atr_val": 3.2},
        ),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert signal.inputs == {"atr_len": 14, "risk_percent": 2.0}
    assert signal.indicators == {"atr_val": 3.2}


def test_deferred_build_does_not_claim_a_cycle_until_delivery_is_committed():
    factory = _factory()
    signal = factory.build(
        SignalIntent(action=SignalAction.LONG, price=2000.0, quantity=1.0, sl=1990.0),
        symbol="XAUUSD",
        moment=NOW,
        commit=False,
    )

    assert factory.open_cycle("XAUUSD") is None
    factory.commit(signal)
    assert factory.open_cycle("XAUUSD") == signal.signal_uxid


def test_invalid_entry_does_not_leave_a_ghost_open_cycle():
    factory = _factory()

    with pytest.raises(ValueError, match="quantity must be positive"):
        factory.build(
            SignalIntent(action=SignalAction.LONG, price=2000.0, quantity=0.0, sl=1990.0),
            symbol="XAUUSD",
            moment=NOW,
        )

    assert factory.open_cycle("XAUUSD") is None


def test_a_second_entry_opens_its_own_cycle_beside_the_first():
    """Nothing caps the book, so the second entry stacks rather than being refused."""
    factory = _factory()
    first = factory.build(
        SignalIntent(action=SignalAction.LONG, price=2000.0, quantity=1.0, sl=1990.0),
        symbol="XAUUSD",
        moment=NOW,
    )
    second = factory.build(
        SignalIntent(action=SignalAction.LONG, price=2001.0, quantity=1.0, sl=1991.0),
        symbol="XAUUSD",
        moment=NOW,
    )

    assert second.signal_uxid != first.signal_uxid
    assert factory.open_cycles("xauusd") == (first.signal_uxid, second.signal_uxid)
    assert factory.open_cycle("xauusd") == second.signal_uxid, "the most recent"


# ── Sizing ───────────────────────────────────────────────────────────────
#
# `quantity` on the wire is the engine's number, not the strategy's: risk-sized
# against QTE_ACCOUNT__CAPITAL at the pair's risk_percent. The examples in
# `examples/algo-trading-broker/` are what the broker receives, and
# entry.long.json is this arithmetic — $1,000 at 3% over a $5 stop is 6 units.


def _priced(**kwargs) -> SignalFactory:
    """A factory sizing against a $1,000 account, as the contract example does."""
    return SignalFactory(
        "MT5_GOLD_SCALP",
        timeframe="M5",
        token="tok",
        sizer=PositionSizer(capital=1000.0, risk_percent=3.0),
        **kwargs,
    )


def test_the_entry_is_risk_sized_against_the_account():
    signal = _priced().build(
        SignalIntent(action=SignalAction.LONG, price=2334.50, sl=2329.50),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert signal.position.quantity == pytest.approx(6.0)


def test_the_strategys_own_size_is_replaced_not_honoured():
    # A strategy sizes against a notional capital of its own; the book the
    # operator configured is the one that trades.
    signal = _priced().build(
        SignalIntent(action=SignalAction.LONG, price=2334.50, quantity=99.0, sl=2329.50),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert signal.position.quantity == pytest.approx(6.0)


def test_a_zero_stop_distance_cannot_select_the_configured_fallback():
    factory = SignalFactory(
        "S",
        timeframe="M5",
        token="",
        sizer=PositionSizer(capital=1000.0, risk_percent=3.0),
        default_quantity=0.01,
    )
    intent = SignalIntent(action=SignalAction.LONG, price=2334.50, sl=2334.50)
    with pytest.raises(ValueError, match="stop distance"):
        factory.build(intent, symbol="XAUUSD", moment=NOW)
    assert factory.open_position("XAUUSD") is None


def test_a_strategy_declining_the_trade_with_a_zero_size_is_not_sized_into_one():
    with pytest.raises(ValueError, match="quantity must be positive"):
        _priced().build(
            SignalIntent(action=SignalAction.LONG, price=2334.50, quantity=0.0, sl=2329.50),
            symbol="XAUUSD",
            moment=NOW,
        )


def test_the_risk_percent_that_sized_the_entry_rides_along_on_the_payload():
    signal = _priced().build(
        SignalIntent(action=SignalAction.LONG, price=2334.50, sl=2329.50),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert signal.position.risk_percent == pytest.approx(3.0)


def test_use_equity_sizing_is_mirrored_from_the_pairs_params():
    factory = SignalFactory(
        "S", timeframe="M5", token="", inputs={"use_equity_sizing": False, "risk_percent": 3.0}
    )
    signal = factory.build(
        SignalIntent(action=SignalAction.LONG, price=2334.50, sl=2329.50),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert signal.position.use_equity_sizing is False
    assert signal.position.risk_percent == pytest.approx(3.0)


def test_use_equity_sizing_does_not_change_the_size():
    sized = {
        state: _priced(inputs={"use_equity_sizing": state})
        .build(
            SignalIntent(action=SignalAction.LONG, price=2334.50, sl=2329.50),
            symbol="XAUUSD",
            moment=NOW,
        )
        .position.quantity
        for state in (True, False)
    }
    assert sized[True] == sized[False] == pytest.approx(6.0)


# ── Risk per entry on a dynamic_risk pair ────────────────────────────────
#
# The payload's risk_percent is always the one the quantity was sized at: the
# pair's own on a static pair, the strategy's — within the ceiling — on a
# dynamic one. A worker that sizes from risk_percent then lands where QTE did.


def _dynamic(max_risk_percent: float = 5.0) -> SignalFactory:
    return SignalFactory(
        "MT5_GOLD_SCALP",
        timeframe="M5",
        token="",
        sizer=PositionSizer(
            capital=1000.0,
            risk_percent=3.0,
            dynamic_risk=True,
            max_risk_percent=max_risk_percent,
        ),
    )


def test_a_dynamic_pair_sizes_the_entry_at_the_risk_its_strategy_states():
    signal = _dynamic().build(
        SignalIntent(action=SignalAction.LONG, price=2334.50, sl=2329.50, risk_percent=2.0),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert signal.position.quantity == pytest.approx(4.0)
    assert signal.position.risk_percent == pytest.approx(2.0)


def test_a_dynamic_pair_caps_the_request_and_says_so_on_the_payload():
    signal = _dynamic(max_risk_percent=5.0).build(
        SignalIntent(action=SignalAction.LONG, price=2334.50, sl=2329.50, risk_percent=9.0),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert signal.position.quantity == pytest.approx(10.0)
    assert signal.position.risk_percent == pytest.approx(5.0)


def test_a_dynamic_entry_stating_no_risk_is_sized_at_the_base():
    signal = _dynamic().build(
        SignalIntent(action=SignalAction.LONG, price=2334.50, sl=2329.50),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert signal.position.quantity == pytest.approx(6.0)
    assert signal.position.risk_percent == pytest.approx(3.0)


def test_a_static_pair_states_the_risk_it_sized_at_not_the_one_asked_for():
    # Before, the payload carried 5 while the quantity was sized at 3, and a
    # worker sizing from risk_percent would have opened the bigger position.
    signal = _priced().build(
        SignalIntent(action=SignalAction.LONG, price=2334.50, sl=2329.50, risk_percent=5.0),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert signal.position.quantity == pytest.approx(6.0)
    assert signal.position.risk_percent == pytest.approx(3.0)


def test_a_close_on_a_dynamic_pair_restates_the_risk_the_cycle_was_sized_at():
    factory = _dynamic()
    _open(factory, quantity=2.0, risk_percent=2.0)
    close_signal = factory.build(
        SignalIntent(action=SignalAction.SL, price=2329.50, quantity=2.0, risk_percent=3.0),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert close_signal.position.risk_percent == pytest.approx(2.0)
    assert close_signal.position.quantity == pytest.approx(4.0)


def test_a_close_on_a_static_pair_restates_the_risk_the_cycle_was_sized_at():
    # The entry asked for 5 and was sized at the pair's 3; a close still stating
    # 5 would tell a re-syncing worker about a trade that was never opened.
    factory = _priced()
    _open(factory, quantity=3.0, risk_percent=5.0)
    close_signal = factory.build(
        SignalIntent(action=SignalAction.SL, price=2329.50, quantity=3.0, risk_percent=5.0),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert close_signal.position.risk_percent == pytest.approx(3.0)


@pytest.mark.parametrize("dynamic_risk", [False, True])
@pytest.mark.parametrize("unusable", ["2", float("nan"), float("inf"), True])
def test_a_stated_risk_that_is_not_a_finite_number_is_dropped_not_sized(dynamic_risk, unusable):
    # ValueError is what both drivers drop an intent on; anything else would
    # abort a replay or escape the runner's candle handler.
    factory = SignalFactory(
        "S",
        timeframe="M5",
        token="",
        sizer=PositionSizer(
            capital=1000.0,
            risk_percent=3.0,
            dynamic_risk=dynamic_risk,
            max_risk_percent=5.0 if dynamic_risk else None,
        ),
    )
    with pytest.raises(ValueError, match="risk_percent must be"):
        factory.build(
            SignalIntent(
                action=SignalAction.LONG, price=2334.50, sl=2329.50, risk_percent=unusable
            ),
            symbol="XAUUSD",
            moment=NOW,
        )
    assert factory.open_positions() == {}


def test_port_only_keys_a_strategy_echoes_in_its_own_inputs_stay_off_the_payload():
    # A strategy that reports its whole params dict hands the factory the pair's
    # warmup, dynamic_risk and max_risk_percent back through intent.inputs.
    echoed = {"atr_len": 14, "warmup": 120, "dynamic_risk": True, "max_risk_percent": 5.0}
    signal = _dynamic().build(
        SignalIntent(
            action=SignalAction.LONG, price=2334.50, sl=2329.50, risk_percent=2.0, inputs=echoed
        ),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert signal.inputs == {"atr_len": 14}


def test_the_switch_and_ceiling_size_the_pair_but_stay_off_the_payload(monkeypatch):
    monkeypatch.setattr(settings.account, "max_risk_percent", 0.0)
    factory = SignalFactory(
        "S",
        timeframe="M5",
        token="",
        inputs={"risk_percent": 3.0, "dynamic_risk": True, "max_risk_percent": 5.0},
    )
    assert factory.sizer.dynamic_risk is True
    assert factory.sizer.max_risk_percent == pytest.approx(5.0)
    signal = factory.build(
        SignalIntent(action=SignalAction.LONG, price=2334.50, sl=2329.50, risk_percent=4.0),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert signal.position.risk_percent == pytest.approx(4.0)
    assert signal.inputs == {"risk_percent": 3.0}


# ── Closes are expressed in the size QTE actually holds ──────────────────


def _open(factory: SignalFactory, **kwargs):
    return factory.build(
        SignalIntent(
            action=SignalAction.LONG, price=2334.50, sl=2329.50, tp1_percent=30.0, **kwargs
        ),
        symbol="XAUUSD",
        moment=NOW,
    )


def test_a_partial_close_is_rescaled_from_the_strategys_units_into_ours():
    # The strategy sized itself at 3 and banks 0.9 of it (30%); QTE opened 6,
    # so the same 30% is 1.8 — exactly close.tp1.json against entry.long.json.
    factory = _priced()
    _open(factory, quantity=3.0)
    close = factory.build(
        SignalIntent(action=SignalAction.TP1, price=2345.0, quantity=0.9),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert close.position.quantity == pytest.approx(1.8)


def test_a_close_can_never_claim_more_than_the_position_has_left():
    factory = _priced()
    _open(factory)
    factory.build(
        SignalIntent(action=SignalAction.TP1, price=2345.0, quantity=1.8),
        symbol="XAUUSD",
        moment=NOW,
    )
    close = factory.build(
        SignalIntent(action=SignalAction.TP2, price=2350.0, quantity=99.0),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert close.position.quantity == pytest.approx(4.2)


def test_a_tp1_naming_no_size_takes_its_configured_share_of_the_entry():
    factory = _priced()
    _open(factory)
    close = factory.build(
        SignalIntent(action=SignalAction.TP1, price=2345.0), symbol="XAUUSD", moment=NOW
    )
    assert close.position.quantity == pytest.approx(1.8)
    assert close.position.tp1_percent == pytest.approx(30.0)


def test_a_stop_naming_no_size_closes_whatever_is_left():
    factory = _priced()
    _open(factory)
    factory.build(SignalIntent(action=SignalAction.TP1, price=2345.0), symbol="XAUUSD", moment=NOW)
    close = factory.build(
        SignalIntent(action=SignalAction.SL, price=2334.50), symbol="XAUUSD", moment=NOW
    )
    assert close.position.quantity == pytest.approx(4.2)


def test_a_flat_stays_the_bare_close_everything_directive():
    # close.flat.json carries an action and nothing else; inventing a size here
    # would narrow a directive that means "close the lot".
    factory = _priced()
    _open(factory)
    close = factory.build(SignalIntent(action=SignalAction.FLAT), symbol="XAUUSD", moment=NOW)
    assert close.position.quantity is None
    assert factory.open_cycle("XAUUSD") is None


# ── The full life cycle ──────────────────────────────────────────────────


def test_a_tp1_that_takes_the_whole_entry_ends_the_cycle():
    # The rule the exit definition turns on: same action, different size, and
    # this one is an exit because nothing is left to hold.
    factory = _priced()
    _open(factory)
    factory.build(
        SignalIntent(action=SignalAction.TP1, price=2345.0, quantity=6.0),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert factory.open_position("XAUUSD") is None


def test_the_cycle_survives_a_partial_and_dies_when_the_runner_is_taken_off():
    factory = _priced()
    entry = _open(factory)
    factory.build(SignalIntent(action=SignalAction.TP1, price=2345.0), symbol="XAUUSD", moment=NOW)
    held = factory.open_position("XAUUSD")
    assert held is not None
    assert held.remaining == pytest.approx(4.2)

    tp2 = factory.build(
        SignalIntent(action=SignalAction.TP2, price=2350.0), symbol="XAUUSD", moment=NOW
    )
    assert tp2.signal_uxid == entry.signal_uxid
    assert factory.open_position("XAUUSD") is None


def test_a_restarted_runner_closes_what_it_was_holding_at_the_right_size():
    """The whole reason the cycle record carries more than an id."""
    live = _priced()
    entry = _open(live)
    live.build(SignalIntent(action=SignalAction.TP1, price=2345.0), symbol="XAUUSD", moment=NOW)
    saved = live.open_position("XAUUSD")

    restarted = _priced()
    restarted.restore_positions({"XAUUSD": saved})
    close = restarted.build(
        SignalIntent(action=SignalAction.TP2, price=2350.0), symbol="XAUUSD", moment=NOW
    )
    assert close.signal_uxid == entry.signal_uxid
    assert close.position.quantity == pytest.approx(4.2)
    assert restarted.open_position("XAUUSD") is None


def test_a_close_for_a_cycle_we_no_longer_hold_does_not_disturb_the_current_one():
    # Built while its cycle was open, committed after that cycle was gone.
    factory = _priced()
    earlier = _open(factory)
    stale = factory.build(
        SignalIntent(action=SignalAction.SL, price=2300.0, signal_uxid=earlier.signal_uxid),
        symbol="XAUUSD",
        moment=NOW,
        commit=False,
    )
    factory.forget_cycle("XAUUSD", earlier.signal_uxid)

    current = _open(factory)
    factory.commit(stale)
    assert factory.open_cycle("XAUUSD") == current.signal_uxid


def test_a_close_naming_a_cycle_that_is_already_over_is_refused():
    # Its bracket closed it (the fill simulator, the live bracket watch): there
    # is nothing to size the close against, and nothing left at the broker.
    factory = _priced()
    closed = _open(factory)
    factory.forget_cycle("XAUUSD", closed.signal_uxid)

    with pytest.raises(ValueError, match="no longer open"):
        factory.build(
            SignalIntent(action=SignalAction.SL, price=2300.0, signal_uxid=closed.signal_uxid),
            symbol="XAUUSD",
            moment=NOW,
        )


def test_a_second_tp1_on_one_cycle_is_refused():
    # A resting TP1 already filled and was booked before the strategy decided:
    # its own TP1 on the same bar would close a second share.
    factory = _priced()
    entry = _open(factory, tp1=2340.0)
    factory.open_position("XAUUSD").tp1_filled = True

    with pytest.raises(ValueError, match="already filled"):
        factory.build(
            SignalIntent(action=SignalAction.TP1, price=2340.0, signal_uxid=entry.signal_uxid),
            symbol="XAUUSD",
            moment=NOW,
        )


def test_a_rejected_entry_does_not_leave_its_scale_behind_for_the_next_one():
    # The scale is stashed at build time and only claimed on commit; a build
    # that never lands must not rescale the cycle that follows it.
    factory = _priced()
    factory.build(
        SignalIntent(action=SignalAction.LONG, price=2334.50, quantity=3.0, sl=2329.50),
        symbol="XAUUSD",
        moment=NOW,
        commit=False,
    )
    signal = factory.build(
        SignalIntent(action=SignalAction.LONG, price=2334.50, sl=2329.50),
        symbol="XAUUSD",
        moment=NOW,
    )
    factory.commit(signal)
    assert factory.open_position("XAUUSD").scale == pytest.approx(1.0)


# ── Single-target entries: ``tp`` and the ``TP`` exit ────────────────────


def test_a_single_target_entry_gets_no_synthesized_tp1_or_tp2():
    """A ``tp`` entry is one target; the bracket policy must not add a second shape."""
    factory = _factory()
    entry_signal = factory.build(
        SignalIntent(action=SignalAction.LONG, price=2000.0, quantity=1.0, sl=1990.0, tp=2030.0),
        symbol="XAUUSD",
        moment=NOW,
    )
    position_block = entry_signal.position
    assert position_block.tp == 2030.0
    assert (position_block.tp1, position_block.tp2) == (None, None)
    # A partial share and a break-even move mean nothing to a one-target trade.
    assert (position_block.tp1_percent, position_block.move_sl_to_be) == (None, None)
    assert factory.open_position("XAUUSD", entry_signal.signal_uxid).tp == 2030.0


def test_a_tp_close_takes_everything_left_and_ends_the_cycle():
    factory = _factory()
    entry_signal = factory.build(
        SignalIntent(action=SignalAction.LONG, price=2000.0, quantity=1.0, sl=1990.0, tp=2030.0),
        symbol="XAUUSD",
        moment=NOW,
    )
    remaining = factory.open_position("XAUUSD", entry_signal.signal_uxid).remaining
    close_signal = factory.build(
        SignalIntent(action=SignalAction.TP, price=2030.0), symbol="XAUUSD", moment=NOW
    )
    assert close_signal.signal_uxid == entry_signal.signal_uxid
    assert close_signal.position.quantity == pytest.approx(remaining)
    assert close_signal.position.is_running is False
    assert factory.open_cycle("XAUUSD") is None


def test_an_entry_naming_tp_and_tp2_is_refused():
    factory = _factory()
    with pytest.raises(ValueError, match="together with tp1/tp2"):
        factory.build(
            SignalIntent(
                action=SignalAction.LONG,
                price=2000.0,
                quantity=1.0,
                sl=1990.0,
                tp=2030.0,
                tp2=2040.0,
            ),
            symbol="XAUUSD",
            moment=NOW,
        )
    assert factory.open_cycle("XAUUSD") is None


def test_a_legacy_tp2_only_entry_is_unchanged():
    """``tp2`` with no ``tp1`` still means one target, closed as ``TP2``."""
    factory = _factory()
    entry_signal = factory.build(
        SignalIntent(action=SignalAction.LONG, price=2000.0, quantity=1.0, sl=1990.0, tp2=2030.0),
        symbol="XAUUSD",
        moment=NOW,
    )
    assert (entry_signal.position.tp1, entry_signal.position.tp2, entry_signal.position.tp) == (
        None,
        2030.0,
        None,
    )
