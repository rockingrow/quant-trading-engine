"""The same entry at five risks, for workers whose owner picked one.

A pair's ``risk_percent`` is the *book's default*: it is what the strategy was
tested at and what the payload's own fields carry. Beside it, every entry offers
the levels 1 to 5, where level N risks N percent. A lower level has a nearer stop
and nearer targets, a higher one wider ones::

    factor   = (level / default) ^ exponent
    sl, tp   = entry -/+ default distance x factor
    quantity = the sizer's own rule, at N percent over the new stop distance

One factor for the stop and the targets keeps the reward-to-risk ratio. The
exponent (``risk_level_exponent`` in the mapping, 0.5 by default) splits a change
of risk between the bracket and the size: at 0 only the size changes, at 1 only
the bracket does and every level trades the same quantity. One half does some of
both, so level 1 on a 4% book halves the stop instead of quartering it.

**The entry price is the same on every level.** Workers fill at market, so another
price would only be a number nobody trades at.

A level is another bracket and therefore another trade, not the tested one with
less money on it. ``qte-backtest run --risk-level N`` measures it.
"""

from __future__ import annotations

from math import floor, isclose, log10

from qte_shared.logging_setup import get_logger
from qte_shared.models import PositionBlock, RiskLevel, SignalAction
from qte_shared.strategies.sizing import PositionSizer

log = get_logger(__name__)

RISK_LEVELS = (1, 2, 3, 4, 5)

#: Digits a level's prices keep. More than any feed quotes, and it spares the
#: payload and the chat a tail like ``2331.6132486540519``.
PRICE_DIGITS = 7


def build_risk_levels(position: PositionBlock, sizer: PositionSizer) -> dict[str, RiskLevel] | None:
    """The levels of an entry whose default bracket and size are settled.

    ``None`` when the entry has no stop, size or risk to scale from. A level the
    account cannot trade (a size under one step, a stop that rounds onto the entry)
    is left out: the default entry is complete without it. So is no level above the
    account's ceiling; it is offered at the ceiling instead.
    """
    if (
        position.price is None
        or position.sl is None
        or not position.quantity
        or not position.risk_percent
        or position.price == position.sl
    ):
        return None
    levels: dict[str, RiskLevel] = {}
    for level in RISK_LEVELS:
        level_risk = float(level)
        if sizer.level_ceiling is not None:
            level_risk = min(level_risk, sizer.level_ceiling)
        try:
            levels[str(level)] = _at_risk(position, level_risk, sizer)
        except ValueError as error:
            log.info("%s risk level %s left out: %s", position.action.value, level, error)
    return levels or None


def _at_risk(position: PositionBlock, level_risk: float, sizer: PositionSizer) -> RiskLevel:
    if isclose(level_risk, position.risk_percent):
        # The default itself, not a recomputed copy that could differ by a rounding.
        return RiskLevel(
            price=position.price,
            quantity=position.quantity,
            sl=position.sl,
            tp1=position.tp1,
            tp2=position.tp2,
            tp=position.tp,
            risk_percent=position.risk_percent,
        )

    factor = (level_risk / position.risk_percent) ** sizer.level_exponent
    decimals = max(0, PRICE_DIGITS - 1 - floor(log10(position.price)))

    def scaled(default_level: float | None) -> float | None:
        if default_level is None:
            return None
        return round(position.price + (default_level - position.price) * factor, decimals)

    stop = scaled(position.sl)
    targets = {name: scaled(getattr(position, name)) for name in ("tp1", "tp2", "tp")}
    direction = 1 if position.action is SignalAction.LONG else -1
    if (position.price - stop) * direction <= 0 or stop <= 0:
        raise ValueError(f"stop {stop} is not on the losing side of {position.price}")
    for name, target in targets.items():
        if target is not None and ((target - position.price) * direction <= 0 or target <= 0):
            raise ValueError(f"{name} {target} is not a profit from {position.price}")
    return RiskLevel(
        price=position.price,
        quantity=sizer.size(position.price, stop, risk_percent=level_risk),
        sl=stop,
        risk_percent=level_risk,
        **targets,
    )


__all__ = ["RISK_LEVELS", "build_risk_levels"]
