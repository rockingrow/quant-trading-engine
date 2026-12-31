"""Turning a strategy's :class:`SignalIntent` into a broker-shaped payload.

Both drivers use this — the backtest replay and the live runner — so a signal
recorded in a backtest report has the same trading fields as a live command.
Authentication is injected by the delivery sink and omitted from secondary
records. Reconciliation compares trading data, not credentials.

The factory owns four things a strategy is deliberately not allowed to:

* **Cycle ids.** An entry mints a ``signal_uxid``; every close reuses the one
  its entry got. Get this wrong and the broker renders an exit as a separate
  trade instead of closing the entry's broadcast.
* **The bracket.** SL/TP levels are attached here, from the intent when the
  strategy set them and from ATR/percentage defaults when it did not, so
  "never send a naked entry" is enforced in one place.
* **Size.** ``quantity`` is risk-sized against the configured account — see
  :mod:`qte_shared.strategies.sizing` — because a strategy is not told the balance, and a
  strategy that sized itself against a notional one would trade a book nobody
  configured. A strategy's own proposal survives as a *proportion*: the ratio
  between what QTE sent and what it asked for is remembered on the cycle, and
  every close it emits is scaled by that ratio. The entry's ``risk_percent`` is
  settled here too — the pair's own, or on a ``dynamic_risk`` pair the one the
  strategy stated, within the ceiling — and written back onto the payload and
  every close of the cycle, so the figure a worker reads is always the one the
  quantity was sized at. Beside that default an entry offers itself at the risk
  levels 1 to 5 — see :mod:`qte_shared.strategies.risk_levels`.
* **Timeframe spelling.** QTE says ``M15``; the broker's contract says ``"15"``.

**As many cycles per (strategy, symbol) as the strategy fires.** The factory
caps nothing: every entry opens its own cycle under its own ``signal_uxid``,
beside whatever is already open. The only entry it still refuses is one that
reuses the id of a cycle already open, which would merge two trades into one
record. Every close must name the cycle it closes (an unnamed close is only
unambiguous while a single cycle is open). The factory is
also what decides when a cycle is over:
``TP2``/``TP``/``SL``/``R_SL``/``FLAT`` end it outright, and so does a ``TP1`` that
takes the entry's whole quantity. That state is an
:class:`~qte_shared.models.OpenPosition`, which the live runner persists to
Redis and Postgres so a restart resumes the cycle instead of orphaning it.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from datetime import datetime
from math import isclose
from typing import Any

from qte_shared.logging_setup import get_logger
from qte_shared.models import (
    QUANTITY_EPSILON,
    TERMINAL_ACTIONS,
    BrokerSignal,
    OpenPosition,
    PositionBlock,
    SignalAction,
    new_uxid,
)
from qte_shared.strategies.risk_levels import RISK_LEVELS, build_risk_levels, widest_bracket
from qte_shared.strategies.sizing import PositionSizer, resolve_use_equity_sizing
from qte_shared.strategies.strategy_base import SignalIntent
from qte_shared.strategies.strategy_settings import PORT_ONLY_PARAMS
from qte_shared.timeframes import to_broker_timeframe

log = get_logger(__name__)


class BracketPolicy:
    """Fallback stop/target levels for an intent that arrived without them.

    A strategy is free to compute its own levels — most should. This exists so
    that an entry which somehow reaches the wire without a stop still carries
    one: an unbracketed position on a worker is an unbounded loss waiting for
    someone to notice. It is also what makes an entry *sizeable*, since the
    stop distance is the denominator of the risk calculation.
    """

    def __init__(
        self,
        *,
        sl_pct: float = 0.5,
        tp1_r: float = 1.0,
        tp2_r: float = 2.0,
        tp1_percent: float = 50.0,
        move_sl_to_be: bool = True,
        risk_percent: float | None = None,
    ) -> None:
        self.sl_pct = sl_pct
        self.tp1_r = tp1_r
        self.tp2_r = tp2_r
        self.tp1_percent = tp1_percent
        self.move_sl_to_be = move_sl_to_be
        self.risk_percent = risk_percent

    def apply(self, intent: SignalIntent) -> SignalIntent:
        if not intent.action.is_entry or intent.price is None:
            return intent

        direction = 1 if intent.action is SignalAction.LONG else -1
        if intent.sl is None:
            intent.sl = intent.price * (1 - direction * self.sl_pct / 100.0)
            log.warning(
                "Entry for %s had no stop; applied the %.2f%% default at %.5f",
                intent.symbol,
                self.sl_pct,
                intent.sl,
            )

        if intent.tp is not None:
            # A single-target entry: its one target is ``tp``. Synthesizing
            # ``tp1``/``tp2`` beside it would make the payload name two shapes
            # at once, and a partial share or a break-even move means nothing
            # to a trade that closes whole at its only target.
            if intent.risk_percent is None and self.risk_percent is not None:
                intent.risk_percent = self.risk_percent
            return intent

        risk = abs(intent.price - intent.sl)
        # A supplied TP2 with no TP1 is an intentional single-target bracket.
        # Synthesizing a nearer TP1 would close it before the strategy's target.
        if intent.tp1 is None and intent.tp2 is None and risk > 0:
            intent.tp1 = intent.price + direction * risk * self.tp1_r
        if intent.tp2 is None and risk > 0:
            intent.tp2 = intent.price + direction * risk * self.tp2_r
        if intent.tp1_percent is None:
            intent.tp1_percent = self.tp1_percent
        if intent.move_sl_to_be is None:
            intent.move_sl_to_be = self.move_sl_to_be
        if intent.risk_percent is None and self.risk_percent is not None:
            intent.risk_percent = self.risk_percent
        return intent


class SignalFactory:
    """Builds :class:`BrokerSignal` objects and remembers the open cycle."""

    def __init__(
        self,
        strategy_name: str,
        *,
        timeframe: str = "M15",
        token: str | None = None,
        bracket: BracketPolicy | None = None,
        inputs: dict[str, Any] | None = None,
        sizer: PositionSizer | None = None,
        default_quantity: float | None = None,
        risk_level: int | None = None,
    ) -> None:
        if risk_level is not None and risk_level not in RISK_LEVELS:
            raise ValueError(f"risk_level must be one of {RISK_LEVELS}, not {risk_level!r}")
        self.strategy_name = strategy_name
        self.timeframe = timeframe
        # Explicit tokens remain supported for broker contract fixtures. Live
        # credentials belong to the sink and never enter backtest factories.
        self.token = token or ""
        self.bracket = bracket or BracketPolicy()
        # Minus the keys that configure the port rather than the edge. A caller
        # hands over the pair's whole params dict, and `warmup` in there gates
        # when this engine starts deciding — it says nothing about the trade, so
        # publishing it would widen the broker contract for no reader.
        self.inputs = _without_port_only(inputs or {})
        #: Risk sizing for this pair. Built from ``QTE_ACCOUNT__*`` and the
        #: pair's own params, so the mapping table's ``risk_percent`` is
        #: honoured without every caller having to dig it out. Read off the
        #: unfiltered params: ``dynamic_risk`` and ``max_risk_percent`` are
        #: port-only, kept off the payload but not off the sizer.
        self.sizer = sizer or PositionSizer.from_settings(
            inputs, risk_percent=self.bracket.risk_percent
        )
        #: Size when sizing inputs are missing. Rejected sizes never fall back.
        #: ``None`` keeps the strategy proposal, subject to the account ceiling.
        self.default_quantity = default_quantity
        #: Trade every entry at this risk level instead of the pair's default. For
        #: a replay that measures one; live, the level is the worker's choice.
        self.risk_level = risk_level
        #: What the pair's configuration says about equity sizing, mirrored
        #: onto every payload. It never changes the number above.
        self.use_equity_sizing = resolve_use_equity_sizing(self.inputs)
        #: symbol → {signal_uxid → cycle}, oldest first.
        self._book: dict[str, dict[str, OpenPosition]] = {}
        #: symbol → sizing scale of an entry built but not yet committed.
        self._pending_scale: dict[str, float] = {}

    # ── Cycle bookkeeping ─────────────────────────────────────────────

    def open_cycle(self, symbol: str) -> str | None:
        """Cycle id of the most recent position on *symbol*, or ``None`` when flat."""
        cycles = self.open_cycles(symbol)
        return cycles[-1] if cycles else None

    def open_cycles(self, symbol: str) -> tuple[str, ...]:
        """Every cycle id open on *symbol*, oldest first."""
        return tuple(self._book.get(symbol.upper(), {}))

    def open_position(self, symbol: str, signal_uxid: str | None = None) -> OpenPosition | None:
        """One cycle record — the named one, or the most recent when unnamed."""
        cycles = self._book.get(symbol.upper(), {})
        if signal_uxid is not None:
            return cycles.get(signal_uxid)
        return next(reversed(cycles.values()), None)

    def positions_for(self, symbol: str) -> list[OpenPosition]:
        """Every cycle open on *symbol*, oldest first — what the runner persists."""
        return list(self._book.get(symbol.upper(), {}).values())

    def open_positions(self) -> dict[str, OpenPosition]:
        """Every open cycle across every symbol, keyed by ``signal_uxid``."""
        return {
            uxid: position for cycles in self._book.values() for uxid, position in cycles.items()
        }

    def restore_cycles(self, cycles: Mapping[str, str]) -> None:
        """Reload bare cycle ids after a restart.

        For a record carrying nothing but a uxid — a legacy Redis value, or a
        caller that only has the id. The size is unknown, so a ``TP1`` restored
        this way cannot be recognised as having closed the whole position and
        the cycle stays open until a terminal action ends it.
        :meth:`restore_positions` is the lossless route.
        """
        for symbol, uxid in cycles.items():
            self.restore_position(OpenPosition(signal_uxid=uxid, symbol=symbol.upper()))

    def restore_positions(self, positions: Mapping[str, OpenPosition]) -> None:
        for symbol, position in positions.items():
            self.restore_position(position, symbol=symbol)

    def restore_position(self, position: OpenPosition, symbol: str | None = None) -> None:
        key = (symbol or position.symbol).upper()
        self._book.setdefault(key, {})[position.signal_uxid] = position.model_copy(
            update={"symbol": key, "strategy": position.strategy or self.strategy_name}
        )

    def forget_cycle(self, symbol: str, signal_uxid: str | None = None) -> None:
        """Drop one cycle, or every cycle on *symbol* when none is named."""
        key = symbol.upper()
        if signal_uxid is None:
            self._book.pop(key, None)
            self._pending_scale.pop(key, None)
            return
        cycles = self._book.get(key)
        if cycles is None:
            return
        cycles.pop(signal_uxid, None)
        if not cycles:
            self._book.pop(key, None)

    def commit(self, signal: BrokerSignal, *, delivery_id: str | None = None) -> None:
        """Apply the cycle transition represented by a delivered signal.

        Live delivery is a two-phase operation: first build and validate the
        payload, then publish it, and only then commit the position state. A
        failed publish must not make the runner believe it holds a position the
        broker never opened (or forget one the broker never closed).

        Backtests keep the convenient eager behaviour through :meth:`build`'s
        default ``commit=True``.
        """
        symbol = signal.symbol.upper()
        block = signal.position
        action = block.action

        if action.is_entry:
            cycles = self._book.setdefault(symbol, {})
            if signal.signal_uxid in cycles:
                # Recovery may replay an outbox entry after its position state
                # was already committed but before the audit row was marked.
                # Never reset that cycle's remaining size back to the entry.
                return
            widest = widest_bracket(block)
            cycles[signal.signal_uxid] = OpenPosition(
                signal_uxid=signal.signal_uxid,
                strategy=signal.strategy,
                symbol=symbol,
                action=action,
                opened_at=signal.timestamp,
                updated_at=signal.timestamp,
                price=block.price,
                quantity=block.quantity,
                remaining=block.quantity,
                sl=block.sl,
                tp1=block.tp1,
                tp2=block.tp2,
                tp=block.tp,
                risk_percent=block.risk_percent,
                tp1_percent=block.tp1_percent,
                move_sl_to_be=block.move_sl_to_be,
                use_equity_sizing=block.use_equity_sizing,
                is_scale_position=block.is_scale_position,
                scale_strategy=block.scale_strategy,
                scaling=block.scaling,
                widest_sl=widest.sl,
                widest_tp=widest.target,
                scale=self._pending_scale.pop(symbol, 1.0),
                applied_delivery_ids=[delivery_id] if delivery_id else [],
            )
            return

        # Looked up by id, so a delayed close for an older cycle can never
        # touch a newer position on the same strategy and symbol.
        position = self._book.get(symbol, {}).get(signal.signal_uxid)
        if position is None:
            return
        if delivery_id and delivery_id in position.applied_delivery_ids:
            return
        if position.apply_close(action, block.quantity):
            self.forget_cycle(symbol, signal.signal_uxid)
        elif delivery_id:
            position.applied_delivery_ids.append(delivery_id)

    def pending_delivery_context(self, symbol: str) -> dict[str, float]:
        """State needed to reconstruct an uncommitted entry after restart."""
        return {"scale": self._pending_scale.get(symbol.upper(), 1.0)}

    def restore_pending_delivery_context(self, symbol: str, context: dict | None) -> None:
        if context and "scale" in context:
            self._pending_scale[symbol.upper()] = float(context["scale"])

    def discard_pending_delivery_context(self, symbol: str) -> None:
        """Forget build-only state after a delivery is definitively rejected."""
        self._pending_scale.pop(symbol.upper(), None)

    # ── Building ──────────────────────────────────────────────────────

    def build(
        self,
        intent: SignalIntent,
        *,
        symbol: str,
        moment: datetime,
        indicators: dict[str, Any] | None = None,
        commit: bool = True,
    ) -> BrokerSignal:
        """Materialise *intent* into the payload the broker ingests.

        Mutates *intent* in place with what it settled — the bracket it applied
        and the size it computed — so a driver that also fills the trade itself
        fills exactly what was published.

        Raises ``ValueError`` when the result would be a payload a worker
        cannot act on — an entry with no size, a close with no cycle to close.
        Failing here keeps a malformed signal off the wire entirely.
        """
        target_symbol = symbol.upper()
        if intent.symbol is not None and intent.symbol.upper() != target_symbol:
            raise ValueError(
                f"Intent symbol {intent.symbol!r} differs from slot symbol {target_symbol!r}"
            )
        if intent.action.is_entry:
            uxid = self._prepare_entry(intent, target_symbol)
        else:
            uxid = self._prepare_close(intent, target_symbol)
            _normalize_strategy_exit(intent)

        if intent.use_equity_sizing is None:
            intent.use_equity_sizing = self.use_equity_sizing

        # Set on the block, not carried on the intent: a plugin repository keeps its
        # own copy of the intent's shape, and the levels are none of its business.
        position = intent.to_position_block()
        if intent.action.is_entry:
            position.risk_levels = build_risk_levels(position, self.sizer)
            if self.risk_level is not None:
                self._trade_at_level(intent, position, target_symbol)
                position = intent.to_position_block()

        signal = BrokerSignal(
            strategy=self.strategy_name,
            symbol=target_symbol,
            timeframe=to_broker_timeframe(self.timeframe),
            timestamp=moment,
            signal_uxid=uxid,
            exit_reason=intent.reason if intent.action.is_close and intent.reason else None,
            position=position,
            indicators={**(indicators or {}), **intent.indicators},
            inputs=_without_port_only({**self.inputs, **intent.inputs}),
            token=self.token,
        )
        signal.validate_shape()
        if commit:
            self.commit(signal)
        return signal

    # ── Entries ───────────────────────────────────────────────────────

    def _prepare_entry(self, intent: SignalIntent, symbol: str) -> str:
        cycles = self._book.get(symbol, {})
        if intent.signal_uxid is not None and intent.signal_uxid in cycles:
            raise ValueError(
                f"{intent.action.value} for {symbol} reuses open cycle id {intent.signal_uxid}"
            )
        self.bracket.apply(intent)
        requested = intent.risk_percent
        intent.risk_percent = self.sizer.risk_for(requested)
        if requested is not None and not isclose(requested, intent.risk_percent):
            # Capping a dynamic pair's request is the ceiling doing its job; a
            # static pair overruling its strategy means the two disagree.
            log.log(
                logging.INFO if self.sizer.dynamic_risk else logging.WARNING,
                "Entry for %s asked for risk_percent=%s; sized at %s (dynamic_risk=%s, ceiling=%s)",
                symbol,
                requested,
                intent.risk_percent,
                self.sizer.dynamic_risk,
                self.sizer.max_risk_percent,
            )
        self._size_entry(intent, symbol)
        return intent.signal_uxid or new_uxid()

    def _size_entry(self, intent: SignalIntent, symbol: str) -> None:
        """Replace the strategy's proposal with the account's own size.

        Sized at ``intent.risk_percent``, which :meth:`_prepare_entry` has
        already settled. The ratio between the two sizes is stashed rather than
        written to the book straight away: :meth:`build` may still reject this entry, and a scale
        left behind for a cycle that never opened would rescale the *next*
        one's closes. :meth:`commit` picks it up when the entry actually lands.
        """
        proposed = intent.quantity
        if proposed is not None and proposed <= 0:
            # A strategy that says "zero" is declining the trade, not asking to
            # be sized. Manufacturing a position out of it would turn a
            # strategy-side guard into a live entry; leave it, and
            # `validate_shape()` rejects the payload as it always has.
            return
        sized = self.sizer.size(intent.price, intent.sl, risk_percent=intent.risk_percent)
        if sized is None:
            if proposed is None and self.default_quantity is not None:
                intent.quantity = self.default_quantity
            if intent.quantity is not None:
                intent.quantity = self.sizer.limit_quantity(intent.quantity)
                self._pending_scale[symbol] = intent.quantity / proposed if proposed else 1.0
            log.debug(
                "Entry for %s could not be risk-sized (price=%s sl=%s); keeping quantity=%s",
                symbol,
                intent.price,
                intent.sl,
                intent.quantity,
            )
            return

        intent.quantity = sized
        self._pending_scale[symbol] = sized / proposed if proposed else 1.0

    def _trade_at_level(self, intent: SignalIntent, position: PositionBlock, symbol: str) -> None:
        """Put :attr:`risk_level`'s bracket and size on *intent*."""
        chosen = (position.risk_levels or {}).get(str(self.risk_level))
        if chosen is None:
            raise ValueError(f"Entry for {symbol} cannot be traded at risk level {self.risk_level}")
        # Closes are rescaled by sent / proposed, so that ratio follows the size.
        self._pending_scale[symbol] = (
            self._pending_scale.get(symbol, 1.0) * chosen.quantity / position.quantity
        )
        for name in ("price", "quantity", "sl", "tp1", "tp2", "tp", "risk_percent"):
            setattr(intent, name, getattr(chosen, name))

    # ── Closes ────────────────────────────────────────────────────────

    def _prepare_close(self, intent: SignalIntent, symbol: str) -> str:
        cycles = self._book.get(symbol, {})
        if intent.signal_uxid is not None:
            position = cycles.get(intent.signal_uxid)
        elif len(cycles) > 1:
            raise ValueError(
                f"{intent.action.value} for {symbol} names no cycle while {len(cycles)} are "
                f"open ({', '.join(cycles)}) — set signal_uxid on the close"
            )
        else:
            position = next(iter(cycles.values()), None)
        uxid = intent.signal_uxid or (position.signal_uxid if position else None)
        if uxid is None:
            raise ValueError(
                f"{intent.action.value} for {symbol} has no cycle to close — "
                "the strategy emitted an exit with no matching entry"
            )
        if position is None:
            # Named, but not held: the cycle is already over — closed by an exit
            # QTE sent, or by its own resting bracket (the replay's fill
            # simulator, the live runner's bracket watch). Without a position
            # there is nothing to size the close against, and the broker
            # already closed what it names.
            raise ValueError(
                f"{intent.action.value} for {symbol} names cycle {uxid}, which is no longer "
                "open — its bracket or an earlier exit already closed it"
            )
        if intent.action is SignalAction.TP1 and position.tp1_filled:
            # One partial per cycle. A resting TP1 already filled — booked by the
            # fill simulator or the bracket watch before the strategy decided on
            # the bar — and a second would close another share of a position
            # the broker has already reduced.
            raise ValueError(
                f"TP1 for {symbol} cycle {uxid} is already filled — refusing a second partial"
            )
        self._size_close(intent, position)
        self._carry_entry_context(intent, position)
        if intent.risk_percent is None:
            intent.risk_percent = self.sizer.risk_percent
        return uxid

    @staticmethod
    def _carry_entry_context(intent: SignalIntent, position: OpenPosition) -> None:
        """Restate on the close what the entry established.

        A worker reading only the close should be able to re-sync the trade
        from it, which is why the broker's own examples carry ``risk_percent``,
        ``tp1_percent`` and the scaling block on a TP as well as on the entry.
        Everything here is filled only where the strategy said nothing — a
        strategy managing its own exit is describing the trade *now*, and now
        is the more recent truth.

        ``risk_percent`` is the exception: the entry's was settled by the sizer,
        not taken from the strategy, so what a strategy states on its close is
        the risk it would ask for now rather than the one this cycle was sized
        at, and the cycle's always wins when it is known.
        """
        if position.risk_percent is not None:
            intent.risk_percent = position.risk_percent
        for name in (
            "tp1_percent",
            "move_sl_to_be",
            "use_equity_sizing",
            "is_scale_position",
            "scale_strategy",
            "scaling",
        ):
            if getattr(intent, name) is None:
                setattr(intent, name, getattr(position, name))
        if intent.is_running is None:
            intent.is_running = _still_running(intent, position)

    def _size_close(self, intent: SignalIntent, position: OpenPosition) -> None:
        """Express the strategy's close in the size QTE is actually holding.

        A strategy books partials against its own mirror of the trade, so its
        ``quantity`` is in *its* units; multiplying by the cycle's scale lands
        it back on ours. Clamping to what remains is what stops a close from
        claiming more than the position has left — the negative residual would
        otherwise keep the cycle open forever.

        A close naming no size gets one from the position, with one exception:
        ``FLAT`` is the broker's "close everything on this strategy" directive
        and carries no size by contract, so inventing one would narrow it.
        """
        remaining = position.remaining
        if intent.quantity is not None:
            scaled = self.sizer.rescale(intent.quantity, position.scale)
            intent.quantity = min(scaled, remaining) if remaining is not None else scaled
            return

        if intent.action is SignalAction.FLAT:
            return
        if intent.action is SignalAction.TP1:
            intent.quantity = position.share(intent.tp1_percent or position.tp1_percent)
            return
        intent.quantity = remaining


def _normalize_strategy_exit(intent: SignalIntent) -> None:
    """Keep replay fills and live signals on the same action for managed exits.

    Resting bracket fills are booked separately. A strategy can also report a
    target or a close through its stop. Preserve those labels and legacy exits
    without a trigger. Never turn a partial or a flatten directive into R_SL.
    """
    reason = (intent.reason or "").strip()[:128]
    if intent.action in {SignalAction.TP, SignalAction.TP2, SignalAction.SL} and reason:
        if reason.upper() not in {"TP", "TP2", "SL", "CLOSE_ABOVE_SL", "CLOSE_BELOW_SL"}:
            intent.action = SignalAction.R_SL
    if intent.action is SignalAction.R_SL and not reason:
        reason = "STRATEGY_EXIT"
    intent.reason = reason


def _still_running(intent: SignalIntent, position: OpenPosition) -> bool | None:
    """Whether anything is left of the position once *intent* is filled.

    The broker renders a partial differently from a completed trade, and
    ``is_running`` is how it is told which this is — true on the TP1 that banks
    part of a position, false on the exit that finishes it. Derived rather than
    asked of the strategy, because the factory is what knows the sizes.

    ``None`` when the size is unknown (a cycle restored from a bare uxid): the
    broker's schema takes an absent value, and guessing here would state
    something about a position we cannot see.
    """
    if intent.action in TERMINAL_ACTIONS:
        return False
    if position.remaining is None or intent.quantity is None:
        return None
    return position.remaining - abs(intent.quantity) > QUANTITY_EPSILON


def _without_port_only(inputs: Mapping[str, Any]) -> dict[str, Any]:
    """*inputs* minus the keys that configure the port rather than the edge.

    Applied to what the payload finally carries, not only to the pair's params:
    a strategy that echoes its own params in ``intent.inputs`` would otherwise
    hand the broker ``warmup`` or ``dynamic_risk`` through the back door.
    """
    return {key: value for key, value in inputs.items() if key not in PORT_ONLY_PARAMS}


__all__ = ["BracketPolicy", "SignalFactory"]
