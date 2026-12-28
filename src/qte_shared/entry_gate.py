"""The switch that stops the runner opening positions while it manages the open ones.

``/entries`` and ``/weekend`` in the Telegram bot. Shared for the reason
:mod:`qte_shared.bar_gate` is: the bot stores it and the runner enforces it.

It is not a narrower bar gate. ``/prevent`` skips the whole decision, so a
position that is open loses its strategy's own exits until ``/allow``. This one
lets the strategy decide on every bar and drops only the entries that come out,
so an open cycle runs to its natural end.

Two scopes, kept apart so that ending one never undoes the other: strategies
named one at a time, and weekend mode, which covers every strategy and symbol
the runner drives, crypto included. Weekend mode is a plain switch and not a
calendar: it stays on until an operator turns it off. The calendar is each
strategy's own weekend window, in :mod:`qte_shared.strategies.strategy_settings`.

The state lives in Redis under the state namespace, so a runner that restarts
comes back blocked. The NATS broadcast only tells the running process to
re-read it.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

#: Redis flag name, under the namespace :class:`~qte_shared.cache.RedisState` adds.
ENTRY_GATE_FLAG = "entry_gate"


@dataclass(slots=True)
class EntryGate:
    """Which strategies may not open a position right now."""

    #: Strategies blocked by name, on every symbol they trade.
    strategies: set[str] = field(default_factory=set)
    #: Weekend mode: no strategy may open, whatever the set above holds.
    weekend: bool = False

    # ── Reading ───────────────────────────────────────────────────────

    def blocks(self, strategy: str) -> bool:
        """Whether an entry of *strategy* must be dropped."""
        return self.weekend or strategy in self.strategies

    def describe(self) -> str:
        """One line for a log."""
        parts = ["weekend mode"] if self.weekend else []
        if self.strategies:
            parts.append("strategies=" + ",".join(sorted(self.strategies)))
        return " ".join(parts) or "nothing"

    # ── Writing: each returns whether it changed anything ─────────────

    def switch_strategy(self, strategy: str, *, blocked: bool) -> bool:
        if (strategy in self.strategies) == blocked:
            return False
        if blocked:
            self.strategies.add(strategy)
        else:
            self.strategies.discard(strategy)
        return True

    def switch_weekend(self, *, enabled: bool) -> bool:
        changed = self.weekend != enabled
        self.weekend = enabled
        return changed

    # ── Serialization ─────────────────────────────────────────────────

    def to_payload(self) -> dict[str, Any]:
        """The JSON shape stored in Redis and reported over NATS."""
        return {"strategies": sorted(self.strategies), "weekend": self.weekend}

    @classmethod
    def from_payload(cls, payload: Any) -> EntryGate:
        """Read a stored gate; anything that is not one reads as "nothing is blocked"."""
        if not isinstance(payload, dict):
            return cls()
        strategies = payload.get("strategies")
        return cls(
            strategies=(
                {str(name) for name in strategies} if isinstance(strategies, list) else set()
            ),
            weekend=payload.get("weekend") is True,
        )


__all__ = ["ENTRY_GATE_FLAG", "EntryGate"]
