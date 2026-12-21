"""Which forecasts also go to the public channels, and which channels those are.

``/broadcast``, ``/broadcast_models`` and ``/broadcast_channels`` in the Telegram
bot. It lives in shared for the reason :mod:`qte_shared.bar_gate` does: the bot
stores it, the forecast service reads it, and a record only one of them could
name would not be a contract.

Three independent pieces, because each answers a different question:

* ``enabled`` — the master switch. Off, nothing is broadcast whatever the other
  two hold, so an operator can pause the public feed without losing the list of
  models and channels they built.
* ``models`` — an explicit allow-list. A model that is not named is never
  broadcast, and a model mounted tomorrow starts private: a public channel is
  somewhere a half-finished model must not appear by accident.
* ``channels`` — where the broadcast goes, spelled as the other chat lists are
  (``<chat id>`` or ``<chat id>_<topic id>``). Kept apart from the private chats
  and from ``QTE_TELEGRAM__BROADCAST_CHAT_IDS``, which belongs to the position
  message of the runner and is a different audience.

Off, with nothing named, is the default: a deployment that never touches these
commands sends exactly what it sent before.

The state lives in Redis under the state namespace, like the bar gate, so the
service that restarts keeps the audience it had. It is read again for every
delivery rather than announced over NATS: a forecast is sent at most a few times
a day, and a read per message is cheaper than a subscription that could miss one.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from qte_shared.notifications.telegram_sink import ChatTarget, parse_chat_targets

#: Redis flag name, under the namespace :class:`~qte_shared.cache.RedisState` adds.
FORECAST_BROADCAST_FLAG = "forecast_broadcast"


def parse_channel(entry: str) -> ChatTarget | None:
    """The one chat an operator typed, or ``None`` when it is not exactly one.

    A comma would smuggle several chats into one entry, and the list stored here
    is the audience of a public feed, so what is accepted is checked rather than
    trusted.
    """
    targets = parse_chat_targets(entry)
    if len(targets) != 1 or "," in entry:
        return None
    target = targets[0]
    if target.chat_id.startswith("@"):
        # Telegram does not tell @Feed from @feed, so neither may the list.
        return target._replace(chat_id=target.chat_id.lower())
    return target


@dataclass(slots=True)
class ForecastBroadcast:
    """What the forecast service may post to the public channels."""

    enabled: bool = False
    #: Model names exactly as the model publishes them, matched without case.
    models: list[str] = field(default_factory=list)
    #: Channels as :attr:`ChatTarget.stored_key` spells them, in the order added.
    channels: list[str] = field(default_factory=list)

    # ── Reading ───────────────────────────────────────────────────────

    def allows(self, model_name: str) -> bool:
        """Whether a result of *model_name* may be broadcast right now."""
        return self.enabled and self._model_position(model_name) is not None

    @property
    def targets(self) -> list[ChatTarget]:
        """The channels as the Telegram sink addresses them."""
        return parse_chat_targets(",".join(self.channels))

    @property
    def is_ready(self) -> bool:
        """Whether switching on would reach anyone with anything."""
        return bool(self.models and self.channels)

    def describe(self) -> str:
        """One line for a log or a chat message."""
        state = "on" if self.enabled else "off"
        return f"{state} models={len(self.models)} channels={len(self.channels)}"

    # ── Writing: each returns whether it changed anything ─────────────

    def switch(self, *, enabled: bool) -> bool:
        changed = self.enabled != enabled
        self.enabled = enabled
        return changed

    def add_model(self, model_name: str) -> bool:
        if self._model_position(model_name) is not None:
            return False
        self.models.append(model_name)
        return True

    def remove_model(self, model_name: str) -> bool:
        position = self._model_position(model_name)
        if position is None:
            return False
        del self.models[position]
        return True

    def clear_models(self) -> bool:
        changed = bool(self.models)
        self.models.clear()
        return changed

    def add_channel(self, target: ChatTarget) -> bool:
        if target.stored_key in self.channels:
            return False
        self.channels.append(target.stored_key)
        return True

    def remove_channel(self, target: ChatTarget) -> bool:
        if target.stored_key not in self.channels:
            return False
        self.channels.remove(target.stored_key)
        return True

    def _model_position(self, model_name: str) -> int | None:
        wanted = model_name.strip().lower()
        for position, name in enumerate(self.models):
            if name.lower() == wanted:
                return position
        return None

    # ── Serialization ─────────────────────────────────────────────────

    def to_payload(self) -> dict[str, Any]:
        """The JSON shape stored in Redis."""
        return {
            "enabled": self.enabled,
            "models": list(self.models),
            "channels": list(self.channels),
        }

    @classmethod
    def from_payload(cls, payload: Any) -> ForecastBroadcast:
        """Read a stored record, tolerating anything that is not one.

        A malformed value reads as "off, nothing named": the alternative is a
        service that cannot deliver a forecast because one value in Redis is the
        wrong shape, and the safe reading of a public feed nobody can make sense
        of is that it says nothing.
        """
        if not isinstance(payload, dict):
            return cls()
        models = payload.get("models")
        channels = payload.get("channels")
        broadcast = cls(enabled=payload.get("enabled") is True)
        for name in models if isinstance(models, list) else []:
            if isinstance(name, str) and name.strip():
                broadcast.add_model(name.strip())
        for entry in channels if isinstance(channels, list) else []:
            target = parse_channel(str(entry))
            if target is not None:
                broadcast.add_channel(target)
        return broadcast


__all__ = ["FORECAST_BROADCAST_FLAG", "ForecastBroadcast", "parse_channel"]
