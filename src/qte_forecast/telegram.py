"""Scheduled forecasts as Telegram messages."""

from __future__ import annotations

from collections.abc import Sequence

from qte_shared import emoji_constants
from qte_shared.config import settings
from qte_shared.forecasts import ForecastResult
from qte_shared.forecasts.rendering import display_moment, finding_rows
from qte_shared.notifications import (
    ChatTarget,
    TelegramSink,
    clipped,
    escaped,
    parse_chat_targets,
)

DIVIDER = "-----------"
#: Room for the header and the sink's own box under the Bot API's 4096 characters.
MAX_BODY_CHARS = 3600


class ForecastNotifier:
    """Posts results to the forecast chats, and never to the broadcast audience."""

    def __init__(self, chat_ids: str, sink: TelegramSink | None = None) -> None:
        self._sink = sink or TelegramSink()
        self._targets: list[ChatTarget] = parse_chat_targets(
            chat_ids or settings.telegram.private_chat_ids
        )

    @property
    def active(self) -> bool:
        return bool(self._sink.configured and self._targets)

    def describe(self) -> str:
        if self.active:
            return f"posting to {[target.label for target in self._targets]}"
        return "off (no token or no chat)"

    async def send(self, results: Sequence[ForecastResult]) -> bool:
        """Post *results* as one forecast; ``False`` when no chat received it.

        Symbols with nothing to report are left out, and a close where none has
        anything sends nothing: that counts as delivered, as does a deployment
        with no chat at all.
        """
        bodies = format_results(results)
        if not bodies or not self.active:
            return True
        reached = False
        for target in self._targets:
            for body in bodies:
                message_id = await self._sink.send_message(target, body)
                reached = reached or message_id is not None
        return reached

    async def aclose(self) -> None:
        await self._sink.stop()


def format_results(results: Sequence[ForecastResult]) -> list[str]:
    """One model's results for one close, split where a message would be too long."""
    spoken = [result for result in results if result.lines or result.note]
    if not spoken:
        return []
    title = f"{escaped(spoken[0].model)} · {escaped(spoken[0].timeframe)}"
    header = f"{emoji_constants.BAR_CHART} {title}\n{DIVIDER}"
    bodies: list[str] = []
    pending = ""
    for result in spoken:
        section = clipped(_section(result), MAX_BODY_CHARS)
        if pending and len(pending) + len(section) > MAX_BODY_CHARS:
            bodies.append(pending)
            pending = ""
        pending = f"{pending}\n\n{section}" if pending else section
    bodies.append(pending)
    return [f"{header}\n{body}" for body in bodies]


def _section(result: ForecastResult) -> str:
    title = escaped(result.symbol)
    if result.as_of is not None:
        title += f" · {display_moment(result.as_of)}"
    return "\n".join([title, *(f" {row}" for row in finding_rows(result))])


__all__ = ["ForecastNotifier", "format_results"]
