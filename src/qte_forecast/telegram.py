"""Scheduled forecasts as Telegram messages.

A symbol has one picture in a message. With a single picture the text is its caption.
With more, the text comes first and the pictures follow as an album replying to it: an
album shows its captions one at a time, and eight of them would be eight notifications.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Sequence

from qte_shared import emoji_constants
from qte_shared.config import settings
from qte_shared.forecasts import ForecastResult, SymbolForecast
from qte_shared.forecasts.rendering import display_moment, finding_rows
from qte_shared.logging_setup import get_logger
from qte_shared.notifications import (
    ChatTarget,
    SendReceipt,
    SendVerdict,
    TelegramSink,
    boxed,
    clipped,
    escaped,
    parse_chat_targets,
)

log = get_logger(__name__)

DIVIDER = "-----------"
#: Room for the header and the sink's own box under the Bot API's 4096 characters.
MAX_BODY_CHARS = 3600
#: Of which the note the symbols share may take this many.
MAX_NOTE_CHARS = 1200
#: A caption may have 1024 characters; the box around it does not count.
MAX_CAPTION_CHARS = 1000
#: Seconds between the attempts at what Telegram put off. A group accepts 20 messages a
#: minute, and Monday's first close can carry more pictures than that.
RESEND_PAUSES = (20.0, 40.0, 60.0)
#: Other forecasts wait for this one, so Telegram does not get to ask for more.
LONGEST_PAUSE_SECONDS = 60.0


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

    async def send(
        self, forecasts: Sequence[SymbolForecast], *, stopping: asyncio.Event | None = None
    ) -> bool:
        """Post *forecasts* as one message; ``False`` when no chat received any of it.

        Symbols with nothing to report are left out, and where none has anything
        nothing is sent: that counts as delivered, as does a deployment with no chat.

        What Telegram puts off is sent again after a pause, to the chat that lacks it and
        no other. *stopping* cuts the pauses short. The same message is sent, not a new
        run's: a model that reports a pattern at the close confirming it has nothing to
        say about it at the next one.
        """
        bodies = format_results([result for forecast in forecasts for result in forecast.results])
        if not bodies or not self.active:
            return True
        stopping = stopping or asyncio.Event()
        pictures = [
            (escaped(forecast.symbol), forecast.image_png)
            for forecast in forecasts
            if forecast.image_png is not None
        ]
        messages = [_ChatMessage(target, bodies, pictures) for target in self._targets]
        for pause_seconds in (*RESEND_PAUSES, None):
            for message in messages:
                await message.advance(self._sink)
            unfinished = [message for message in messages if message.is_unfinished]
            if not unfinished or pause_seconds is None or stopping.is_set():
                break
            asked_seconds = max(message.asked_seconds for message in unfinished)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(
                    stopping.wait(), min(max(pause_seconds, asked_seconds), LONGEST_PAUSE_SECONDS)
                )
        for message in messages:
            if message.is_unfinished:
                log.error("Gave up on part of a forecast for %s", message.target.label)
        return any(message.has_arrived for message in messages)

    async def aclose(self) -> None:
        await self._sink.stop()


class _ChatMessage:
    """One forecast on its way to one chat, and what that chat still lacks of it."""

    def __init__(
        self, target: ChatTarget, bodies: Sequence[str], pictures: Sequence[tuple[str, bytes]]
    ) -> None:
        self.target = target
        #: Whether any of it is in the chat, as far as anyone can tell.
        self.has_arrived = False
        #: The longest Telegram asked to wait at the last attempt.
        self.asked_seconds = 0.0
        self._bodies = list(bodies)
        self._albums = [
            pictures[begins : begins + TelegramSink.ALBUM_LIMIT]
            for begins in range(0, len(pictures), TelegramSink.ALBUM_LIMIT)
        ]
        self._fits_a_caption = (
            len(pictures) == len(bodies) == 1 and len(bodies[0]) <= MAX_CAPTION_CHARS
        )
        self._first_message_id: str | None = None

    @property
    def is_unfinished(self) -> bool:
        return bool(self._bodies or self._albums)

    async def advance(self, sink: TelegramSink) -> None:
        """Send what is left, in order, up to the first part Telegram puts off."""
        self.asked_seconds = 0.0
        if self._fits_a_caption and self._bodies:
            [[(_, image_png)]] = self._albums
            receipt = await sink.post_photo(self.target, image_png, boxed(self._bodies[0]))
            if self._is_put_off(receipt):
                return
            self._albums = []
            if receipt.has_arrived:
                self._bodies = []
            # Refused as a photo, it may still be taken as text.
            self._fits_a_caption = False
        while self._bodies:
            receipt = await sink.post_message(self.target, self._bodies[0])
            if self._is_put_off(receipt):
                return
            self._first_message_id = self._first_message_id or receipt.message_id
            del self._bodies[0]
        if not self.has_arrived:
            # Pictures without their text would say nothing.
            self._albums = []
        while self._albums:
            receipt = await sink.post_album(
                self.target, self._albums[0], reply_to_message_id=self._first_message_id
            )
            if self._is_put_off(receipt):
                return
            del self._albums[0]

    def _is_put_off(self, receipt: SendReceipt) -> bool:
        self.has_arrived = self.has_arrived or receipt.has_arrived
        if receipt.verdict is not SendVerdict.POSTPONED:
            return False
        self.asked_seconds = receipt.wait_seconds or 0.0
        return True


def format_results(results: Sequence[ForecastResult]) -> list[str]:
    """One message of one model, split where it would be too long.

    A note every symbol carries word for word is about the model, so it is said once at
    the end of each message instead of under each symbol.
    """
    spoken = [result for result in results if result.lines or result.note]
    if not spoken:
        return []
    notes: dict[str, set[str]] = {}
    for result in spoken:
        notes.setdefault(result.timeframe, set()).add(result.note)
    is_one_timeframe = len(notes) == 1
    shared_notes = {
        timeframe: next(iter(said)) for timeframe, said in notes.items() if len(said) == 1
    }
    closing = [
        clipped(
            escaped(note if is_one_timeframe else f"{timeframe}: {note}"),
            MAX_NOTE_CHARS // len(shared_notes),
        )
        for timeframe, note in shared_notes.items()
        if note
    ]
    footer = "\n".join(["", DIVIDER, *closing]) if closing else ""
    room = MAX_BODY_CHARS - len(footer)
    title = f"{escaped(spoken[0].model)} · {escaped('/'.join(notes))}"
    header = f"{emoji_constants.BAR_CHART} {title}\n{DIVIDER}"
    bodies: list[str] = []
    pending = ""
    for result in spoken:
        if result.timeframe in shared_notes:
            result = result.model_copy(update={"note": ""})
        section = clipped(_section(result, names_timeframe=not is_one_timeframe), room)
        if pending and len(pending) + len(section) > room:
            bodies.append(pending)
            pending = ""
        pending = f"{pending}\n\n{section}" if pending else section
    bodies.append(pending)
    return [f"{header}\n{body}{footer}" for body in bodies]


def _section(result: ForecastResult, *, names_timeframe: bool) -> str:
    title = escaped(f"{result.symbol} {result.timeframe}" if names_timeframe else result.symbol)
    if result.as_of is not None:
        title += f" · {display_moment(result.as_of)}"
    return "\n".join([title, *(f" {row}" for row in finding_rows(result))])


__all__ = ["ForecastNotifier", "format_results"]
