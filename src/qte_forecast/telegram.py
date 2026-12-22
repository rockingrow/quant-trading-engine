"""Scheduled forecasts as Telegram messages.

A symbol has one picture in a message. With a single picture the text is its caption.
With more, the text comes first and the pictures follow as an album replying to it: an
album shows its captions one at a time, and eight of them would be eight notifications.

Once a forecast has its answer, the same messages are edited: the picture is replaced,
and the text shrinks to what each level did. Nobody is notified twice.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal, TypedDict

from qte_shared import emoji_constants
from qte_shared.config import settings
from qte_shared.db.forecasts import StoredForecast, StoredMessage
from qte_shared.forecasts import (
    ForecastLine,
    ForecastOutcome,
    ForecastResult,
    OutcomeState,
    SymbolForecast,
)
from qte_shared.forecasts.rendering import display_moment, finding_rows
from qte_shared.logging_setup import get_logger
from qte_shared.notifications import (
    ChatTarget,
    EditOutcome,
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


class PartReceipt(TypedDict):
    """Final Telegram response for one text, captioned photo or group of photos."""

    verdict: str
    message_ids: list[str]


@dataclass(frozen=True)
class ForecastDelivery:
    """An incomplete delivery may still be unsafe to replay as a whole."""

    status: Literal["confirmed", "quiet", "disabled", "partial", "unknown", "failed", "refused"]
    receipts: dict[str, dict[str, PartReceipt]] = field(default_factory=dict)
    missing_charts: tuple[str, ...] = ()

    @property
    def suppress_replay(self) -> bool:
        return self.status != "failed"

    def __bool__(self) -> bool:
        return self.status in {"confirmed", "quiet", "disabled"}


class ForecastNotifier:
    """Posts results to the forecast chats.

    Never to ``QTE_TELEGRAM__BROADCAST_CHAT_IDS``, which is the runner's position
    audience. The public forecast channels an operator manages with ``/broadcast``
    are passed to :meth:`send` per delivery, because they change while this runs.
    """

    def __init__(self, chat_ids: str, sink: TelegramSink | None = None) -> None:
        self._sink = sink or TelegramSink()
        self._targets: list[ChatTarget] = parse_chat_targets(
            chat_ids or settings.telegram.private_chat_ids
        )

    @property
    def active(self) -> bool:
        return bool(self._sink.configured and self._targets)

    @property
    def can_send(self) -> bool:
        """Whether there is a bot token, whichever chats a delivery names."""
        return self._sink.configured

    def describe(self) -> str:
        if self.active:
            return f"posting to {[target.label for target in self._targets]}"
        return "off (no token or no chat)"

    async def send(
        self,
        forecasts: Sequence[SymbolForecast],
        *,
        stopping: asyncio.Event | None = None,
        targets: Sequence[ChatTarget] | None = None,
    ) -> ForecastDelivery:
        """Post *forecasts* and report the outcome of every part, per destination.

        Symbols with nothing to report are left out, and where none has anything
        nothing is sent: that counts as delivered, as does a deployment with no chat.

        What Telegram puts off is sent again after a pause, to the chat that lacks it and
        no other. *stopping* cuts the pauses short. The same message is sent, not a new
        run's: a model that reports a pattern at the close confirming it has nothing to
        say about it at the next one.

        *targets* replace the configured chats for this one delivery: that is how the
        same message reaches the public channels.
        """
        chats = list(self._targets if targets is None else targets)
        results = [result for forecast in forecasts for result in forecast.results]
        bodies = format_results(results)
        if not bodies or not (self._sink.configured and chats):
            return ForecastDelivery("quiet" if not bodies else "disabled")
        stopping = stopping or asyncio.Event()
        pictures = [
            (escaped(forecast.symbol), forecast.image_png)
            for forecast in forecasts
            if forecast.image_png is not None
        ]
        messages = [_ChatMessage(target, bodies, pictures) for target in chats]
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
        missing = tuple(
            forecast.symbol
            for forecast in forecasts
            if forecast.image_png is None and any(result.chart for result in forecast.results)
        )
        if not missing and all(message.complete for message in messages):
            status = "confirmed"
        elif any(message.unknown for message in messages):
            status = "unknown"
        elif any(message.has_arrived for message in messages):
            status = "partial"
        elif any(message.refused for message in messages):
            status = "refused"
        else:
            status = "failed"
        delivery = ForecastDelivery(
            status, {message.target.stored_key: message.receipts for message in messages}, missing
        )
        if not delivery:
            log.error(
                "Forecast delivery %s for %s, incomplete chats=%d, missing charts=%s",
                status,
                results[0].model,
                sum(not message.complete for message in messages),
                missing,
            )
        return delivery

    async def refresh(
        self, message: StoredMessage, pictures: Mapping[str, bytes | None]
    ) -> tuple[dict[str, dict[str, Any]], bool]:
        """Bring *message* up to date in every chat that has it.

        *pictures* are the redrawn ones, by symbol; ``None`` leaves the one in the chat,
        and a symbol that is not there could not be drawn this time. Returns the parts the
        chats still hold, since a deleted one is not edited again, and whether nothing is
        left to do.
        """
        said = [[message.forecasts[forecast_id] for forecast_id in body] for body in message.layout]
        bodies = [format_review(forecasts) for forecasts in said]
        caption = boxed(format_review(said[0], MAX_CAPTION_CHARS))
        changed_bodies = {
            place
            for place, body in enumerate(message.layout)
            if not set(body).isdisjoint(message.unshown)
        }
        redrawn = {escaped(symbol): image_png for symbol, image_png in pictures.items()}
        changed_symbols = {
            escaped(message.forecasts[forecast_id].result.symbol) for forecast_id in message.unshown
        }
        remaining: dict[str, dict[str, Any]] = {}
        done = True
        for chat, parts in message.receipts.items():
            # ``<audience>:<chat>``, as the repository spells it.
            [target] = parse_chat_targets(chat.partition(":")[2])
            remaining[chat] = {}
            for part_name, receipt in parts.items():
                kind, _, named = part_name.partition(":")
                message_ids = list(receipt["message_ids"])
                symbols = named.split(",") if kind != "text" else [named]
                if len(symbols) != len(message_ids):
                    # Which of them arrived is unknown, so none can be told apart.
                    continue
                kept: list[str | None] = []
                for symbol, message_id in zip(symbols, message_ids, strict=True):
                    if message_id is None:
                        outcome = None
                    elif kind == "text":
                        place = int(named) - 1
                        if place not in changed_bodies:
                            outcome = EditOutcome.OK
                        else:
                            outcome = await self._sink.edit_message(
                                target, message_id, bodies[place]
                            )
                    elif symbol not in changed_symbols:
                        outcome = EditOutcome.OK
                    elif symbol not in redrawn:
                        outcome = EditOutcome.FAILED
                    elif (image_png := redrawn[symbol]) is not None:
                        outcome = await self._sink.edit_photo(
                            target,
                            message_id,
                            image_png,
                            caption if kind == "photo" else symbol,
                        )
                    elif kind == "photo":
                        outcome = await self._sink.edit_caption(target, message_id, caption)
                    else:
                        outcome = EditOutcome.OK
                    done = done and outcome is not EditOutcome.FAILED
                    is_gone = outcome is None or outcome is EditOutcome.MISSING
                    kept.append(None if is_gone else message_id)
                remaining[chat][part_name] = {**receipt, "message_ids": kept}
        return remaining, done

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
        self.unknown = False
        self.receipts: dict[str, PartReceipt] = {}
        self.refused = False
        self._text_number = 1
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

    @property
    def complete(self) -> bool:
        return not (self.refused or self.unknown or self.is_unfinished)

    async def advance(self, sink: TelegramSink) -> None:
        """Send what is left, in order, up to the first part Telegram puts off."""
        self.asked_seconds = 0.0
        if self._fits_a_caption and self._bodies:
            [[(symbol, image_png)]] = self._albums
            receipt = await sink.post_photo(self.target, image_png, boxed(self._bodies[0]))
            if self._record(f"photo:{symbol}", receipt):
                return
            self._albums = []
            if receipt.has_arrived:
                self._bodies = []
            # Refused as a photo, it may still be taken as text.
            self._fits_a_caption = False
        while self._bodies:
            receipt = await sink.post_message(self.target, self._bodies[0])
            if self._record(f"text:{self._text_number}", receipt):
                return
            self._text_number += 1
            self._first_message_id = self._first_message_id or receipt.message_id
            del self._bodies[0]
        if not self.has_arrived:
            # Pictures without their text would say nothing.
            self._albums = []
        while self._albums:
            pictures = self._albums[0]
            receipt = await sink.post_album(
                self.target, pictures, reply_to_message_id=self._first_message_id
            )
            symbols = ",".join(symbol for symbol, _ in pictures)
            split_album = len(pictures) > 1 and receipt.verdict is SendVerdict.REFUSED
            if self._record(f"media:{symbols}", receipt, replaced=split_album):
                return
            del self._albums[0]
            if split_album:
                # Telegram definitively rejected the group. Isolate a bad picture
                # without reissuing the text or any accepted or ambiguous upload.
                self._albums[:0] = [[picture] for picture in pictures]

    def _record(self, part_name: str, receipt: SendReceipt, *, replaced: bool = False) -> bool:
        """Keep only the latest attempt for this part. Return whether to pause."""
        self.receipts[part_name] = {
            "verdict": receipt.verdict.value,
            "message_ids": [receipt.message_id] if receipt.message_id else list(receipt.album_ids),
        }
        self.has_arrived = self.has_arrived or receipt.has_arrived
        if receipt.verdict is SendVerdict.UNKNOWN:
            self.unknown = True
        if receipt.verdict is SendVerdict.REFUSED and not replaced:
            self.refused = True
        if receipt.verdict is not SendVerdict.POSTPONED:
            return False
        self.asked_seconds = receipt.wait_seconds or 0.0
        return True


def format_results(results: Sequence[ForecastResult]) -> list[str]:
    """The texts of :func:`arranged_results`."""
    return [body for body, _ in arranged_results(results)]


def arranged_results(
    results: Sequence[ForecastResult],
) -> list[tuple[str, list[ForecastResult]]]:
    """One message of one model, split where it would be too long.

    Each text comes with the results it is about, in the order it says them.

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
    bodies: list[tuple[str, list[ForecastResult]]] = []
    pending = ""
    said_here: list[ForecastResult] = []
    for answer in spoken:
        result = answer
        if result.timeframe in shared_notes:
            result = result.model_copy(update={"note": ""})
        section = clipped(_section(result, names_timeframe=not is_one_timeframe), room)
        if pending and len(pending) + len(section) > room:
            bodies.append((pending, said_here))
            pending, said_here = "", []
        said_here.append(answer)
        pending = f"{pending}\n\n{section}" if pending else section
    bodies.append((pending, said_here))
    return [(f"{header}\n{body}{footer}", said) for body, said in bodies]


_OUTCOME_MARKS = {
    OutcomeState.REACHED: emoji_constants.FORECAST_REACHED,
    OutcomeState.INVALIDATED: emoji_constants.FORECAST_INVALIDATED,
    OutcomeState.EXPIRED: emoji_constants.FORECAST_EXPIRED,
    OutcomeState.LOST: emoji_constants.FORECAST_LOST,
}
_OUTCOME_WORDS = {
    OutcomeState.REACHED: "reached",
    OutcomeState.INVALIDATED: "broken",
    OutcomeState.EXPIRED: "expired",
    OutcomeState.LOST: "no candles to tell",
}


def format_review(forecasts: Sequence[StoredForecast], limit: int = MAX_BODY_CHARS) -> str:
    """One text of a message, once some of its forecasts have their answer.

    The picture says what happened, so an answered forecast is one short row for each
    level: no chance, no baseline, no note. One still open keeps its findings, but not
    its note: the first message said a shared one once, and under every symbol it would
    push the last of them out of the text.
    """
    timeframes = list(dict.fromkeys(entry.result.timeframe for entry in forecasts))
    title = f"{forecasts[0].result.model} · {'/'.join(timeframes)}"
    sections = [
        _reviewed_section(entry, names_timeframe=len(timeframes) > 1)
        if entry.is_answered
        else _section(
            entry.result.model_copy(update={"note": ""}), names_timeframe=len(timeframes) > 1
        )
        for entry in forecasts
    ]
    body = "\n\n".join(sections)
    return clipped(f"{emoji_constants.BAR_CHART} {escaped(title)}\n{DIVIDER}\n{body}", limit)


def _reviewed_section(forecast: StoredForecast, *, names_timeframe: bool) -> str:
    result = forecast.result
    title = f"{result.symbol} {result.timeframe}" if names_timeframe else result.symbol
    rows = [
        f" {_reviewed_row(line, outcome)}"
        for line, outcome in zip(result.lines, forecast.outcomes, strict=True)
        if line.target is not None
    ]
    return "\n".join([f"{escaped(title)} · {display_moment(result.as_of)}", *rows])


def _reviewed_row(line: ForecastLine, outcome: ForecastOutcome | None) -> str:
    label = escaped(line.label)
    if outcome is None:
        return f"{emoji_constants.FORECAST_OPEN} {label} · open"
    said = _OUTCOME_WORDS[outcome.state]
    if outcome.bars:
        said += f" · {outcome.bars} bar{'' if outcome.bars == 1 else 's'}"
    return f"{_OUTCOME_MARKS[outcome.state]} {label} · {said}"


def _section(result: ForecastResult, *, names_timeframe: bool) -> str:
    title = escaped(f"{result.symbol} {result.timeframe}" if names_timeframe else result.symbol)
    if result.as_of is not None:
        title += f" · {display_moment(result.as_of)}"
    return "\n".join([title, *(f" {row}" for row in finding_rows(result))])


__all__ = [
    "ForecastDelivery",
    "ForecastNotifier",
    "arranged_results",
    "format_results",
    "format_review",
]
