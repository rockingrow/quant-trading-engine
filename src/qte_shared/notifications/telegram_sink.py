"""Telegram Bot API calls for the position-lifecycle message.

Ported from ``algo-trading-broker``'s ``broker/services/notification_service.py``
so a cycle reads the same way in a chat whichever service posted it: the same
comma-separated chat-id lists, the same forum-topic suffix, the same ``<pre>``
box, and the same tri-state answer to an edit.

Everything here is best-effort and never raises. A notification is downstream
of a trade that has already happened: an unreachable Bot API must cost the chat
its update, never the runner its loop. What it does *not* do is retry behind
the caller's back — ``EditOutcome`` hands that decision to
:mod:`qte_strategy_engine.telegram_notify`, which is the half that knows what
the cycle currently looks like.
"""

from __future__ import annotations

import asyncio
import html
import json
import re
from collections.abc import Sequence
from enum import Enum
from typing import Any, NamedTuple

try:
    import httpx
except ImportError:  # pragma: no cover - exercised by an image without the extra
    # Shipped by the ``broker`` and ``tiingo`` extras, which every image that
    # could want Telegram already installs. An image built without either keeps
    # importing this module and simply never sends: `configured` stays False,
    # the same answer as "no token".
    httpx = None  # type: ignore[assignment]

from qte_shared.config import settings
from qte_shared.logging_setup import get_logger

log = get_logger(__name__)

#: A chat id carrying a forum topic, e.g. ``-1002173777783_924584``. Only a
#: *numeric* chat id may be suffixed this way: a channel username can itself
#: contain underscores (``@my_group_2``), so splitting those would invent a
#: topic out of part of the name.
CHAT_TOPIC_PATTERN = re.compile(r"(?P<chat>-?\d+)_(?P<topic>\d+)")


def boxed(message_text: str) -> str:
    """Wrap a body in the preformatted box every QTE/broker notification uses."""
    return f"<pre>{message_text.strip()}</pre>"


def escaped(value: Any) -> str:
    """Text safe to drop into a body, which Telegram parses as HTML.

    ``parse_mode=HTML`` means an unescaped ``<`` or ``&`` anywhere in the body
    is a parse error, and the Bot API then rejects the *whole* message with
    "can't parse entities" — the chat loses the update entirely. Numbers cannot
    carry one, but free text can: a delivery error is exception text
    (``<ConnectError ...>``), a traceback frame reads ``in <module>``, and a
    strategy's own indicator names are whatever its private repo called them.

    Applied per field rather than to a finished body, because the body carries
    markup of our own — the ``</pre><pre>`` seams that split it into boxes.
    """
    return html.escape(str(value), quote=False)


def clipped(message_text: str, limit: int, *, marker: str = "… truncated") -> str:
    """*message_text* cut to *limit* characters, with *marker* where it was cut.

    Always applied **after** :func:`escaped`, never before: escaping expands
    text (one ``&`` becomes five characters), so a limit enforced first bounds
    nothing. A cut that lands inside an entity would leave a bare ``&lt``, so
    the tail is trimmed back to the last complete one.
    """
    if len(message_text) <= limit:
        return message_text
    kept = message_text[:limit]
    # Prefer a line boundary, so a clipped block still reads as whole lines —
    # but not when that throws away most of what fits. A traceback's last frame
    # or a single huge line would otherwise be cut back to the header.
    head, separator, _ = kept.rpartition("\n")
    if separator and len(head) >= limit // 2:
        kept = head
    ampersand = kept.rfind("&")
    if ampersand != -1 and ";" not in kept[ampersand:]:
        kept = kept[:ampersand]
    return f"{kept.rstrip()}\n{marker}"


class ChatTarget(NamedTuple):
    """One Telegram destination: a chat, optionally a topic inside it.

    ``message_thread_id`` is the Bot API's name for a forum topic. Sending
    without it lands the message in the group's *General* topic, which is why a
    group with topics enabled needs the id carried all the way down to the
    payload.
    """

    chat_id: str
    message_thread_id: int | None = None

    @property
    def label(self) -> str:
        """Identify this target in a log line."""
        if self.message_thread_id is None:
            return self.chat_id
        return f"{self.chat_id} (topic {self.message_thread_id})"

    @property
    def stored_key(self) -> str:
        """How this target is spelled in a cycle's ``messages`` map."""
        if self.message_thread_id is None:
            return self.chat_id
        return f"{self.chat_id}_{self.message_thread_id}"


def parse_chat_targets(raw_setting: str | None) -> list[ChatTarget]:
    """Parse a chat-id setting into the chats (and topics) to deliver to.

    The value is a comma-separated list, so one audience can fan out to several
    groups: ``"-1001111111111,-1002173777783_924584,@public_channel"``.

    An entry of the form ``<chat id>_<topic id>`` addresses a *topic* inside a
    supergroup that has the Topics feature switched on — the shape Telegram
    itself shows in a topic link (``t.me/c/2173777783/924584``). It is split
    back into the chat and its ``message_thread_id``; everything else is passed
    through untouched, so plain ids, user ids and ``@username`` handles keep
    working.

    An empty setting yields no targets, which is how an audience is switched
    off. Blank entries are skipped and duplicates collapse, so a stray comma or
    a chat listed twice costs nothing and never double-posts.
    """
    if not raw_setting:
        return []

    targets: list[ChatTarget] = []
    for entry in raw_setting.split(","):
        entry = entry.strip()
        # "-" is how a disabled audience is spelled in the broker's own
        # .env.example; treat it as blank rather than as a chat named "-".
        if not entry or entry == "-":
            continue
        topic_match = CHAT_TOPIC_PATTERN.fullmatch(entry)
        target = (
            ChatTarget(topic_match["chat"], int(topic_match["topic"]))
            if topic_match
            else ChatTarget(entry)
        )
        if target not in targets:
            targets.append(target)
    return targets


class EditOutcome(Enum):
    """Result of trying to rewrite an existing cycle message.

    A tri-state, not a bool, because the caller reacts differently to each: an
    OK edit keeps the stored id, a MISSING one falls back to a fresh send (the
    message is gone from the chat and cannot be edited), and a FAILED one keeps
    the id and lets the next action try again — re-sending on a rate limit
    would duplicate the whole cycle in the chat.
    """

    OK = "OK"
    #: The message is gone or can no longer be edited — re-send to recover.
    MISSING = "MISSING"
    #: Transient failure — keep the message id and retry on the next action.
    FAILED = "FAILED"


class SendVerdict(Enum):
    """What became of a new message, for a caller that may send it again."""

    TAKEN = "TAKEN"
    #: Not now: a rate limit, an outage, or a connection that never came about.
    POSTPONED = "POSTPONED"
    #: Not ever: the same message would be refused again.
    REFUSED = "REFUSED"
    #: It went out and no answer came back, so the chat most likely has it.
    UNKNOWN = "UNKNOWN"


class SendReceipt(NamedTuple):
    """The answer to one new message."""

    verdict: SendVerdict
    message_id: str | None = None
    #: How long Telegram asked to wait, when it said so.
    wait_seconds: float | None = None
    #: In upload order. A media group returns a list of messages.
    album_ids: tuple[str, ...] = ()

    @property
    def has_arrived(self) -> bool:
        """Whether sending it again would show it twice, as far as anyone can tell."""
        return self.verdict in (SendVerdict.TAKEN, SendVerdict.UNKNOWN)


class _Exchange(NamedTuple):
    """One Bot API call: its response, or whether it may have arrived without one."""

    response: httpx.Response | None
    may_have_arrived: bool = False


#: Bot API error fragments (lower-cased) that mean the message is unrecoverable.
MESSAGE_GONE_MARKERS = (
    "message to edit not found",
    "message can't be edited",
    "message_id_invalid",
    # A chat the bot was removed from, or a user who never started it. Treated
    # as gone so the id is forgotten; the re-send that follows fails the same
    # way and is logged once, rather than every action retrying an edit.
    "chat not found",
    "bot was blocked by the user",
)


class TelegramSink:
    """Sends and edits Telegram messages. One class for all three uses.

    Stateless on purpose: the body arrives already rendered and escaped, and a
    ``message_id`` is handed in by whoever owns it, because what a message is
    *about* — a trade cycle in Postgres, an error record, a service coming up —
    is the caller's problem. All this holds is the token, the HTTP client and
    the two Bot API calls.
    """

    #: Most pictures one album may hold.
    ALBUM_LIMIT = 10

    def __init__(self, bot_token: str | None = None, *, http_timeout: float | None = None) -> None:
        self.enabled = settings.telegram.enabled
        self.bot_token = (
            bot_token if bot_token is not None else settings.telegram.bot_token
        ).strip()
        self._timeout = http_timeout if http_timeout is not None else settings.telegram.http_timeout
        self._client: httpx.AsyncClient | None = None

    # ── Lifecycle ─────────────────────────────────────────────────────

    @property
    def configured(self) -> bool:
        """Whether a call would do anything at all."""
        if httpx is None:
            if self.enabled and self.bot_token:
                log.warning(
                    "Telegram is configured but httpx is not installed in this image; "
                    "nothing will be sent. Build with the `broker` or `tiingo` extra."
                )
            return False
        return bool(self.enabled and self.bot_token)

    async def start(self) -> None:
        if self._client is None and self.configured:
            self._client = httpx.AsyncClient(timeout=self._timeout)

    async def stop(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    # ── Bot API ───────────────────────────────────────────────────────

    async def send_message(self, target: ChatTarget, message_text: str) -> str | None:
        """Post *message_text* to *target* and return Telegram's ``message_id``.

        ``None`` means nothing was sent, or that the send succeeded but its
        response could not be read: without an id the cycle cannot be edited
        later, so the caller must treat both as "no message to update".
        """
        return (await self.post_message(target, message_text)).message_id

    async def post_message(self, target: ChatTarget, message_text: str) -> SendReceipt:
        """:meth:`send_message`, saying what became of it."""
        if not self._ready(target):
            return SendReceipt(SendVerdict.REFUSED)
        exchange = await self._call("sendMessage", self._payload(target, message_text))
        receipt = _receipt("sendMessage", target, exchange)
        if receipt.verdict is SendVerdict.TAKEN and receipt.message_id is None:
            log.warning("Telegram sendMessage chat_id=%s returned no message_id", target.label)
        return receipt

    async def edit_message(
        self, target: ChatTarget, message_id: str, message_text: str
    ) -> EditOutcome:
        """Rewrite an already-sent cycle message.

        An edit Telegram rejects because the body is byte-identical
        (``message is not modified``) counts as OK — it is a no-op, and calling
        it a failure would make a re-delivered signal re-post the whole cycle.
        """
        if not self._ready(target):
            return EditOutcome.FAILED
        payload = self._payload(target, message_text)
        payload["message_id"] = message_id
        return await self._edit("editMessageText", target, payload)

    async def edit_caption(self, target: ChatTarget, message_id: str, caption: str) -> EditOutcome:
        """Rewrite the caption of a photo this bot sent, and leave the photo as it is."""
        if not self._ready(target):
            return EditOutcome.FAILED
        payload = {
            "chat_id": target.chat_id,
            "message_id": message_id,
            "caption": caption,
            "parse_mode": "HTML",
        }
        return await self._edit("editMessageCaption", target, payload)

    async def _edit(self, method: str, target: ChatTarget, payload: dict[str, Any]) -> EditOutcome:
        """One JSON edit, read the way every edit is."""
        response = (await self._call(method, payload)).response
        if response is None:
            return EditOutcome.FAILED
        if response.status_code == 200:
            return EditOutcome.OK
        body = (response.text or "").lower()
        if "message is not modified" in body:
            return EditOutcome.OK
        log.error(
            "Telegram %s failed chat_id=%s message_id=%s: %s",
            method,
            target.label,
            payload["message_id"],
            response.text,
        )
        if any(marker in body for marker in MESSAGE_GONE_MARKERS):
            return EditOutcome.MISSING
        return EditOutcome.FAILED

    async def send_photo(
        self,
        target: ChatTarget,
        image_png: bytes,
        caption: str,
        *,
        reply_to_message_id: str | None = None,
    ) -> str | None:
        """Post a PNG to *target*, as a reply when *reply_to_message_id* is given.

        ``allow_sending_without_reply`` keeps a chart whose message was deleted
        from being lost to a 400: it lands as a plain photo instead. Returns the
        photo's ``message_id``, which an exit chart later edits in place.
        """
        receipt = await self.post_photo(
            target, image_png, caption, reply_to_message_id=reply_to_message_id
        )
        return receipt.message_id

    async def post_photo(
        self,
        target: ChatTarget,
        image_png: bytes,
        caption: str,
        *,
        reply_to_message_id: str | None = None,
    ) -> SendReceipt:
        """:meth:`send_photo`, saying what became of it."""
        if not self._ready(target):
            return SendReceipt(SendVerdict.REFUSED)
        fields = self._media_fields(target)
        fields["caption"] = caption
        fields["parse_mode"] = "HTML"
        if reply_to_message_id:
            fields["reply_parameters"] = json.dumps(
                {"message_id": int(reply_to_message_id), "allow_sending_without_reply": True}
            )
        exchange = await self._call_multipart(
            "sendPhoto", fields, {"photo": ("chart.png", image_png, "image/png")}
        )
        return _receipt("sendPhoto", target, exchange)

    async def post_album(
        self,
        target: ChatTarget,
        pictures: Sequence[tuple[str, bytes]],
        *,
        reply_to_message_id: str | None = None,
    ) -> SendReceipt:
        """Post up to :attr:`ALBUM_LIMIT` ``(caption, PNG)`` pictures as one message.

        Every picture counts against the 20 messages a minute one group accepts, so an
        album meets that limit long before text does. Waiting is the caller's decision.
        """
        if not self._ready(target):
            return SendReceipt(SendVerdict.REFUSED)
        if len(pictures) == 1:
            # The Bot API wants at least two for an album.
            [(caption, image_png)] = pictures
            return await self.post_photo(
                target, image_png, caption, reply_to_message_id=reply_to_message_id
            )
        fields = self._media_fields(target)
        if reply_to_message_id:
            fields["reply_parameters"] = json.dumps(
                {"message_id": int(reply_to_message_id), "allow_sending_without_reply": True}
            )
        fields["media"] = json.dumps(
            [
                {
                    "type": "photo",
                    "media": f"attach://chart{place}",
                    "caption": caption,
                    "parse_mode": "HTML",
                }
                for place, (caption, _) in enumerate(pictures)
            ]
        )
        files = {
            f"chart{place}": (f"chart{place}.png", image_png, "image/png")
            for place, (_, image_png) in enumerate(pictures)
        }
        exchange = await self._call_multipart("sendMediaGroup", fields, files)
        return _receipt("sendMediaGroup", target, exchange, album_size=len(pictures))

    async def edit_photo(
        self, target: ChatTarget, message_id: str, image_png: bytes, caption: str
    ) -> EditOutcome:
        """Replace the image (and caption) of a photo this bot sent.

        ``editMessageMedia`` with a fresh upload: the Bot API allows a new file
        on any non-inline message and sets no time limit on a bot editing its
        own. The caption is always sent, because what the API does with an
        omitted one is undocumented.
        """
        if not self._ready(target):
            return EditOutcome.FAILED
        fields = self._media_fields(target)
        fields["message_id"] = message_id
        fields["media"] = json.dumps(
            {"type": "photo", "media": "attach://chart", "caption": caption, "parse_mode": "HTML"}
        )
        exchange = await self._call_multipart(
            "editMessageMedia", fields, {"chart": ("chart.png", image_png, "image/png")}
        )
        response = exchange.response
        if response is None:
            return EditOutcome.FAILED
        if response.status_code == 200:
            return EditOutcome.OK
        body = (response.text or "").lower()
        if "message is not modified" in body:
            return EditOutcome.OK
        log.error(
            "Telegram editMessageMedia failed chat_id=%s message_id=%s: %s",
            target.label,
            message_id,
            response.text,
        )
        if any(marker in body for marker in MESSAGE_GONE_MARKERS):
            return EditOutcome.MISSING
        return EditOutcome.FAILED

    # ── Internals ─────────────────────────────────────────────────────

    @staticmethod
    def _media_fields(target: ChatTarget) -> dict[str, Any]:
        """Form fields for a multipart call: everything is a string there."""
        fields: dict[str, Any] = {"chat_id": target.chat_id}
        if target.message_thread_id is not None:
            fields["message_thread_id"] = str(target.message_thread_id)
        return fields

    async def _call_multipart(
        self, method: str, fields: dict[str, Any], files: dict[str, tuple[str, bytes, str]]
    ) -> _Exchange:
        """One multipart Bot API call (an upload)."""
        client = self._client
        owns_client = client is None
        if client is None:
            client = httpx.AsyncClient(timeout=self._timeout)
        try:
            return _Exchange(
                await client.post(
                    f"https://api.telegram.org/bot{self.bot_token}/{method}",
                    data=fields,
                    files=files,
                    # An upload is ~100 KB, not a few hundred bytes of JSON; a slow
                    # uplink needs more than the text timeout to push it out.
                    timeout=max(self._timeout, 30.0),
                )
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - notifications never reach the trade path
            log.error("Telegram %s raised for chat_id=%s: %r", method, fields["chat_id"], exc)
            return _Exchange(None, may_have_arrived=_may_have_arrived(exc))
        finally:
            if owns_client:
                await client.aclose()

    def _ready(self, target: ChatTarget) -> bool:
        if httpx is None or not self.enabled:
            log.debug("Telegram notifications are disabled")
            return False
        if not self.bot_token:
            log.warning("QTE_TELEGRAM__BOT_TOKEN must be set to notify a chat")
            return False
        return bool(target.chat_id)

    def _payload(self, target: ChatTarget, message_text: str) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "chat_id": target.chat_id,
            "text": boxed(message_text),
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }
        # Only for topic targets: the Bot API answers "400 Bad Request: message
        # thread not found" when a group has no such thread.
        if target.message_thread_id is not None:
            payload["message_thread_id"] = target.message_thread_id
        return payload

    async def _call(self, method: str, payload: dict[str, Any]) -> _Exchange:
        """One Bot API call. One without a response has been logged."""
        client = self._client
        owns_client = client is None
        if client is None:
            client = httpx.AsyncClient(timeout=self._timeout)
        try:
            return _Exchange(
                await client.post(
                    f"https://api.telegram.org/bot{self.bot_token}/{method}", json=payload
                )
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - notifications never reach the trade path
            log.error("Telegram %s raised for chat_id=%s: %r", method, payload["chat_id"], exc)
            return _Exchange(None, may_have_arrived=_may_have_arrived(exc))
        finally:
            if owns_client:
                await client.aclose()


def _may_have_arrived(failure: Exception) -> bool:
    """Whether Telegram may hold the request although its answer never came.

    Not when no connection was made, or when it broke off before all was written.
    """
    return not isinstance(
        failure,
        httpx.ConnectError
        | httpx.ConnectTimeout
        | httpx.PoolTimeout
        | httpx.WriteError
        | httpx.WriteTimeout,
    )


def _receipt(
    method: str, target: ChatTarget, exchange: _Exchange, *, album_size: int = 0
) -> SendReceipt:
    """Read what became of one new message, and log it when the chat may lack it."""
    response = exchange.response
    if response is None:
        lost = SendVerdict.UNKNOWN if exchange.may_have_arrived else SendVerdict.POSTPONED
        return SendReceipt(lost)
    if response.status_code == 200:
        identifiers = _message_ids(response, target, album_size)
        if len(identifiers) != (album_size or 1):
            log.error("Telegram %s returned incomplete delivery evidence", method)
            return SendReceipt(SendVerdict.UNKNOWN, album_ids=identifiers if album_size else ())
        if album_size:
            return SendReceipt(SendVerdict.TAKEN, album_ids=identifiers)
        return SendReceipt(SendVerdict.TAKEN, message_id=identifiers[0])
    log.error("Telegram %s failed chat_id=%s: %s", method, target.label, response.text)
    if response.status_code == 504:
        return SendReceipt(SendVerdict.UNKNOWN)
    if response.status_code == 429 or response.status_code >= 500:
        return SendReceipt(SendVerdict.POSTPONED, wait_seconds=_retry_after(response))
    return SendReceipt(SendVerdict.REFUSED)


def _retry_after(response: httpx.Response) -> float | None:
    """Seconds a rate-limited call should wait, when Telegram says so."""
    try:
        return float(response.json()["parameters"]["retry_after"])
    except Exception:  # noqa: BLE001 - notifications never reach the trade path
        return None


def _message_ids(response: httpx.Response, target: ChatTarget, album_size: int) -> tuple[str, ...]:
    """Accept only distinct message IDs for the requested destination."""
    try:
        payload = response.json()
    except Exception:  # noqa: BLE001 - notifications never reach the trade path
        return ()
    if not isinstance(payload, dict) or payload.get("ok") is not True:
        return ()
    result = payload.get("result")
    messages = result if album_size else [result]
    if not isinstance(messages, list) or len(messages) > (album_size or 1):
        return ()
    identifiers = []
    for message in messages:
        if not isinstance(message, dict):
            continue
        message_id = message.get("message_id")
        if type(message_id) is not int or message_id <= 0:
            continue
        destination = message.get("chat")
        if isinstance(destination, dict) and not target.chat_id.startswith("@"):
            if str(destination.get("id")) != target.chat_id:
                continue
        if target.message_thread_id is not None and (
            message.get("message_thread_id", target.message_thread_id) != target.message_thread_id
        ):
            continue
        identifiers.append(str(message_id))
    return tuple(dict.fromkeys(identifiers))
