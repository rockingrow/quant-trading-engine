"""A thin, reconnect-aware NATS wrapper shared by every service.

Core NATS carries market data: at 20 ticks a second a dropped message is
replaced by a fresher one a moment later, so paying JetStream's persistence
cost for it would buy nothing. Signals are the opposite — losing one loses a
trade — and those go out over JetStream, which is why :meth:`publish_jetstream`
exists alongside :meth:`publish`.

Every connection is authenticated: NATS is reached from other machines —
over the tailnet or a published port — rather than only over a compose-private
network, so :meth:`connect` refuses an empty token instead of falling back to
anonymous access.

A bus built with ``recover=True`` outlives its client: when nats-py closes one for
good, :mod:`qte_shared.bus.connection_keeper` opens another and the subscriptions
and reconnect hooks made here are carried over to it.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from nats import errors as nats_errors
from nats.aio.client import Client as NATSClient
from nats.aio.msg import Msg
from nats.js import JetStreamContext
from nats.js import api as js_api
from nats.js import errors as js_errors

from qte_shared.bus import connection_keeper
from qte_shared.bus.connection_keeper import ConnectionKeeper
from qte_shared.config import settings
from qte_shared.logging_setup import get_logger

log = get_logger(__name__)

MessageHandler = Callable[[Msg], Awaitable[None]]


@dataclass(frozen=True, slots=True)
class _SubscriptionRequest:
    """What was asked for, so a replacement client can be asked again."""

    subject: str
    callback: MessageHandler
    queue: str


class NatsBus:
    """Owns one NATS connection and its JetStream context."""

    def __init__(
        self,
        url: str | None = None,
        token: str | None = None,
        name: str = "qte",
        user: str = "",
        *,
        recover: bool = False,
    ) -> None:
        """*recover* is for a service that lives on this connection.

        Leave it off for a command that ends, and for an owner that waits on
        :meth:`wait_closed` and builds a new bus itself.
        """
        # The name goes with the password: a caller that brings a token of its
        # own must not have it presented under the login of QTE's bus.
        if token is None:
            user = settings.nats.user
        self._url = url or settings.nats.url
        self._token = token if token is not None else settings.nats.token
        self._name = name
        #: Login name; the token is then its password. Blank = plain token.
        self._user = user
        self._nc: NATSClient | None = None
        self._js: JetStreamContext | None = None
        self._subscriptions: list[_SubscriptionRequest] = []
        # Set while closing on purpose, so the drain's own disconnect callback
        # is not logged as an outage.
        self._closing = False
        #: When each error of the current outage was last logged at ERROR.
        self._outage_errors: dict[str, float] = {}
        #: Called after every re-established connection, in registration order.
        self._reconnect_hooks: list[Callable[[], Awaitable[None]]] = []
        #: Set once nats-py gives the connection up for good (reconnects
        #: exhausted, or a deliberate close), so a consumer can wait on it
        #: instead of polling :attr:`NATSClient.is_closed`.
        self._closed = asyncio.Event()
        #: What the client reported while it was being opened. nats-py keeps
        #: retrying a refused login, so the dial itself only ever times out.
        self._dial_error: Exception | None = None
        self._keeper = ConnectionKeeper(name, self._lost_reason, self._reopen) if recover else None

    # ── Lifecycle ─────────────────────────────────────────────────────

    @property
    def is_connected(self) -> bool:
        return self._nc is not None and self._nc.is_connected

    @property
    def nc(self) -> NATSClient:
        if self._nc is None:
            raise RuntimeError("NATS is not connected — call connect() first")
        return self._nc

    @property
    def js(self) -> JetStreamContext:
        """JetStream context, created lazily on first use."""
        if self._js is None:
            self._js = self.nc.jetstream()
        return self._js

    async def connect(self) -> None:
        if self.is_connected:
            return
        self._nc = await self._dial()
        # The context belongs to the client it was made from.
        self._js = None
        if self._keeper is not None:
            self._keeper.start()

    async def _dial(self) -> NATSClient:
        """Open one client, or raise once ``connect_timeout`` has passed."""
        # Token authentication is mandatory. The bus is reached from other
        # machines, over the tailnet or a published port, so an anonymous
        # connection is not a local-development convenience any more. Refuse
        # before dialling rather than trust a server that allows it.
        if not self._token:
            raise RuntimeError(
                f"NATS at {self._url} requires a token — set QTE_NATS__TOKEN "
                "(or ALGO_BROKER__NATS_TOKEN for the broker's own cluster, "
                "QTE_MT5__NATS_TOKEN for an ingester's)"
            )
        options: dict[str, Any] = {
            "servers": [self._url],
            "name": self._name,
            "connect_timeout": settings.nats.connect_timeout,
            "max_reconnect_attempts": settings.nats.max_reconnect_attempts,
            "reconnect_time_wait": settings.nats.reconnect_time_wait,
            "drain_timeout": settings.nats.drain_timeout,
            "disconnected_cb": self._on_disconnected,
            "reconnected_cb": self._on_reconnected,
            "error_cb": self._on_error,
            "closed_cb": self._on_closed,
        }
        # Never as ``nats://user:password@host``: the URL is logged below.
        if self._user:
            options["user"] = self._user
            options["password"] = self._token
            # A role may listen on its own inbox only: under the default
            # ``_INBOX`` JetStream delivers the broker's own messages.
            options["inbox_prefix"] = f"_INBOX_{self._user}"
        else:
            options["token"] = self._token

        # nats-py applies ``max_reconnect_attempts`` to the *initial* connect as
        # well, so -1 (retry forever once we are up, which is what we want for a
        # live feed) would make a first connect against a dead server block
        # indefinitely. Bounding it here keeps the two behaviours separate: a
        # startup that cannot reach NATS fails fast and the caller decides
        # whether that is fatal, while a connection that was once established
        # still reconnects without limit.
        self._closed.clear()
        self._dial_error = None
        client = NATSClient()
        connected = False
        try:
            await asyncio.wait_for(client.connect(**options), timeout=settings.nats.connect_timeout)
            connected = True
        except TimeoutError as exc:
            within = f"within {settings.nats.connect_timeout:.1f}s"
            if self._dial_error is not None:
                raise ConnectionError(
                    f"NATS at {self._url} did not accept the connection {within}: "
                    f"{self._dial_error!r}"
                ) from exc
            raise ConnectionError(f"NATS at {self._url} did not answer {within}") from exc
        finally:
            # nats-py leaves the socket of a dial that was cut short open. Not
            # asked of the client: one that connected and dropped at once is
            # nats-py's to bring back.
            if not connected:
                await self._discard(client)
        self._outage_errors.clear()
        log.info("NATS connected url=%s name=%s", self._url, self._name)
        return client

    async def _discard(self, client: NATSClient) -> None:
        """Close a client that never connected, without reporting an outage."""

        async def close_quietly() -> None:
            try:
                await client.close()
            except Exception as exc:  # noqa: BLE001 - best effort, and logged
                log.debug("Closing a failed NATS client failed name=%s: %r", self._name, exc)

        # nats-py runs these inside ``close``, for a connection there never was.
        client._disconnected_cb = client._closed_cb = None
        client._error_cb = _ignore_error
        # In a task of its own: nats-py's ``close`` was seen to raise
        # ``CancelledError`` by itself when it interrupts its own reconnecting,
        # and here that would end the keeper that called.
        closing = asyncio.create_task(close_quietly())
        # Bounded: a dead peer must not hold up the next attempt.
        await asyncio.wait({closing}, timeout=settings.nats.connect_timeout)
        if not closing.done():
            closing.cancel()

    def _lost_reason(self) -> str | None:
        if self._nc is None or self._closing or not self._nc.is_closed:
            return None
        # As a repr: some of the client's exceptions have no text at all.
        return repr(self._nc.last_error) if self._nc.last_error else "no reason given"

    async def _reopen(self) -> None:
        """Replace a client that closed for good, with everything it was serving.

        Raises when the new one cannot be opened or does not confirm the
        subscriptions; :class:`ConnectionKeeper` then calls again later.
        """
        client = await self._dial()
        self._nc, self._js = client, None
        # Taken in the same step as the swap: a subscription made from here on
        # goes to the new client directly and must not be made twice.
        carried_over = tuple(self._subscriptions)
        try:
            for request in carried_over:
                await client.subscribe(request.subject, cb=request.callback, queue=request.queue)
            await client.flush(timeout=settings.nats.connect_timeout)
        except Exception:
            await client.close()
            raise
        log.info("NATS subscriptions restored name=%s count=%d", self._name, len(carried_over))
        await self._run_reconnect_hooks()

    async def close(self) -> None:
        if self._nc is None:
            return
        self._closing = True
        # First, or it would replace the client this is about to close.
        if self._keeper is not None:
            await self._keeper.stop()
        try:
            # Drain rather than close: in-flight publishes and queued messages
            # for our subscriptions get flushed instead of dropped on shutdown.
            await self._nc.drain()
        except Exception as exc:  # pragma: no cover - shutdown best effort  # noqa: BLE001 - best effort, and logged
            log.warning("NATS drain failed, closing hard: %s", exc)
            await self._nc.close()
        finally:
            self._nc = None
            self._js = None
            self._subscriptions.clear()
            self._closing = False
            log.info("NATS closed name=%s", self._name)

    async def wait_closed(self) -> None:
        """Return once the connection is closed for good, not merely dropped."""
        await self._closed.wait()

    async def _on_closed(self) -> None:
        self._closed.set()
        if self._keeper is not None:
            self._keeper.wake()

    async def _on_disconnected(self) -> None:
        if self._closing:
            return
        log.warning("NATS disconnected name=%s", self._name)

    def on_reconnect(self, hook: Callable[[], Awaitable[None]]) -> None:
        """Run *hook* each time the connection comes back, on this client or a new one.

        Core NATS delivers nothing published while a subscriber was away, so
        whoever depends on hearing something says here what to do about the
        part it may have missed.
        """
        self._reconnect_hooks.append(hook)

    async def _on_reconnected(self) -> None:
        self._outage_errors.clear()
        log.info("NATS reconnected name=%s url=%s", self._name, self._url)
        await self._run_reconnect_hooks()

    async def _run_reconnect_hooks(self) -> None:
        for hook in self._reconnect_hooks:
            try:
                await hook()
            except Exception:
                # One hook failing must not cost the others, nor nats-py its callback.
                log.exception("A reconnect hook failed name=%s", self._name)

    async def _on_error(self, exc: Exception) -> None:
        self._dial_error = exc
        # nats-py reports a drain that ran out of time through the error
        # callback and then closes the connection anyway, so during our own
        # shutdown it describes a slow close, not an outage. Logging it at
        # ERROR paged the operator every time a subscription was slow to
        # drain; the close itself is still logged right after.
        if self._closing and isinstance(exc, nats_errors.DrainTimeoutError):
            log.warning(
                "NATS drain timed out after %.1fs name=%s — closing anyway",
                settings.nats.drain_timeout,
                self._name,
            )
            return
        if self._keeper is not None and self._keeper.recovering:
            # One refused attempt of an outage the keeper already reported.
            log.warning("NATS error while reopening name=%s: %r", self._name, exc)
            return
        log.log(self._error_level(exc), "NATS error name=%s: %r", self._name, exc)

    def _error_level(self, exc: Exception) -> int:
        """ERROR, but WARNING for one that this outage has already reported.

        ERROR is mirrored to Telegram, and nats-py reports the same error for
        every failed attempt. It is repeated at the keeper's interval, because
        nothing else tells the operator that a dropped connection stays away.
        """
        if self.is_connected:
            return logging.ERROR
        current = time.monotonic()
        reported_at = self._outage_errors.get(repr(exc))
        if reported_at is not None and current - reported_at < connection_keeper.REMINDER_SECONDS:
            return logging.WARNING
        self._outage_errors[repr(exc)] = current
        return logging.ERROR

    # ── Publish ───────────────────────────────────────────────────────

    async def publish(self, subject: str, payload: dict[str, Any] | bytes) -> None:
        """Fire-and-forget core publish — used for ticks and candle closes."""
        data = payload if isinstance(payload, bytes) else _encode(payload)
        await self.nc.publish(subject, data)

    async def confirm_published(self, *, timeout: float = 5.0) -> None:
        """Return only once the server has every core publish made so far.

        :meth:`publish` returns as soon as nats-py has *buffered* the frame —
        and while the client is reconnecting it buffers without complaint, so a
        caller that deletes its own copy on return can lose what it published
        if the process stops before the connection comes back. A flush is a
        PING/PONG round trip behind those frames, so a normal return here means
        the server received them. Call it once after a batch of publishes.

        Raises ``ConnectionError`` when not connected; a flush that times out
        raises the client's timeout error.
        """
        if not self.is_connected:
            raise ConnectionError(f"NATS ({self._url}) is not connected")
        await self.nc.flush(timeout=timeout)

    async def publish_jetstream(
        self,
        subject: str,
        payload: dict[str, Any] | bytes,
        *,
        msg_id: str | None = None,
        timeout: float | None = None,
    ) -> js_api.PubAck:
        """Persisted publish, acknowledged by the stream.

        *msg_id* rides as ``Nats-Msg-Id``: inside the stream's duplicate window
        JetStream drops a second copy carrying an id it already stored, so a
        retry of a publish whose ack was merely slow cannot deliver the same
        signal to a worker twice.

        Raises ``ConnectionError`` when there is no live connection, because
        nats-py would otherwise buffer the write and let the caller sit out the
        full timeout waiting for an ack that can never arrive.
        """
        if not self.is_connected:
            raise ConnectionError(f"NATS ({self._url}) is not connected")
        data = payload if isinstance(payload, bytes) else _encode(payload)
        headers = {js_api.Header.MSG_ID.value: msg_id} if msg_id else None
        return await self.js.publish(subject, data, timeout=timeout, headers=headers)

    async def request(
        self, subject: str, payload: dict[str, Any] | bytes, timeout: float = 5.0
    ) -> dict[str, Any]:
        data = payload if isinstance(payload, bytes) else _encode(payload)
        reply = await self.nc.request(subject, data, timeout=timeout)
        return json.loads(reply.data)

    # ── Subscribe ─────────────────────────────────────────────────────

    async def subscribe(self, subject: str, handler: MessageHandler, queue: str = "") -> Any:
        """Subscribe with a handler wrapped so one bad message cannot kill the loop."""

        async def guarded(msg: Msg) -> None:
            try:
                await handler(msg)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("Handler failed for subject=%s", msg.subject)

        subscription = await self.nc.subscribe(subject, cb=guarded, queue=queue)
        self._subscriptions.append(_SubscriptionRequest(subject, guarded, queue))
        log.info("Subscribed subject=%s queue=%s", subject, queue or "-")
        return subscription

    async def ensure_stream(
        self,
        name: str,
        subjects: list[str],
        duplicate_window: float = 120.0,
        max_age: float | None = None,
    ) -> None:
        """Create the stream if absent; leave an existing one alone.

        QTE never reconfigures a stream it did not create — the broker owns
        ``SIGNALS`` and updating its retention from here would be QTE quietly
        editing another service's durability guarantees.
        """
        try:
            await self.js.stream_info(name)
            log.debug("JetStream stream %s already exists", name)
            return
        except js_errors.NotFoundError:
            # The one answer that means "create it". A timeout or a permission
            # error is not evidence the stream is missing, so it propagates.
            pass
        try:
            await self.js.add_stream(
                js_api.StreamConfig(
                    name=name,
                    subjects=subjects,
                    retention=js_api.RetentionPolicy.LIMITS,
                    storage=js_api.StorageType.FILE,
                    max_age=max_age,
                    duplicate_window=duplicate_window,
                )
            )
            log.info("JetStream stream created name=%s subjects=%s", name, subjects)
        except Exception as exc:  # noqa: BLE001 - best effort, and logged
            # Losing a create race with the broker (or another QTE replica) is
            # the expected outcome, not a failure.
            log.info("Could not create stream %s (may already exist): %s", name, exc)


async def _ignore_error(exc: Exception) -> None:
    """Error callback of a client that is being thrown away."""


def _encode(payload: dict[str, Any]) -> bytes:
    return json.dumps(payload, default=str, separators=(",", ":")).encode()
