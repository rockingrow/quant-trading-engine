"""The position chart: drawn at the entry, redrawn over itself at the close.

Each cycle gets one picture, replying to its Telegram message:

* at the **entry** a chart of the setup — :mod:`qte_strategy_engine.position_chart`
  draws the bars leading up to it with the entry, stop and targets;
* at the **close** (``TP2``, ``TP``, ``SL``, ``R_SL``, ``FLAT``) a chart of the whole
  trade, which *replaces* the entry picture in place (``editMessageMedia``)
  rather than adding a second one, so a cycle never shows two charts.

The same image goes three ways, each independently switchable
(``QTE_CHART__*``):

1. **QTE's own chats** — a reply under the lifecycle message
   :mod:`qte_strategy_engine.telegram_notify` keeps for each audience;
2. **the broker** — published on core NATS ``CHARTS.<strategy>``, where
   ``algo-trading-broker`` stores it and attaches it to *its* broadcast
   message, which becomes a photo (the public channel lives there). A signal
   needs delivery ``sent`` or ``sent_pending``. A close inferred from a bar has no delivery of its
   own, so it uses the entry's outcome. Shadow cycles stay local.
3. **disk** — a copy in ``data/chart_png/`` named
   ``<symbol>_<timeframe>_<signal_uxid>_<timestamp>.png``.

Behind the candles sit the forecasts alive on the symbol
(``QTE_CHART__SHOW_FORECASTS``). The broker and the broadcast chats are public, and a
model is private until ``/broadcast`` names it, so they get a picture of their own
whenever the two would differ.

**Nothing here is on the trade path.** :meth:`PositionChartNotifier.note` is
synchronous and cannot block or raise; one worker drains a bounded queue, the
render runs in a thread, and a full queue drops the chart, never the signal.

**The image may be ready before the message it replies to.** The lifecycle
text goes out on its own queue, and the broker's broadcast on its own
dispatcher, so neither is guaranteed to be in the chat yet. A chart for QTE's
chats therefore waits on a per-cycle line that retries with back-off until the
message id exists (``QTE_CHART__REPLY_RETRY_SECONDS``), and the exit chart of a
cycle waits behind that cycle's entry chart, so the edit always finds the photo
it replaces. The broker needs no wait: its first send posts the photo.

The entry levels and the photo ids live in Redis, not in the lifecycle row:
the exit chart needs the entry's levels after a restart, and a second writer
on the lifecycle row would race its read-modify-write.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import html
import json
import re
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from nats.aio.msg import Msg
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError

from qte_shared.bus import NatsBus, Subjects
from qte_shared.cache.redis_state import RedisState
from qte_shared.config import settings
from qte_shared.db.forecasts import ForecastRepository
from qte_shared.forecasts.broadcast import FORECAST_BROADCAST_FLAG, ForecastBroadcast
from qte_shared.forecasts.overlay import ForecastOverlay, limited, place_forecasts
from qte_shared.logging_setup import get_logger
from qte_shared.models import TERMINAL_ACTIONS, UXID_PATTERN, Candle, SignalAction
from qte_shared.notifications.telegram_sink import ChatTarget, EditOutcome, TelegramSink, escaped
from qte_shared.price_column import price_decimals
from qte_shared.timeframes import bucket_close, normalize_timeframe
from qte_strategy_engine.db.repository import SignalRepository, TelegramCycleRepository
from qte_strategy_engine.delivery_status import AMBIGUOUS, LIVE, DeliveryStatus
from qte_strategy_engine.position_chart import (
    ChartExit,
    ChartLevels,
    ChartWindow,
    charts_available,
    render_position_chart,
    select_window,
)

log = get_logger(__name__)

CHART_KIND_ENTRY = "entry"
CHART_KIND_EXIT = "exit"
#: A resting order inferred from a bar, with no corresponding exit signal.
BRACKET_SOURCE = "bracket"
#: Version of the ``CHARTS.<strategy>`` envelope. The broker refuses others.
CHART_SCHEMA_VERSION = 1
#: The audience of the lifecycle message that anyone may be reading.
PUBLIC_AUDIENCE = "broadcast"
#: Seconds a chart waits for the forecasts before it is drawn without them.
FORECAST_TIMEOUT = 2.0
#: Back-off between attempts to reply, in seconds; the last value repeats.
RETRY_DELAYS: tuple[float, ...] = (2.0, 4.0, 8.0, 15.0, 30.0)

#: What may appear in a file name. A broker symbol can carry a suffix
#: (``US500.cash``) or a slash (``BTC/USDT``); the slash would make a folder.
_UNSAFE_NAME = re.compile(r"[^A-Za-z0-9._-]+")
_HTML_TAG = re.compile(r"<[^>]+>")


def chart_kind(action: str) -> str | None:
    """``entry``, ``exit`` or None for an action that gets no chart (``TP1``)."""
    try:
        parsed = SignalAction(str(action))
    except ValueError:
        return None
    if parsed.is_entry:
        return CHART_KIND_ENTRY
    if parsed in TERMINAL_ACTIONS:
        return CHART_KIND_EXIT
    return None


def chart_file_name(symbol: str, timeframe: str, signal_uxid: str, moment: datetime) -> str:
    """``XAUUSD_M15_<uxid>_20261205T101500Z.png`` — one file per picture.

    The same shape the broker names its copies with, so a chart can be found
    by symbol, timeframe and cycle on either host.
    """
    stamp = moment.astimezone(UTC).strftime("%Y%m%dT%H%M%SZ")
    safe_symbol = _UNSAFE_NAME.sub("-", symbol) or "symbol"
    safe_timeframe = _UNSAFE_NAME.sub("-", timeframe) or "tf"
    return f"{safe_symbol}_{safe_timeframe}_{signal_uxid}_{stamp}.png"


def chart_caption(
    symbol: str, timeframe: str, levels: ChartLevels, exit_at: ChartExit | None
) -> str:
    """The short HTML caption under the picture; the message above has the rest."""
    decimals = price_decimals(
        [price for price in (levels.entry, levels.sl, levels.tp1, levels.tp2, levels.tp) if price]
    )

    def price(value: float | None) -> str:
        return "—" if value is None else f"{value:.{decimals}f}"

    header = f"<b>{escaped(symbol)} · {escaped(timeframe)} · {escaped(levels.side.upper())}</b>"
    if exit_at is None:
        targets = (
            f"TP {price(levels.tp)}"
            if levels.tp is not None
            else f"TP1 {price(levels.tp1)} | TP2 {price(levels.tp2)}"
        )
        return f"{header}\nEntry {price(levels.entry)} | SL {price(levels.sl)} | {targets}"
    outcome = "won" if exit_at.is_win(levels) else "lost"
    if exit_at.price == levels.entry:
        outcome = "break-even"
    return (
        f"{header}\nClosed by {escaped(exit_at.action.upper())} at {price(exit_at.price)} "
        f"({outcome}) — entry {price(levels.entry)}"
    )


def plain_caption(caption_html: str) -> str:
    """*caption_html* with its tags dropped and its entities decoded."""
    return html.unescape(_HTML_TAG.sub("", caption_html))


def broker_chart_envelope(delivery: ChartDelivery, *, demo: bool = False) -> dict[str, Any]:
    """The ``CHARTS.<strategy>`` message the broker validates and stores."""
    envelope = {
        "schema_version": CHART_SCHEMA_VERSION,
        "strategy": delivery.strategy,
        "symbol": delivery.symbol,
        "timeframe": delivery.timeframe,
        "signal_uxid": delivery.signal_uxid,
        "kind": delivery.kind,
        "action": delivery.action,
        "created_at": delivery.created_at.astimezone(UTC).isoformat(),
        # Plain text: the broker escapes it itself rather than trusting markup
        # it did not write.
        "caption": plain_caption(delivery.caption),
        "demo": demo,
        "image_png": base64.b64encode(delivery.image_for(PUBLIC_AUDIENCE)).decode("ascii"),
    }
    if delivery.exit_at:
        envelope["exit_at"] = delivery.exit_at.exit_time.astimezone(UTC).isoformat()
        envelope["exit_price"] = delivery.exit_at.price
    return envelope


@dataclass(slots=True)
class ChartDelivery:
    """One rendered picture and the chats still waiting for it."""

    strategy: str
    symbol: str
    timeframe: str
    signal_uxid: str
    kind: str
    action: str
    image_png: bytes
    caption: str
    created_at: datetime
    exit_at: ChartExit | None = None
    #: ``(audience, chat)`` pairs not served yet; a retry only touches these.
    pending: set[tuple[str, ChatTarget]] = field(default_factory=set)
    #: The picture for anyone outside, when it may not show what ``image_png`` does.
    public_png: bytes | None = None

    def image_for(self, audience: str) -> bytes:
        if audience == PUBLIC_AUDIENCE and self.public_png is not None:
            return self.public_png
        return self.image_png

    @property
    def cycle_key(self) -> tuple[str, str, str]:
        return (self.strategy, self.symbol, self.signal_uxid)


class ChartRedraw(BaseModel):
    """A broadcast close to draw once, only for the requesting broker's inbox."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    schema_version: Literal[1]
    strategy: str = Field(min_length=1, max_length=50)
    symbol: str = Field(min_length=1, max_length=50)
    signal_uxid: str = Field(pattern=UXID_PATTERN)
    action: Literal["SL", "TP", "TP2", "R_SL", "FLAT"]
    exit_at: AwareDatetime
    exit_price: float = Field(gt=0, strict=True)


class PositionChartNotifier:
    """Draws, stores and delivers each cycle's chart, off the trade path."""

    def __init__(
        self,
        *,
        sink: TelegramSink,
        cycles: TelegramCycleRepository,
        audiences: dict[str, list[ChatTarget]],
        state: RedisState | None = None,
        signals: SignalRepository | None = None,
        broker_bus: NatsBus | None = None,
        forecasts: ForecastRepository | None = None,
        renderer: Callable[..., bytes] = render_position_chart,
        retry_delays: tuple[float, ...] = RETRY_DELAYS,
    ) -> None:
        self._sink = sink
        self._cycles = cycles
        self._audiences = audiences
        self._state = state or RedisState()
        self._signals = signals or SignalRepository()
        self._broker_bus = broker_bus
        self._forecasts = forecasts
        self._broker_lock = asyncio.Lock()
        self._listening = False
        self._renderer = renderer
        self._retry_delays = retry_delays
        self._queue: asyncio.Queue[dict[str, Any] | Msg] = asyncio.Queue(
            maxsize=settings.chart.queue_capacity
        )
        self._worker: asyncio.Task[None] | None = None
        self._lines: dict[tuple[str, str, str], deque[ChartDelivery]] = {}
        self._line_tasks: dict[tuple[str, str, str], asyncio.Task[None]] = {}
        self._side_tasks: set[asyncio.Task[None]] = set()

    @property
    def active(self) -> bool:
        return settings.chart.enabled and charts_available()

    # ── Lifecycle ─────────────────────────────────────────────────────

    async def start(self) -> None:
        if not settings.chart.enabled:
            log.info("Position charts are off (QTE_CHART__ENABLED=false)")
            return
        if not charts_available():
            log.warning(
                "Position charts are enabled but mplfinance is not installed; "
                "build the runner with the `charts` extra"
            )
            return
        await self._state.connect()
        self._worker = asyncio.create_task(self._drain(), name="position-charts")
        if settings.chart.publish_to_broker and not settings.state_scope.is_paper:
            self._spawn(self._listen_for_redraws())
        log.info(
            "Position charts ready export=%s dir=%s broker=%s",
            settings.chart.export_png,
            settings.chart.png_dir,
            settings.chart.publish_to_broker,
        )

    async def stop(self, *, drain_timeout: float = 5.0) -> None:
        """Let queued renders finish (bounded), then drop every waiting reply."""
        worker = self._worker
        self._worker = None
        if worker is not None:
            try:
                await asyncio.wait_for(self._queue.join(), timeout=drain_timeout)
            except TimeoutError:
                log.warning("Dropping %d queued chart(s) on shutdown", self._queue.qsize())
            worker.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await worker
        for task in [*self._line_tasks.values(), *self._side_tasks]:
            task.cancel()
        for task in [*self._line_tasks.values(), *self._side_tasks]:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._line_tasks.clear()
        self._side_tasks.clear()
        if self._broker_bus is not None:
            with contextlib.suppress(Exception):
                await self._broker_bus.close()
        self._listening = False
        await self._state.close()

    # ── Producing ─────────────────────────────────────────────────────

    def note(self, event: dict[str, Any]) -> None:
        """Queue a chart for one lifecycle event. Never blocks, never raises."""
        if self._worker is None or chart_kind(str(event.get("action"))) is None:
            return
        try:
            self._queue.put_nowait(dict(event))
        except asyncio.QueueFull:
            log.warning(
                "Chart queue is full (%d); no chart for %s %s",
                self._queue.maxsize,
                event.get("action"),
                event.get("signal_uxid"),
            )

    # ── Rendering ─────────────────────────────────────────────────────

    async def _drain(self) -> None:
        while True:
            event = await self._queue.get()
            try:
                if isinstance(event, dict):
                    await self.process(event)
                else:
                    await self._redraw(event)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - a chart must never stop the next one
                log.exception("Could not draw the position chart")
            finally:
                self._queue.task_done()

    async def process(self, event: dict[str, Any]) -> ChartDelivery | None:
        """Render one event's chart and send it on its three ways.

        Returns the delivery (for the tests), or None when there is nothing to
        draw: an action without a chart, an exit whose entry is unknown, or no
        candles cached for the pair.
        """
        kind = chart_kind(str(event.get("action")))
        if kind is None:
            return None
        strategy = str(event.get("strategy") or "")
        symbol = str(event.get("symbol") or "")
        signal_uxid = str(event.get("signal_uxid") or "")
        timeframe = normalize_timeframe(str(event.get("timeframe") or ""))
        broker_status = event.get("delivery_status")

        if kind == CHART_KIND_ENTRY:
            levels = levels_from_event(event)
            if levels is None:
                log.warning("No chart for %s %s: the entry has no price", symbol, signal_uxid)
                return None
            await self._remember_entry(strategy, symbol, signal_uxid, event)
        else:
            stored = await self._recall_entry(strategy, symbol, signal_uxid)
            inferred = event.get("source") == BRACKET_SOURCE
            # Recovery can settle an outbox row after Redis recorded an
            # ambiguous delivery. Never promote a paper or failed entry.
            cached_status = stored.get("delivery_status") if stored else None
            unresolved = (
                not cached_status
                or cached_status in AMBIGUOUS
                or cached_status == DeliveryStatus.PREPARED
            )
            if not stored or (inferred and unresolved):
                stored = await self._audited_entry(strategy, symbol, signal_uxid) or stored
            if inferred:
                broker_status = stored.get("delivery_status") if stored else None
            levels = levels_from_event(stored) if stored else None
            if levels is None:
                log.warning(
                    "No exit chart for %s %s uxid=%s: its entry is not remembered",
                    strategy,
                    symbol,
                    signal_uxid,
                )
                return None
        delivery = await self._render(event, levels, timeframe)
        if delivery is None:
            return None
        if settings.chart.export_png:
            await asyncio.to_thread(export_png, delivery, settings.chart.png_dir)
        if settings.chart.publish_to_broker and broker_status in LIVE:
            self._spawn(self.publish_to_broker(delivery))
        delivery.pending = {
            (audience, target)
            for audience, targets in self._audiences.items()
            for target in targets
        }
        if delivery.pending:
            self._enqueue_delivery(delivery)
        return delivery

    async def _render(
        self, chart_event: dict[str, Any], levels: ChartLevels, timeframe: str
    ) -> ChartDelivery | None:
        symbol = chart_event["symbol"]
        candles = await self._state.get_candles(symbol, timeframe)
        if not candles:
            log.warning("No chart for %s %s: no cached candles", symbol, timeframe)
            return None
        exit_at = None
        if chart_kind(chart_event["action"]) == CHART_KIND_EXIT:
            exit_price = _as_float(chart_event.get("price"))
            exit_at = ChartExit(
                action=str(chart_event.get("action")),
                price=exit_price if exit_price is not None else candles[-1].close,
                exit_time=_as_moment(chart_event.get("timestamp")),
            )
            if exit_at.exit_time <= _as_moment(candles[0].open_time):
                # A delayed redraw must not show a window entirely after the close.
                log.warning("No cached bars at the chart close for %s %s", symbol, timeframe)
                return None
        window = select_window(candles, timeframe, levels, exit_at)
        shown, public = await self._overlays(symbol, timeframe, candles, window)

        async def drawn(overlays: tuple[ForecastOverlay, ...]) -> bytes:
            return await asyncio.to_thread(
                self._renderer,
                window,
                symbol=symbol,
                timeframe=timeframe,
                levels=levels,
                exit_at=exit_at,
                forecasts=overlays,
                display_zone=settings.telegram.display_zone,
                dpi=settings.chart.dpi,
            )

        image_png = await drawn(shown)
        public_png = None if public == shown else await drawn(public)
        return ChartDelivery(
            strategy=chart_event["strategy"],
            symbol=symbol,
            timeframe=timeframe,
            signal_uxid=chart_event["signal_uxid"],
            kind=CHART_KIND_EXIT if exit_at else CHART_KIND_ENTRY,
            action=str(chart_event.get("action")),
            image_png=image_png,
            public_png=public_png,
            caption=chart_caption(symbol, timeframe, levels, exit_at),
            created_at=datetime.now(UTC),
            exit_at=exit_at,
        )

    async def _overlays(
        self, symbol: str, timeframe: str, candles: list[Candle], window: ChartWindow
    ) -> tuple[tuple[ForecastOverlay, ...], tuple[ForecastOverlay, ...]]:
        """The forecasts to draw for the operator, and those anyone may see.

        Neither when they cannot be read: the trade is what the picture is about.
        """
        if not settings.chart.show_forecasts:
            return (), ()
        try:
            async with asyncio.timeout(FORECAST_TIMEOUT):
                if self._forecasts is None:
                    self._forecasts = ForecastRepository()
                shown = window.candles
                stored = await self._forecasts.visible(
                    symbol,
                    shown[0].open_time,
                    bucket_close(shown[-1].open_time, timeframe),
                )
                if not stored:
                    return (), ()
                ordered = sorted(candles, key=lambda candle: candle.open_time)
                first_shown = ordered.index(shown[0])
                placed = place_forecasts(
                    stored,
                    ordered,
                    timeframe,
                    first_shown=first_shown,
                    last_shown=first_shown + len(shown) - 1,
                    price_low=min(candle.low for candle in shown),
                    price_high=max(candle.high for candle in shown),
                )
                broadcast = ForecastBroadcast.from_payload(
                    await self._state.get_flag(FORECAST_BROADCAST_FLAG, None)
                )
        except Exception as failure:  # noqa: BLE001 - the chart is drawn without them
            log.warning("Could not read the forecasts for the %s chart: %r", symbol, failure)
            return (), ()
        public_models = {entry.model for entry in placed if broadcast.allows(entry.model)}
        return limited(placed), limited(placed, public_models)

    # ── Broker ────────────────────────────────────────────────────────

    async def _connect_broker(self) -> NatsBus:
        async with self._broker_lock:
            if self._broker_bus is None:
                self._broker_bus = NatsBus(
                    url=settings.broker_nats_url,
                    token=settings.broker_nats_token,
                    user=settings.broker.nats_user,
                    name="qte-charts",
                )
            if self._listening and not self._broker_bus.is_connected:
                # The client restores its own subscriptions during a reconnect.
                # A replacement connection, however, needs a new subscription.
                if self._broker_bus.nc.is_reconnecting:
                    return self._broker_bus
                self._listening = False
            await self._broker_bus.connect()
            if self._worker and not self._listening and not settings.state_scope.is_paper:
                try:
                    await self._broker_bus.subscribe(
                        Subjects.broker_chart_redraw, self._queue_redraw
                    )
                    self._listening = True
                except Exception as failure:  # noqa: BLE001 - retry on next use
                    log.warning("Could not subscribe to chart redraws: %s", failure)
            return self._broker_bus

    async def _listen_for_redraws(self) -> None:
        while self._worker and not self._listening:
            try:
                await self._connect_broker()
            except Exception as failure:  # noqa: BLE001 - chart publishing remains independent
                log.warning("Could not connect for chart redraws: %s", failure)
            if not self._listening:
                await asyncio.sleep(RETRY_DELAYS[-1])

    async def _queue_redraw(self, message: Msg) -> None:
        # Never let a caller direct the reply to a trading subject. Use the
        # same bounded worker so matplotlib is only entered by one render.
        if not (message.reply or "").startswith("_INBOX.") or len(message.data) > 2048:
            return
        if self._worker is not None and not self._queue.full():
            self._queue.put_nowait(message)

    async def _redraw(self, message: Msg) -> None:
        try:
            request = ChartRedraw.model_validate_json(message.data)
        except ValidationError:
            log.warning("Discarding invalid chart redraw request")
            return
        audited_entry = await self._audited_entry(
            request.strategy, request.symbol, request.signal_uxid
        )
        if not audited_entry or audited_entry["delivery_status"] not in LIVE:
            return
        levels = levels_from_event(audited_entry)
        if levels is None or request.exit_at < levels.entry_time:
            return
        delivery = await self._render(
            {
                "strategy": request.strategy,
                "symbol": request.symbol,
                "signal_uxid": request.signal_uxid,
                "action": request.action,
                "price": request.exit_price,
                "timestamp": request.exit_at,
            },
            levels,
            normalize_timeframe(audited_entry["timeframe"]),
        )
        if delivery:
            await message.respond(json.dumps(broker_chart_envelope(delivery)).encode())

    async def publish_to_broker(self, delivery: ChartDelivery, *, demo: bool = False) -> bool:
        """Publish the picture on ``CHARTS.<strategy>``. Best-effort, logged."""
        try:
            broker_bus = await self._connect_broker()
            subject = Subjects.broker_chart(delivery.strategy)
            await broker_bus.publish(
                subject, json.dumps(broker_chart_envelope(delivery, demo=demo)).encode()
            )
            await broker_bus.confirm_published()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - the broker's copy is a nicety
            log.warning(
                "Could not hand the %s chart of %s uxid=%s to the broker: %s",
                delivery.kind,
                delivery.symbol,
                delivery.signal_uxid,
                exc,
            )
            return False
        log.info(
            "Chart %s %s uxid=%s published to the broker on %s",
            delivery.kind,
            delivery.symbol,
            delivery.signal_uxid,
            subject,
        )
        return True

    def _spawn(self, coroutine) -> None:
        task = asyncio.create_task(coroutine)
        self._side_tasks.add(task)
        task.add_done_callback(self._side_tasks.discard)

    # ── QTE's own chats ───────────────────────────────────────────────

    def _enqueue_delivery(self, delivery: ChartDelivery) -> None:
        """Queue behind the cycle's earlier picture; start its line if idle."""
        key = delivery.cycle_key
        self._lines.setdefault(key, deque()).append(delivery)
        task = self._line_tasks.get(key)
        if task is None or task.done():
            self._line_tasks[key] = asyncio.create_task(
                self._run_line(key), name=f"chart-line-{delivery.signal_uxid}"
            )

    async def _run_line(self, key: tuple[str, str, str]) -> None:
        """Serve one cycle's pictures in order, each retried until it replies."""
        line = self._lines.get(key)
        try:
            while line:
                delivery = line[0]
                deadline = time.monotonic() + settings.chart.reply_retry_seconds
                attempt = 0
                while True:
                    try:
                        finished = await self.deliver_once(delivery)
                    except asyncio.CancelledError:
                        raise
                    except Exception:  # noqa: BLE001 - one bad attempt is not the last
                        log.exception("Chart reply attempt failed for %s", delivery.signal_uxid)
                        finished = False
                    if finished:
                        break
                    if time.monotonic() >= deadline:
                        log.warning(
                            "Gave up replying the %s chart of %s uxid=%s to %s",
                            delivery.kind,
                            delivery.symbol,
                            delivery.signal_uxid,
                            sorted(target.label for _, target in delivery.pending),
                        )
                        break
                    delay = self._retry_delays[min(attempt, len(self._retry_delays) - 1)]
                    attempt += 1
                    await asyncio.sleep(delay)
                line.popleft()
        finally:
            if not line:
                self._lines.pop(key, None)
                self._line_tasks.pop(key, None)

    async def deliver_once(self, delivery: ChartDelivery) -> bool:
        """One pass over the chats still waiting. True once none are left.

        A chat whose lifecycle message is not stored yet stays pending — that
        is the race this class exists to absorb. An exit replaces the entry's
        photo; with no photo to replace (the entry chart never landed) it is
        posted as a fresh reply instead.
        """
        record = await self._cycles.load(delivery.strategy, delivery.symbol, delivery.signal_uxid)
        photos_key = self._key("photos", delivery.strategy, delivery.symbol, delivery.signal_uxid)
        for audience, target in sorted(delivery.pending, key=_pending_order):
            stored_key = f"{audience}:{target.stored_key}"
            text_id = record.messages.get(stored_key) if record is not None else None
            if not text_id:
                continue
            if delivery.kind == CHART_KIND_EXIT:
                photo_id = await self._state.client.hget(photos_key, stored_key)
                if photo_id:
                    outcome = await self._sink.edit_photo(
                        target, str(photo_id), delivery.image_for(audience), delivery.caption
                    )
                    if outcome is EditOutcome.OK:
                        delivery.pending.discard((audience, target))
                        continue
                    if outcome is EditOutcome.FAILED:
                        continue
            sent_id = await self._sink.send_photo(
                target, delivery.image_for(audience), delivery.caption, reply_to_message_id=text_id
            )
            if sent_id is None:
                continue
            await self._state.client.hset(photos_key, stored_key, sent_id)
            await self._state.client.expire(photos_key, settings.chart.cycle_ttl_seconds)
            delivery.pending.discard((audience, target))
        return not delivery.pending

    # ── Remembered entries ────────────────────────────────────────────

    def _key(self, kind: str, strategy: str, symbol: str, signal_uxid: str) -> str:
        return self._state.key("chart", kind, strategy, symbol, signal_uxid)

    async def _remember_entry(
        self, strategy: str, symbol: str, signal_uxid: str, event: dict[str, Any]
    ) -> None:
        fields = (
            "action",
            "price",
            "sl",
            "tp1",
            "tp2",
            "tp",
            "timestamp",
            "timeframe",
            "delivery_status",
        )
        entry = {name: event.get(name) for name in fields}
        await self._state.client.set(
            self._key("entry", strategy, symbol, signal_uxid),
            json.dumps(entry),
            ex=settings.chart.cycle_ttl_seconds,
        )

    async def _recall_entry(
        self, strategy: str, symbol: str, signal_uxid: str
    ) -> dict[str, Any] | None:
        raw = await self._state.client.get(self._key("entry", strategy, symbol, signal_uxid))
        if not raw:
            return None
        try:
            stored = json.loads(raw)
        except ValueError:
            return None
        return stored if isinstance(stored, dict) else None

    async def _audited_entry(
        self, strategy: str, symbol: str, signal_uxid: str
    ) -> dict[str, Any] | None:
        """Recover a missing or legacy chart entry in the runner's state namespace."""
        try:
            records = await self._signals.get_cycle(signal_uxid)
        except Exception as failure:  # noqa: BLE001 - cached levels still allow a local chart
            log.warning("Could not verify the chart entry of %s: %s", signal_uxid, failure)
            return None
        for record in records:
            if record.strategy != strategy or record.symbol != symbol:
                continue
            if chart_kind(record.action) != CHART_KIND_ENTRY:
                continue
            return {
                "action": record.action,
                "price": record.price,
                "timestamp": record.signal_time,
                "timeframe": record.timeframe,
                "sl": record.sl,
                "tp1": record.tp1,
                "tp2": record.tp2,
                "tp": record.tp,
                "delivery_status": record.delivery_status,
            }
        return None


def _pending_order(pair: tuple[str, ChatTarget]) -> tuple[str, str, int]:
    audience, target = pair
    return (audience, target.chat_id, target.message_thread_id or 0)


def levels_from_event(event: dict[str, Any]) -> ChartLevels | None:
    """The entry's levels out of a lifecycle event (or its stored copy)."""
    entry_price = _as_float(event.get("price"))
    if entry_price is None:
        return None
    return ChartLevels(
        side=str(event.get("action") or "LONG"),
        entry=entry_price,
        entry_time=_as_moment(event.get("timestamp")),
        sl=_as_float(event.get("sl")),
        tp1=_as_float(event.get("tp1")),
        tp2=_as_float(event.get("tp2")),
        tp=_as_float(event.get("tp")),
    )


def export_png(delivery: ChartDelivery, directory: Path) -> Path | None:
    """Write the picture under *directory*; a disk error costs only the copy."""
    path = directory / chart_file_name(
        delivery.symbol, delivery.timeframe, delivery.signal_uxid, delivery.created_at
    )
    try:
        directory.mkdir(parents=True, exist_ok=True)
        path.write_bytes(delivery.image_png)
    except OSError as exc:
        log.warning("Could not write the chart %s: %s", path, exc)
        return None
    return path


def _as_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _as_moment(value: Any) -> datetime:
    if isinstance(value, datetime):
        moment = value
    else:
        try:
            moment = datetime.fromisoformat(str(value))
        except ValueError:
            return datetime.now(UTC)
    return moment if moment.tzinfo is not None else moment.replace(tzinfo=UTC)
