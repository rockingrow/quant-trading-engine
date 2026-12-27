"""The ``qte-forecast`` service: closed candles in, forecasts out.

    NATS candle.closed → open forecasts graded → Postgres → Telegram (edited)
                       → due? → model.forecast(window from Redis) → Postgres, Telegram
                                                                  → Redis (latest)

Two things differ from the strategy runner, each because nothing here trades:

* **No candle buffer.** Ingestion stores a close in Redis before publishing it,
  so the window is read there at the moment it is needed. A backfill or a repair
  is picked up by the next run with nothing to merge.
* **No ownership claim.** Two processes would send a message twice, which is not
  worth a claim an operator has to clear after a crash.

Postgres holds every scheduled forecast and how it ended (:mod:`qte_forecast.review`).
It is a record and not a gate: with the database down a forecast still goes out, and
which occurrence was answered is a mark in Redis.

The mark is written once the message has gone out. A crash in between repeats a
message; the other order would lose one.
"""

from __future__ import annotations

import asyncio
import base64
import time
from collections.abc import Callable, Sequence
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, NamedTuple
from zoneinfo import ZoneInfo

from nats.aio.msg import Msg

from qte_forecast.chart_image import charts_available, render_forecast_board
from qte_forecast.digest import DigestKey, ForecastDigest
from qte_forecast.forecast_loader import ForecastLoader
from qte_forecast.forecast_plan import (
    ForecastSeries,
    PlannedModel,
    has_symbol_selection,
    load_forecast_plan,
)
from qte_forecast.model_runner import ModelAnswer, ModelRunner
from qte_forecast.parameters import resolve_parameters
from qte_forecast.review import ForecastReview
from qte_forecast.schedule import CANDLE_CLOSE
from qte_forecast.settings import ForecastSettings, forecast_settings
from qte_forecast.telegram import ForecastDelivery, ForecastNotifier, arranged_results
from qte_shared.bus import NatsBus, Subjects
from qte_shared.bus.control_router import ControlRouter
from qte_shared.cache import RedisState
from qte_shared.config import market_data_plan, settings
from qte_shared.db.forecasts import ForecastRepository
from qte_shared.forecasts import (
    ForecastState,
    ForecastTrigger,
    SymbolForecast,
)
from qte_shared.forecasts.broadcast import FORECAST_BROADCAST_FLAG, ForecastBroadcast
from qte_shared.logging_setup import get_logger
from qte_shared.market_data_plan import SymbolFeed
from qte_shared.models import Candle, CandleClosedEvent
from qte_shared.notifications import ChatTarget, ServiceStatusNotifier, TelegramErrorNotifier
from qte_shared.timeframes import (
    CLOCK_TOLERANCE,
    bucket_close,
    next_bucket,
    normalize_timeframe,
    timeframe_seconds,
)

log = get_logger(__name__)

SERVICE_NAME = "qte-forecast"

#: Bars read beyond a model's window, so that dropping one newer than the bar
#: being answered still leaves the model its full history.
HISTORY_SLACK = 2

#: What a manual run names to ask every model at once.
EVERY_MODEL = "all"

#: ``(model, symbol, timeframe)``, as the occurrence bookkeeping is keyed.
RunKey = tuple[str, str, str]


def configured_feeds(config_file: Path | None = None) -> list[SymbolFeed]:
    """Resolve ingestion metadata when available. Explicit symbols can stand alone."""
    provider_plan = market_data_plan()
    try:
        return settings.engine.resolve_subscriptions(
            provider_plan, settings.market_stream.market_overrides
        )
    except ValueError as error:
        if not has_symbol_selection(config_file or forecast_settings.config_file):
            raise
        log.warning("Using forecast symbols without ingestion overrides: %s", error)
        return list(provider_plan.feeds)


class LoadedModels(NamedTuple):
    """What loading the mount gave: the plan, and what is missing from it."""

    planned: tuple[PlannedModel, ...]
    #: ``<where>: <why>`` for what would not load: a fault to fix.
    failures: list[str]
    #: ``<where>: <why>`` for what the mount record left out after it failed its
    #: audit: already reported when it was mounted, so not a fault here.
    skipped: list[str]


def load_planned_models(
    service_settings: ForecastSettings, feeds: Sequence[SymbolFeed]
) -> LoadedModels:
    """The models this deployment runs, and what its mount could not load."""
    loader = ForecastLoader(service_settings.forecasts_dir)
    models = loader.discover()
    planned = load_forecast_plan(
        service_settings.config_file,
        models,
        feeds,
        load_failures=[*loader.failures, *loader.skipped],
    )
    return LoadedModels(planned, loader.failures, loader.skipped)


class ForecastService:
    """Loads the models, subscribes, and runs them for the process lifetime."""

    def __init__(
        self,
        *,
        planned: Sequence[PlannedModel] | None = None,
        feeds: Sequence[SymbolFeed] | None = None,
        bus: NatsBus | None = None,
        state: RedisState | None = None,
        notifier: ForecastNotifier | None = None,
        service_settings: ForecastSettings | None = None,
        repository: ForecastRepository | None = None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._settings = service_settings or forecast_settings
        self.bus = bus or NatsBus(name=SERVICE_NAME, recover=True)
        self.state = state or RedisState()
        self.subjects = Subjects()
        self.notifier = notifier or ForecastNotifier(self._settings.chat_ids)
        self.telegram_errors = TelegramErrorNotifier()
        self.status = ServiceStatusNotifier(SERVICE_NAME)
        self.feeds = configured_feeds(self._settings.config_file) if feeds is None else list(feeds)
        self._load_on_start = planned is None
        self.planned: tuple[PlannedModel, ...] = tuple(planned or ())
        self._clock = clock
        self._scope = settings.state_scope
        self._runner = ModelRunner(self._settings.model_timeout)
        self._digest = ForecastDigest(self._deliver, group_seconds=self._settings.group_seconds)
        self.review = ForecastReview(
            repository or ForecastRepository(),
            self.notifier,
            read_candles=self._candles_since,
            draw=self._drawn,
            clock=clock,
        )
        self._router = self._build_router()
        #: One model at a time, scheduled or asked for: forecasts share a small
        #: host with the process that trades.
        self._turn = asyncio.Lock()
        #: The newest occurrence each series has answered in this process. Ahead
        #: of the mark in Redis while a message is still being grouped.
        self._answered: dict[RunKey, datetime] = {}
        #: Control requests being answered.
        self._requests: set[asyncio.Task[None]] = set()
        #: Series followed only because a forecast on them is still open.
        self._reviewed_only: list[ForecastSeries] = []
        self._started_at = clock()
        self._stopping = asyncio.Event()
        self._cleaned = False

    # ── Lifecycle ─────────────────────────────────────────────────────

    async def start(self) -> None:
        # First, so a configuration that cannot run is an error somebody sees.
        await self.telegram_errors.start(SERVICE_NAME)
        if self._load_on_start:
            self.planned = self._load_models()
        if not self.planned:
            raise RuntimeError(
                f"No forecast model to run: {self._settings.forecasts_dir} and "
                f"{self._settings.config_file} enable none"
            )
        self._warn_on_short_history()
        for planned in self.planned:
            unlisted = planned.outside_feed(self.feeds)
            if unlisted:
                log.warning(
                    "%s needs closed candles outside the local feed: %s",
                    planned.model_name,
                    ", ".join(unlisted),
                )
        await self.state.connect()
        await self.bus.connect()
        self.bus.on_reconnect(self.catch_up)
        await self.bus.subscribe(self.subjects.forecast_control(), self._on_control_message)
        # A forecast outlives the configuration it was made under: a series no model
        # runs on any more is still followed until its forecasts have their answer.
        self._reviewed_only = [
            series
            for series in await self.review.open_series()
            if series not in self._series_in_use()
        ]
        for series in [*self._series_in_use(), *self._reviewed_only]:
            await self.bus.subscribe(
                self.subjects.candle_closed(series.symbol, series.timeframe),
                self._on_candle_message,
            )
        # After the subscriptions: a close arriving meanwhile is answered once,
        # by whichever of the two reaches it first.
        await self.catch_up()
        for planned in self.planned:
            log.info(
                "Forecast model ready model=%s tf=%s symbols=%s schedule=%s",
                planned.model_name,
                "/".join(planned.timeframes),
                ",".join(planned.symbols) or "none enabled",
                planned.describe_schedule(),
            )
        log.info(
            "Forecast service started telegram=%s charts=%s",
            self.notifier.describe(),
            "on" if charts_available() else "off (the `charts` extra is not installed)",
        )
        await self.status.announce_started(
            {
                "Book": self._scope.namespace,
                "Models": [planned.model_name for planned in self.planned],
            }
        )

    async def run_forever(self) -> None:
        try:
            await self.start()
            await self._stopping.wait()
        except Exception:
            # Logged here as well as raised: the chat only hears what is logged.
            log.exception("Forecast service could not start")
            raise
        finally:
            await self.stop()

    def request_stop(self) -> None:
        """Ask :meth:`run_forever` to unwind. Safe to call from a signal handler."""
        self._stopping.set()

    async def stop(self) -> None:
        if self._cleaned:
            return
        self._cleaned = True
        self._stopping.set()
        for close in (
            self._cancel_requests,
            # Draining lets a run under way finish; its result is then delivered,
            # and marked in Redis, before either of those goes away.
            self.bus.close,
            self._digest.close,
            self.review.close,
            self.status.announce_stopped,
            self.status.aclose,
            self.notifier.aclose,
            self.telegram_errors.stop,
            self.state.close,
        ):
            try:
                await close()
            except Exception:
                log.exception("Resource cleanup failed during forecast shutdown")

    def _load_models(self) -> tuple[PlannedModel, ...]:
        planned = load_planned_models(self._settings, self.feeds).planned
        return planned

    def _warn_on_short_history(self) -> None:
        """A model asking for more bars than Redis keeps will never get them."""
        retained = settings.redis.candle_history
        for planned in self.planned:
            if planned.model.minimum_bars > retained:
                log.error(
                    "Forecast model %s needs %d candles but Redis retains %d, so it can never "
                    "answer; raise QTE_REDIS__CANDLE_HISTORY",
                    planned.model_name,
                    planned.model.minimum_bars,
                    retained,
                )
            elif planned.model.history_bars > retained:
                log.warning(
                    "Forecast model %s asks for %d candles; Redis retains %d",
                    planned.model_name,
                    planned.model.history_bars,
                    retained,
                )

    def _series_in_use(self) -> list[ForecastSeries]:
        return list(dict.fromkeys(series for planned in self.planned for series in planned.series))

    # ── Scheduled runs ────────────────────────────────────────────────

    async def _on_candle_message(self, msg: Msg) -> None:
        event = CandleClosedEvent.model_validate_json(msg.data)
        if not self._scope.accepts(event.candle.origin):
            log.warning("Ignored candle with missing or foreign provenance")
            return
        await self.on_candle(event.candle)

    async def on_candle(self, candle: Candle) -> None:
        """Grade what this close may have settled, then run every model due on it."""
        series = ForecastSeries(candle.symbol, normalize_timeframe(candle.timeframe))
        if not _has_closed(candle, series.timeframe, self._clock() + CLOCK_TOLERANCE):
            log.warning("Ignored an ineligible close for %s", series)
            return
        await self.review.look(series, candle)
        for planned in self.planned:
            if series in planned.series and not self._stopping.is_set():
                try:
                    await self._run_if_due(planned, series, candle)
                except Exception:
                    # One model's trouble must not cost the next one this close.
                    log.exception(
                        "Could not run %s on %s %s",
                        planned.model_name,
                        series.symbol,
                        series.timeframe,
                    )

    async def catch_up(self) -> None:
        """Answer the newest stored close of every series, if nobody has.

        What makes a Monday forecast survive a restart on Monday morning, and a
        NATS drop not cost the close published meanwhile. An occurrence already
        answered, or too old to matter, is left alone.
        """
        for series in [*self._series_in_use(), *self._reviewed_only]:
            try:
                for newest in await self._closed_candles(series, 1):
                    await self.on_candle(newest)
            except Exception:
                log.exception("Could not catch up %s %s", series.symbol, series.timeframe)

    async def _run_if_due(
        self, planned: PlannedModel, series: ForecastSeries, candle: Candle
    ) -> None:
        schedule = planned.schedules[series.timeframe]
        closed_at = bucket_close(candle.open_time, series.timeframe)
        occurrence = schedule.occurrence(closed_at)
        current = self._clock()
        if candle.origin and candle.origin.synthetic:
            current = max(current, closed_at)
        if not schedule.is_due(occurrence, series.timeframe, now=current):
            return
        run_key = (planned.model_name, series.symbol, series.timeframe)
        async with self._turn:
            if await self._already_answered(run_key, occurrence):
                return
            candles = await self._closed_candles(series, planned.model.history_bars, up_to=candle)
            started = time.monotonic()
            result = await self._runner.run(
                planned.model,
                series,
                candles,
                params=planned.params,
                trigger=ForecastTrigger.SCHEDULE,
            )
            if result.state in (ForecastState.WARMING_UP, ForecastState.BUSY):
                # Never ran, so not answered: the next close tries again, with
                # the history or the free model it was missing.
                log.warning("%s %s %s did not run: %s", *run_key, result.reason)
                return
            if result.state is ForecastState.FAILED:
                # Answered as far as this process goes, so a broken weekly model
                # is one error and not one an hour; a restart tries again.
                self._answered[run_key] = occurrence
                log.error("%s %s %s gave no forecast: %s", *run_key, result.reason)
                return
            log.info(
                "%s %s %s answered for the %s close: %d line(s) from %d candle(s) in %.2fs",
                *run_key,
                occurrence.isoformat(),
                len(result.lines),
                len(candles),
                time.monotonic() - started,
            )
            result = result.model_copy(
                update={"valid_until": schedule.valid_until(occurrence, series.timeframe)}
            )
            try:
                await self.state.set_forecast(
                    series.symbol,
                    planned.model_name,
                    series.timeframe,
                    result.model_dump(mode="json"),
                )
            except Exception:
                # The stored copy is for other readers; the message goes out without it.
                log.exception("Could not store the %s %s %s forecast", *run_key)
            self._answered[run_key] = occurrence
            speaks_alone = schedule.trigger == CANDLE_CLOSE
            self._digest.add(
                DigestKey(planned.model_name, occurrence, series if speaks_alone else None),
                ModelAnswer(result, candles),
            )

    async def _deliver(self, key: DigestKey, answers: list[ModelAnswer]) -> None:
        """Send one message, then mark its occurrence answered for good."""
        answers = sorted(
            answers,
            key=lambda entry: (entry.result.symbol, -timeframe_seconds(entry.result.timeframe)),
        )
        # Before it is sent, so that a crash in the middle cannot lose the forecast.
        layout = [said for _, said in arranged_results([answer.result for answer in answers])]
        message_id = await self.review.remember(layout)
        by_symbol: dict[str, list[ModelAnswer]] = {}
        for answer in answers:
            by_symbol.setdefault(answer.result.symbol, []).append(answer)
        broadcast_targets = await self._broadcast_targets(key, answers)
        has_audience = self.notifier.active or bool(broadcast_targets and self.notifier.can_send)
        forecasts = [
            SymbolForecast(
                symbol,
                tuple(answer.result for answer in found),
                await self._drawn(found) if has_audience else None,
            )
            for symbol, found in by_symbol.items()
        ]
        private_send = self.notifier.send(forecasts, stopping=self._stopping)
        if broadcast_targets:
            # Side by side: a private chat that is still being retried must not hold
            # the public channels back. The broadcast never raises.
            delivery, public_delivery = await asyncio.gather(
                private_send, self._broadcast(key, answers, forecasts, broadcast_targets)
            )
        else:
            delivery, public_delivery = await private_send, None
        if message_id is None:
            # The one other try: a database that was restarting is back by now.
            message_id = await self.review.remember(layout)
        await self.review.delivered(
            message_id,
            private=delivery.receipts,
            broadcast=public_delivery.receipts if public_delivery else {},
        )
        record = {
            "occurrence": key.occurrence.isoformat(),
            "suppress_replay": delivery.suppress_replay,
            **asdict(delivery),
        }
        log.info(
            "%s forecast of %s: %d answer(s), %d with something to say, delivery %s",
            key.model_name,
            key.occurrence.isoformat(),
            len(answers),
            sum(1 for answer in answers if answer.result.lines or answer.result.note),
            delivery.status,
        )
        for result, *_ in answers:
            run_key = (key.model_name, result.symbol, result.timeframe)
            if not delivery.suppress_replay and self._answered.get(run_key) == key.occurrence:
                # Telegram took nothing. While the occurrence is still due, the
                # next close runs the model again and sends what it says then. That
                # rescues a weekly run; a finding made on one close is gone by then.
                del self._answered[run_key]
            # A partial delivery is not a successful answer. Keep its receipts
            # separately so a restart cannot duplicate an already accepted part.
            try:
                await self.state.set_flag(_delivery_flag(run_key), record)
                if delivery:
                    await self.state.set_flag(_answered_flag(run_key), key.occurrence.isoformat())
            except Exception:  # noqa: BLE001 - keep recording the other series
                log.exception("Could not record forecast delivery for %s", run_key)

    async def _read_broadcast(self) -> ForecastBroadcast:
        """The public audience the operator set, or nobody when it cannot be read."""
        try:
            return ForecastBroadcast.from_payload(
                await self.state.get_flag(FORECAST_BROADCAST_FLAG, None)
            )
        except Exception:  # noqa: BLE001 - a public feed that cannot be read says nothing
            log.exception("Could not read the forecast broadcast setting; not broadcasting")
            return ForecastBroadcast()

    async def _broadcast_targets(
        self, key: DigestKey, answers: Sequence[ModelAnswer]
    ) -> list[ChatTarget]:
        """The public channels this message is owed to, none when it was already sent.

        The setting is read once, before anything is sent, so one message is never half
        public. A message the channels already hold is not owed again: a private send
        Telegram put off is run again at the next close, and the public one must not be
        repeated with it.
        """
        broadcast = await self._read_broadcast()
        if not broadcast.allows(key.model_name) or not self.notifier.can_send:
            return []
        for answer in answers:
            run_key = (key.model_name, answer.result.symbol, answer.result.timeframe)
            try:
                stored = await self.state.get_flag(_broadcast_flag(run_key))
                marked = datetime.fromisoformat(stored) if stored else None
                if marked is None or marked < key.occurrence:
                    return broadcast.targets
            except Exception:  # noqa: BLE001 - an unreadable mark is "not sent yet"
                # At worst a repeat, never a silent loss, and never a private message
                # held back by a mark that is not a timestamp.
                log.exception("Could not read the broadcast mark for %s", run_key)
                return broadcast.targets
        return []

    async def _broadcast(
        self,
        key: DigestKey,
        answers: Sequence[ModelAnswer],
        forecasts: Sequence[SymbolForecast],
        targets: Sequence[ChatTarget],
    ) -> ForecastDelivery | None:
        """Send the message to the public channels. Never raises: the private one is done."""
        try:
            delivery = await self.notifier.send(forecasts, stopping=self._stopping, targets=targets)
        except Exception:  # noqa: BLE001 - the private delivery is already recorded
            log.exception("%s forecast could not be broadcast", key.model_name)
            return None
        log.info(
            "%s forecast of %s broadcast to %d channel(s): %s",
            key.model_name,
            key.occurrence.isoformat(),
            len(targets),
            delivery.status,
        )
        if not delivery:
            # Failed or partial, so it is unmarked: a run repeated for the private chats
            # tries the channels again. Only confirmed, quiet and disabled are final.
            return delivery
        for answer in answers:
            run_key = (key.model_name, answer.result.symbol, answer.result.timeframe)
            try:
                await self.state.set_flag(_broadcast_flag(run_key), key.occurrence.isoformat())
            except Exception:  # noqa: BLE001 - keep marking the other series
                log.exception("Could not record the broadcast of %s", run_key)
        return delivery

    async def _drawn(self, answers: Sequence[ModelAnswer]) -> bytes | None:
        """One picture of every chart among *answers*, which are about one symbol.

        ``None`` when there is none to draw, or when drawing failed: a forecast is worth
        sending without its picture.
        """
        charted = [answer for answer in answers if answer.result.chart is not None]
        if not charted or not charts_available():
            return None
        try:
            return await asyncio.to_thread(
                render_forecast_board, charted, settings.telegram.display_zone
            )
        except Exception:
            log.exception("Could not draw the forecasts of %s", charted[0].result.symbol)
            return None

    async def _already_answered(self, run_key: RunKey, occurrence: datetime) -> bool:
        answered = self._answered.get(run_key)
        if answered is None:
            stored = await self.state.get_flag(_answered_flag(run_key))
            answered = datetime.fromisoformat(stored) if stored else None
            if answered is None or answered < occurrence:
                delivery = await self.state.get_flag(_delivery_flag(run_key))
                if delivery and delivery["suppress_replay"]:
                    answered = datetime.fromisoformat(delivery["occurrence"])
        return answered is not None and answered >= occurrence

    async def _candles_since(self, series: ForecastSeries, up_to: Candle | None) -> list[Candle]:
        """Every closed bar Redis holds, for grading: a forecast may be weeks old."""
        return await self._closed_candles(series, settings.redis.candle_history, up_to=up_to)

    async def _closed_candles(
        self, series: ForecastSeries, count: int, *, up_to: Candle | None = None
    ) -> list[Candle]:
        """The last *count* closed bars, oldest first, none past *up_to*."""
        stored = await self.state.get_candles(
            series.symbol, series.timeframe, count + HISTORY_SLACK
        )
        # Filter before deduplication so a forming revision cannot hide a valid close.
        horizon = self._clock() + CLOCK_TOLERANCE
        by_open_time = {
            candle.open_time: candle
            for candle in stored
            if _has_closed(candle, series.timeframe, horizon)
        }
        if up_to is not None:
            if not _has_closed(up_to, series.timeframe, horizon):
                return []
            by_open_time[up_to.open_time] = up_to
        window = [
            candle
            for open_time, candle in sorted(by_open_time.items())
            if (up_to is None or open_time <= up_to.open_time)
        ]
        return window[-count:]

    # ── Control plane ─────────────────────────────────────────────────

    def _build_router(self) -> ControlRouter:
        router = ControlRouter(SERVICE_NAME)
        router.register("ping", self._answer_ping)
        router.register("models", self._answer_models)
        router.register("run", self._answer_run)
        return router

    async def _on_control_message(self, msg: Msg) -> None:
        """Answer in a task of its own: a subscription delivers one message at a
        time, and ``ping`` must not wait for a manual run to finish."""
        request = asyncio.create_task(self._router.dispatch(msg, reply_bus=self.bus))
        self._requests.add(request)
        request.add_done_callback(self._requests.discard)

    async def _cancel_requests(self) -> None:
        for request in self._requests:
            request.cancel()
        await asyncio.gather(*self._requests, return_exceptions=True)

    async def _answer_ping(self, command: dict[str, Any]) -> dict[str, Any]:
        return {
            "service": SERVICE_NAME,
            "namespace": self._scope.namespace,
            "started_at": self._started_at.isoformat(),
            "models": [planned.model_name for planned in self.planned],
        }

    async def _answer_models(self, command: dict[str, Any]) -> dict[str, Any]:
        """Every running model and what a manual run may set on it."""
        return {
            "models": [
                {
                    "name": planned.model_name,
                    "schedule": planned.describe_schedule(),
                    "symbols": planned.symbols,
                    "timeframes": planned.timeframes,
                    "supported_timeframes": list(planned.model.timeframes),
                    "params": planned.params,
                    "parameters": [parameter.describe() for parameter in planned.model.parameters],
                }
                for planned in self.planned
            ]
        }

    async def _answer_run(self, command: dict[str, Any]) -> dict[str, Any]:
        """One manual request: the models it names, on one symbol. The schedule and the
        stored results are left alone.

        A request that cannot be made answers with ``error``: an ordinary reply,
        unlike the router's ``control_error``, which means the service is broken.
        """
        try:
            runs = self._requested_runs(command)
        except ValueError as refusal:
            return {"error": str(refusal)}
        answers: list[ModelAnswer] = []
        for planned, series, params in runs:
            candles = await self._closed_candles(series, planned.model.history_bars)
            async with self._turn:
                result = await self._runner.run(
                    planned.model, series, candles, params=params, trigger=ForecastTrigger.REQUEST
                )
            if candles and result.as_of is not None:
                origin = candles[-1].origin
                source = next((feed for feed in self.feeds if feed.symbol == series.symbol), None)
                market = source.market if source else None
                provider = source.provider if source else ""
                expected = _next_market_close(result.as_of, series.timeframe, market)
                result = result.model_copy(
                    update={
                        "provider": origin.provider if origin else provider or "unknown",
                        "stale": self._clock() >= expected + CLOCK_TOLERANCE,
                    }
                )
            answers.append(ModelAnswer(result, candles))
        image_png = await self._drawn(answers)
        return {
            "results": [answer.result.model_dump(mode="json") for answer in answers],
            "image_png": None if image_png is None else base64.b64encode(image_png).decode(),
        }

    def _requested_runs(
        self, command: dict[str, Any]
    ) -> list[tuple[PlannedModel, ForecastSeries, dict[str, Any]]]:
        """What a request asks to run: one model or every one, on one symbol."""
        supplied = command.get("params") or {}
        if not isinstance(supplied, dict):
            raise ValueError("params must be an object")
        asks_every_model = str(command.get("model") or "").casefold() == EVERY_MODEL
        if asks_every_model and supplied:
            raise ValueError("name one model to set its parameters")
        models = self.planned if asks_every_model else [self._requested_model(command.get("model"))]
        runs: list[tuple[PlannedModel, ForecastSeries, dict[str, Any]]] = []
        refusals: list[str] = []
        for planned in models:
            try:
                params = resolve_parameters(planned.model.parameters, planned.params, supplied)
                runs += [
                    (planned, series, params) for series in self._requested_series(planned, command)
                ]
            except ValueError as refusal:
                # Another model may still support the timeframe this one does not.
                refusals.append(str(refusal))
        if not runs:
            raise ValueError("; ".join(dict.fromkeys(refusals)))
        return runs

    def _requested_model(self, requested: Any) -> PlannedModel:
        for planned in self.planned:
            if planned.model_name.casefold() == str(requested or "").casefold():
                return planned
        available = ", ".join(planned.model_name for planned in self.planned)
        raise ValueError(f"no model {requested!r} (available: {available})")

    def _requested_series(
        self, planned: PlannedModel, command: dict[str, Any]
    ) -> list[ForecastSeries]:
        """An explicit symbol selection applies even when the request names one symbol."""
        requested = command.get("timeframe")
        timeframes = [normalize_timeframe(requested)] if requested else planned.timeframes
        if not set(timeframes) <= set(planned.model.timeframes):
            supported = ", ".join(planned.model.timeframes)
            raise ValueError(f"{planned.model_name} only supports {supported}")
        symbol = str(command.get("symbol") or "").strip().upper()
        if planned.explicit_symbols:
            if symbol not in planned.symbols:
                available = ", ".join(planned.symbols) or "none"
                raise ValueError(
                    f"{symbol or 'unnamed symbol'} is not enabled for {planned.model_name} "
                    f"(enabled: {available})"
                )
            return [ForecastSeries(symbol, timeframe) for timeframe in timeframes]
        fed = [
            ForecastSeries(feed.symbol, timeframe)
            for timeframe in timeframes
            for feed in self.feeds
            if timeframe in feed.timeframes
        ]
        series = [entry for entry in fed if entry.symbol == symbol]
        if not series:
            available = ", ".join(dict.fromkeys(entry.symbol for entry in fed))
            raise ValueError(
                f"no {'/'.join(timeframes)} candles for {symbol or 'an unnamed symbol'} "
                f"(available: {available or 'none'})"
            )
        return series


def _answered_flag(run_key: RunKey) -> str:
    return ":".join(("forecast", "answered", *run_key))


def _delivery_flag(run_key: RunKey) -> str:
    return ":".join(("forecast", "delivery", *run_key))


def _broadcast_flag(run_key: RunKey) -> str:
    return ":".join(("forecast", "broadcast", *run_key))


def _has_closed(candle: Candle, timeframe: str, horizon: datetime) -> bool:
    """Whether the bar's bucket has ended. The simulator dates its bars ahead on purpose."""
    if not candle.is_closed or candle.open_time.utcoffset() is None:
        return False
    if candle.origin is not None and candle.origin.synthetic:
        return True
    return bucket_close(candle.open_time, timeframe) <= horizon


def _next_market_close(closed_at: datetime, timeframe: str, market: str | None) -> datetime:
    """Expected next UTC bucket, skipping the FX weekend in New York local time."""
    if market == "fx":
        eastern = closed_at.astimezone(ZoneInfo("America/New_York"))
        friday = eastern.replace(hour=17, minute=0, second=0, microsecond=0) + timedelta(
            days=4 - eastern.weekday()
        )
        reopen = friday + timedelta(days=2)
        if friday <= eastern < reopen:
            return next_bucket(reopen, timeframe)
    return bucket_close(closed_at, timeframe)


__all__ = [
    "SERVICE_NAME",
    "ForecastService",
    "LoadedModels",
    "configured_feeds",
    "load_planned_models",
]
