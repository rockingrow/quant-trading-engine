"""The ``qte-forecast`` service: closed candles in, forecasts out.

    NATS candle.closed → due? → model.forecast(window from Redis) → Telegram
                                                                  → Redis (latest)

Three things differ from the strategy runner, each because nothing here trades:

* **No candle buffer.** Ingestion stores a close in Redis before publishing it,
  so the window is read there at the moment it is needed. A backfill or a repair
  is picked up by the next run with nothing to merge.
* **No ownership claim.** Two processes would send a message twice, which is not
  worth a claim an operator has to clear after a crash.
* **No Postgres.** A scheduled run leaves its latest result and a mark of which
  occurrence it answered in Redis; any older one can be recomputed from candles.

The mark is written once the message has gone out. A crash in between repeats a
message; the other order would lose one.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from typing import Any

from nats.aio.msg import Msg

from qte_forecast.digest import DigestKey, ForecastDigest
from qte_forecast.forecast_loader import ForecastLoader
from qte_forecast.forecast_plan import ForecastSeries, PlannedModel, load_forecast_plan
from qte_forecast.model_runner import ModelRunner
from qte_forecast.parameters import resolve_parameters
from qte_forecast.settings import ForecastSettings, forecast_settings
from qte_forecast.telegram import ForecastNotifier
from qte_shared.bus import NatsBus, Subjects
from qte_shared.bus.control_router import ControlRouter
from qte_shared.cache import RedisState
from qte_shared.config import market_data_plan, settings
from qte_shared.forecasts import (
    ForecastResult,
    ForecastState,
    ForecastTrigger,
)
from qte_shared.logging_setup import get_logger
from qte_shared.market_data_plan import SymbolFeed
from qte_shared.models import Candle, CandleClosedEvent
from qte_shared.notifications import ServiceStatusNotifier, TelegramErrorNotifier
from qte_shared.timeframes import CLOCK_TOLERANCE, bucket_close, normalize_timeframe

log = get_logger(__name__)

SERVICE_NAME = "qte-forecast"

#: Bars read beyond a model's window, so that dropping one newer than the bar
#: being answered still leaves the model its full history.
HISTORY_SLACK = 2

#: ``(model, symbol, timeframe)``, as the occurrence bookkeeping is keyed.
RunKey = tuple[str, str, str]


def configured_feeds() -> list[SymbolFeed]:
    """What ingestion feeds, by the precedence rules ingestion itself applies."""
    return settings.engine.resolve_subscriptions(
        market_data_plan(), settings.market_stream.market_overrides
    )


def load_planned_models(
    service_settings: ForecastSettings, feeds: Sequence[SymbolFeed]
) -> tuple[tuple[PlannedModel, ...], list[str]]:
    """The models this deployment runs, and what its mount could not load."""
    loader = ForecastLoader(service_settings.forecasts_dir)
    models = loader.discover()
    planned = load_forecast_plan(
        service_settings.config_file, models, feeds, load_failures=loader.failures
    )
    return planned, loader.failures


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
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._settings = service_settings or forecast_settings
        self.bus = bus or NatsBus(name=SERVICE_NAME)
        self.state = state or RedisState()
        self.subjects = Subjects()
        self.notifier = notifier or ForecastNotifier(self._settings.chat_ids)
        self.telegram_errors = TelegramErrorNotifier()
        self.status = ServiceStatusNotifier(SERVICE_NAME)
        self.feeds = list(configured_feeds() if feeds is None else feeds)
        self._load_on_start = planned is None
        self.planned: tuple[PlannedModel, ...] = tuple(planned or ())
        self._clock = clock
        self._scope = settings.state_scope
        self._runner = ModelRunner(self._settings.model_timeout)
        self._digest = ForecastDigest(self._deliver, group_seconds=self._settings.group_seconds)
        self._router = self._build_router()
        #: One model at a time, scheduled or asked for: forecasts share a small
        #: host with the process that trades.
        self._turn = asyncio.Lock()
        #: The newest occurrence each series has answered in this process. Ahead
        #: of the mark in Redis while a message is still being grouped.
        self._answered: dict[RunKey, datetime] = {}
        #: Control requests being answered.
        self._requests: set[asyncio.Task[None]] = set()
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
        await self.state.connect()
        await self.bus.connect()
        self.bus.on_reconnect(self.catch_up)
        await self.bus.subscribe(self.subjects.forecast_control(), self._on_control_message)
        for series in self._series_in_use():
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
                ",".join(planned.symbols),
                planned.schedule.describe(),
            )
        log.info("Forecast service started telegram=%s", self.notifier.describe())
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
        planned, _ = load_planned_models(self._settings, self.feeds)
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
        """Run every model that is due on this close."""
        series = ForecastSeries(candle.symbol, normalize_timeframe(candle.timeframe))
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
        for series in self._series_in_use():
            try:
                for newest in await self._closed_candles(series, 1):
                    await self.on_candle(newest)
            except Exception:
                log.exception("Could not catch up %s %s", series.symbol, series.timeframe)

    async def _run_if_due(
        self, planned: PlannedModel, series: ForecastSeries, candle: Candle
    ) -> None:
        occurrence = planned.schedule.occurrence(bucket_close(candle.open_time, series.timeframe))
        if not planned.schedule.is_due(occurrence, series.timeframe, now=self._clock()):
            return
        run_key = (planned.model_name, series.symbol, series.timeframe)
        async with self._turn:
            if await self._already_answered(run_key, occurrence):
                return
            result = await self._runner.run(
                planned.model,
                series,
                await self._closed_candles(series, planned.model.history_bars, up_to=candle),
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
            result = result.model_copy(
                update={"valid_until": planned.schedule.valid_until(occurrence, series.timeframe)}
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
            self._digest.add(DigestKey(planned.model_name, series.timeframe, occurrence), result)

    async def _deliver(self, key: DigestKey, results: list[ForecastResult]) -> None:
        """Send one group, then mark its occurrence answered for good."""
        delivered = await self.notifier.send(results)
        for result in results:
            run_key = (key.model_name, result.symbol, key.timeframe)
            if delivered:
                await self.state.set_flag(_answered_flag(run_key), key.occurrence.isoformat())
            elif self._answered.get(run_key) == key.occurrence:
                # Telegram took nothing. While the occurrence is still due, the
                # next close runs the model again and sends what it says then.
                del self._answered[run_key]

    async def _already_answered(self, run_key: RunKey, occurrence: datetime) -> bool:
        answered = self._answered.get(run_key)
        if answered is None:
            stored = await self.state.get_flag(_answered_flag(run_key))
            answered = datetime.fromisoformat(stored) if stored else None
        return answered is not None and answered >= occurrence

    async def _closed_candles(
        self, series: ForecastSeries, count: int, *, up_to: Candle | None = None
    ) -> list[Candle]:
        """The last *count* closed bars, oldest first, none past *up_to*."""
        stored = await self.state.get_candles(
            series.symbol, series.timeframe, count + HISTORY_SLACK
        )
        # One bar per open time; the later entry is the live close.
        by_open_time = {candle.open_time: candle for candle in stored}
        if up_to is not None:
            by_open_time[up_to.open_time] = up_to
        horizon = self._clock() + CLOCK_TOLERANCE
        window = [
            candle
            for open_time, candle in sorted(by_open_time.items())
            if (up_to is None or open_time <= up_to.open_time)
            # An announced close is one: ingestion has checked it already.
            and (up_to is not None or _has_closed(candle, series.timeframe, horizon))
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
                    "schedule": planned.schedule.describe(),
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
        """One manual run. It leaves the schedule and the stored result alone.

        A request that cannot be made answers with ``error``: an ordinary reply,
        unlike the router's ``control_error``, which means the service is broken.
        """
        try:
            planned = self._requested_model(command.get("model"))
            series = self._requested_series(planned, command)
            supplied = command.get("params") or {}
            if not isinstance(supplied, dict):
                raise ValueError("params must be an object")
            params = resolve_parameters(planned.model.parameters, planned.params, supplied)
        except ValueError as refusal:
            return {"error": str(refusal)}
        candles = await self._closed_candles(series, planned.model.history_bars)
        async with self._turn:
            result = await self._runner.run(
                planned.model, series, candles, params=params, trigger=ForecastTrigger.REQUEST
            )
        return {"result": result.model_dump(mode="json")}

    def _requested_model(self, requested: Any) -> PlannedModel:
        for planned in self.planned:
            if planned.model_name.casefold() == str(requested or "").casefold():
                return planned
        available = ", ".join(planned.model_name for planned in self.planned)
        raise ValueError(f"no model {requested!r} (available: {available})")

    def _requested_series(self, planned: PlannedModel, command: dict[str, Any]) -> ForecastSeries:
        """Any fed symbol will do; the configured ones are only what runs by itself."""
        requested = command.get("timeframe")
        if not requested and len(planned.timeframes) > 1:
            raise ValueError(f"name a timeframe: {', '.join(planned.timeframes)}")
        timeframe = normalize_timeframe(requested) if requested else planned.timeframes[0]
        if timeframe not in planned.model.timeframes:
            supported = ", ".join(planned.model.timeframes)
            raise ValueError(f"{planned.model_name} only supports {supported}")
        fed_symbols = [feed.symbol for feed in self.feeds if timeframe in feed.timeframes]
        symbol = str(command.get("symbol") or "").upper()
        if symbol not in fed_symbols:
            raise ValueError(
                f"no {timeframe} candles for {symbol or 'an unnamed symbol'} "
                f"(available: {', '.join(fed_symbols) or 'none'})"
            )
        return ForecastSeries(symbol, timeframe)


def _answered_flag(run_key: RunKey) -> str:
    return ":".join(("forecast", "answered", *run_key))


def _has_closed(candle: Candle, timeframe: str, horizon: datetime) -> bool:
    """Whether the bar's bucket has ended. The simulator dates its bars ahead on purpose."""
    if candle.origin is not None and candle.origin.synthetic:
        return True
    return bucket_close(candle.open_time, timeframe) <= horizon


__all__ = ["SERVICE_NAME", "ForecastService", "configured_feeds", "load_planned_models"]
