"""Everything the bot asks the engine, in one place.

Four sources, picked by what the question actually is:

* **NATS request/reply** for anything only a *running* process knows or can do
  — how full a strategy's in-memory window is, closing a position, re-asking a
  vendor for history. The same actions ``qte-control`` uses; there is no HTTP
  control plane in this repository and this does not add one.
* **Redis** for the candle windows, and for the bar gate and the entry gate,
  which are stored rather than broadcast so that a runner restarting during a
  pause comes back paused. Written here and announced over NATS second, exactly as
  ``qte-control`` does it for shadow mode.
* **Postgres** for the book: open positions, and the closed cycles behind
  ``/closed``. Both answer without a runner, which is deliberate — "what am I
  holding" is the question you most want answered when the runner is down.
* **The ``__strategies__/`` mount** for which build of each strategy
  repository is deployed — its ``BUNDLE_VERSION.json`` — and what it
  publishes. Read from disk, so it answers without a runner and without
  importing a line of private code. ``__forecasts__/`` is read the same way,
  for ``/models``.
* **The configuration files** for the symbol → strategy table and the
  data-provider plans, which are what an operator edits and so what they
  expect a command to read back.

The drill behind ``/demo`` is the one thing here that *runs* rather than asks:
it drives the mounted strategies itself, in a worker thread, exactly as
``make demo-signal`` does. It belongs in the bot and not in the runner because
it is seconds of CPU per pair and the live loop must not spend them — and it is
safe beside a running runner because it writes no engine state.

Every method is best-effort and returns ``None`` (or an empty page) when the
engine cannot be reached, so a handler renders "could not reach the runner"
instead of a traceback in the chat.
"""

from __future__ import annotations

import asyncio
import base64
from collections.abc import Callable
from typing import Any

from qte_bot.mounts import (
    MountedForecastRepository,
    MountedRepository,
    scan_mounted_forecasts,
    scan_mounted_repositories,
)
from qte_shared.bar_gate import BAR_GATE_FLAG, BarGate
from qte_shared.bus import CONTROL_ERROR_KEY, NatsBus, Subjects, is_control_failure
from qte_shared.cache import RedisState
from qte_shared.config import market_data_plan, provider_market_data_plan, settings
from qte_shared.entry_gate import ENTRY_GATE_FLAG, EntryGate
from qte_shared.forecasts import ForecastResult, SymbolForecast
from qte_shared.forecasts.broadcast import FORECAST_BROADCAST_FLAG, ForecastBroadcast
from qte_shared.forecasts.mount_manifest import forecast_mount_settings
from qte_shared.logging_setup import get_logger
from qte_shared.market_data_plan import MarketDataPlan, SymbolFeed
from qte_shared.strategies.mapping import SymbolMapping
from qte_strategy_engine.db import (
    ClosedCycle,
    OpenPositionRepository,
    SignalRepository,
)
from qte_strategy_engine.demo_signal import (
    DemoDelivery,
    DemoPair,
    DemoSignal,
    build_demo_pairs,
    build_demo_signal,
    publish_demo_signals,
)

log = get_logger(__name__)


class EngineClient:
    """The engine, as the bot sees it."""

    def __init__(
        self,
        *,
        bus: NatsBus | None = None,
        state: RedisState | None = None,
        signals: SignalRepository | None = None,
        positions: OpenPositionRepository | None = None,
        request_timeout: float = 5.0,
        flat_timeout: float = 30.0,
        forecast_timeout: float = 45.0,
    ) -> None:
        self._bus = bus or NatsBus(name="qte-bot", recover=True)
        self._state = state or RedisState()
        self._signals = signals or SignalRepository()
        self._positions = positions or OpenPositionRepository()
        self._subjects = Subjects()
        self._request_timeout = request_timeout
        self._flat_timeout = flat_timeout
        self._forecast_timeout = forecast_timeout
        # One drill at a time per bot process. Two concurrent runs would drive
        # the same strategies over the same synthetic bars for no extra
        # coverage and put every card into the channel twice.
        self._demo_lock = asyncio.Lock()
        # The broadcast setting is one record read, edited and written back: two
        # changes at once would each start from the old record and one would be lost.
        self._broadcast_lock = asyncio.Lock()
        # The entry gate is edited the same way, for the same reason.
        self._entry_gate_lock = asyncio.Lock()

    @property
    def namespace(self) -> str:
        """The book this bot is wired to — in every message, so it is never a guess."""
        return settings.state_scope.namespace

    async def start(self) -> None:
        await self._bus.connect()
        await self._state.connect()

    async def aclose(self) -> None:
        await self._bus.close()
        await self._state.close()

    # ── The plan ──────────────────────────────────────────────────────

    def planned_feeds(self) -> list[SymbolFeed]:
        """What the data-provider settings say is fed, symbol by symbol.

        The source for ``/warmup`` and ``/flush``'s symbol lists, and for
        ``/redis``'s rows: ``config/data_providers/<provider>.toml`` is the file
        an operator edits, so it is the list they expect to be offered. What is
        actually subscribed is ingestion's answer, and it is checked against
        this when a command reaches it.
        """
        return settings.engine.resolve_subscriptions(
            market_data_plan(), settings.market_stream.market_overrides
        )

    def planned_symbols(self) -> list[str]:
        return sorted({feed.symbol for feed in self.planned_feeds()})

    def provider_plans(self) -> dict[str, MarketDataPlan]:
        """Each configured provider's own plan, keyed by provider name.

        The per-provider plans rather than the merged one, because ``[provider]``
        — the vendor's own knobs — survives the merge only when a single
        provider is configured, and the knobs are half of what ``/provider``
        exists to show. Credentials cannot appear: the parser drops every
        credential-shaped key out of ``[provider]`` as it reads the file.
        """
        return {name: provider_market_data_plan(name) for name in settings.market_data.providers}

    async def strategy_mapping(self) -> SymbolMapping:
        """The symbol → strategy table as the runner reads it, parsed off-thread.

        Read from the file rather than asked of the runner on purpose: this is
        the configuration an operator edits, and comparing it with what
        ``/runner`` says is loaded is how a deploy that has not been restarted
        yet shows itself.
        """
        return await asyncio.to_thread(SymbolMapping.load, settings.engine.mapping_file)

    # ── Redis ─────────────────────────────────────────────────────────

    async def candle_windows(self) -> list[dict[str, Any]]:
        """Bars held per planned series, with the newest open time."""
        windows: list[dict[str, Any]] = []
        for feed in self.planned_feeds():
            for timeframe in feed.timeframes:
                try:
                    held = await self._state.count_candles(feed.symbol, timeframe)
                    newest = await self._state.get_candles(feed.symbol, timeframe, count=1)
                except Exception as failure:  # noqa: BLE001 - the bot reports an unreachable service
                    log.warning(
                        "Could not read the %s %s window: %s", feed.symbol, timeframe, failure
                    )
                    windows.append({"symbol": feed.symbol, "timeframe": timeframe, "error": True})
                    continue
                windows.append(
                    {
                        "symbol": feed.symbol,
                        "timeframe": timeframe,
                        "provider": feed.provider or settings.market_data.provider_key,
                        "bars": held,
                        "newest_bar": newest[-1].open_time if newest else None,
                        "error": False,
                    }
                )
        return windows

    async def history_provider(self) -> str | None:
        try:
            return await self._state.get_history_provider()
        except Exception:  # noqa: BLE001 - the bot reports an unreachable service
            return None

    # ── The mount ─────────────────────────────────────────────────────

    async def mounted_repositories(self) -> list[MountedRepository]:
        """The strategy repositories on disk, with the build each one carries.

        Read from the ``__strategies__/`` mount every service container
        shares, not asked of the runner: the question is which build was
        deployed, and a runner that is down — or still holding the build it
        imported before the deploy — would answer a different one.
        """
        return await asyncio.to_thread(scan_mounted_repositories, settings.engine.strategies_dir)

    async def mounted_forecasts(self) -> list[MountedForecastRepository]:
        """The forecast model repositories on disk, with the build each one carries.

        Read from the ``__forecasts__/`` mount for the reason
        :meth:`mounted_repositories` reads the strategies' one: the question is
        which build was deployed, and a service that is down — or still holding
        the build it imported before the deploy — would answer a different one.
        """
        return await asyncio.to_thread(
            scan_mounted_forecasts, forecast_mount_settings.forecasts_dir
        )

    async def mounted_strategy_names(self) -> list[str]:
        """Every strategy the mount record publishes — what a drill can fire.

        The mount, not the runner: :func:`build_demo_pairs` loads the
        strategies off disk itself, so offering the runner's list would offer
        names this bot cannot drill and hide ones it can.
        """
        repositories = await self.mounted_repositories()
        return sorted({name for repository in repositories for name in repository.strategies})

    # ── The drill ─────────────────────────────────────────────────────

    @property
    def demo_running(self) -> bool:
        return self._demo_lock.locked()

    async def fire_demo_signals(
        self, strategy: str | None = None
    ) -> tuple[list[DemoDelivery], list[str]]:
        """Run the demo drill here and publish it; returns deliveries and failures.

        The same code path as ``make demo-signal``, and for the same reason it
        does not go through the runner: driving a strategy over four synthetic
        regimes is seconds of CPU per pair, and the live loop must not spend
        them. It is safe to run beside a live runner because the drill writes
        no engine state — a throwaway ``SignalFactory``, nothing into Redis,
        Postgres or the outbox — and publishes on a subject the broker answers
        with a Telegram card and nothing else.

        Building is synchronous and runs in a worker thread, so the bot keeps
        answering while a drill over a whole mount is in flight. *failures* are
        the pairs whose payload could not be built at all, as readable lines.
        """
        async with self._demo_lock:
            pairs, demos, failures = await asyncio.to_thread(_build_demos, strategy)
            if not pairs:
                return [], failures
            return await publish_demo_signals(demos), failures

    # ── Postgres ──────────────────────────────────────────────────────

    async def open_positions(self) -> list[dict[str, Any]]:
        """The whole book as table rows, each with the timeframe it trades.

        The timeframe is not on the position — a cycle belongs to a (strategy,
        symbol) pair — so it is read back from the signals that opened the
        cycles. One extra query for a column the table is unreadable without.
        """
        positions = await self._positions.list_open()
        timeframes = await self._signals.cycle_timeframes(
            [position.signal_uxid for position in positions]
        )
        return [
            {
                "symbol": position.symbol,
                "timeframe": timeframes.get(position.signal_uxid, ""),
                "strategy": position.strategy,
                "signal_uxid": position.signal_uxid,
                "opened_at": position.opened_at,
                "action": position.action.value,
                "price": position.price,
                "remaining": position.remaining,
            }
            for position in positions
        ]

    async def wider_level_cycles(self) -> list[dict[str, Any]] | None:
        """Closed cycles a worker on a wider risk level may still hold.

        They are in no table of open positions, and ``/flat`` closes them too.
        ``None`` when the audit trail cannot be read.
        """
        try:
            cycles = await self._signals.wider_level_cycles()
        except Exception:
            log.exception("Could not read the cycles a wider risk level may hold")
            return None
        return [{"symbol": cycle.symbol, "strategy": cycle.strategy} for cycle in cycles]

    async def closed_cycles(self, *, limit: int, offset: int) -> tuple[list[ClosedCycle], int]:
        return await self._signals.closed_cycles(limit=limit, offset=offset)

    # ── The runner ────────────────────────────────────────────────────

    async def runner_status(self) -> dict[str, Any] | None:
        return await self._request(self._subjects.engine_control(), {"action": "status"})

    async def flat(
        self, *, everything: bool = False, symbol: str | None = None, strategy: str | None = None
    ) -> dict[str, Any] | None:
        """Ask the runner to close positions. Its reply says what it managed."""
        return await self._request(
            self._subjects.engine_control(),
            {
                "action": "flat",
                "scope": {"everything": everything, "symbol": symbol, "strategy": strategy},
            },
            timeout=self._flat_timeout,
        )

    # ── The bar gate ──────────────────────────────────────────────────

    async def read_gate(self) -> BarGate:
        try:
            return BarGate.from_payload(await self._state.get_flag(BAR_GATE_FLAG, None))
        except Exception as failure:  # noqa: BLE001 - the bot reports an unreachable service
            log.warning("Could not read the bar gate: %s", failure)
            return BarGate()

    async def change_gate(
        self,
        *,
        blocking: bool,
        everything: bool = False,
        symbol: str | None = None,
        strategy: str | None = None,
    ) -> tuple[BarGate | None, bool]:
        """Store the new gate, then tell the running runner to re-read it.

        Returns the stored gate and whether the broadcast got through. Storing
        first is what makes the pause survive a restart; the broadcast only
        decides whether it takes effect now or on the runner's next bar, which
        is why a failed broadcast is reported rather than raised.
        """
        gate = await self.read_gate()
        if blocking:
            gate.prevent(everything=everything, symbol=symbol, strategy=strategy)
        else:
            gate.allow(everything=everything, symbol=symbol, strategy=strategy)
        try:
            await self._state.set_flag(BAR_GATE_FLAG, gate.to_payload())
        except Exception as failure:  # noqa: BLE001 - the bot reports an unreachable service
            # Nothing was changed: a gate that cannot be stored would be lost
            # by the next restart, and reporting it as applied would be a lie
            # about whether a pair is trading.
            log.error("Could not store the bar gate: %s", failure)
            return None, False
        announced = await self._request(self._subjects.engine_control(), {"action": "set_bar_gate"})
        return gate, announced is not None

    # ── The entry gate ────────────────────────────────────────────────

    async def read_entry_gate(self) -> EntryGate | None:
        """Who may not open positions, or ``None`` when Redis cannot be read.

        Never "nobody" on a failure: a change is read, edited and written back,
        and an empty gate written over the stored one would let every other
        blocked strategy trade again.
        """
        try:
            return EntryGate.from_payload(await self._state.get_flag(ENTRY_GATE_FLAG, None))
        except Exception as failure:  # noqa: BLE001 - the bot reports an unreachable service
            log.warning("Could not read the entry gate: %s", failure)
            return None

    async def change_entry_gate(
        self, change: Callable[[EntryGate], bool]
    ) -> tuple[EntryGate | None, bool]:
        """Apply *change* to the stored gate, then tell the runner to re-read it.

        Returns the stored gate and whether the running runner confirmed holding that
        same gate: one that could not read Redis answers with the gate it still has.
        ``(None, False)`` means it could not be read or stored, so nothing changed.
        """
        async with self._entry_gate_lock:
            gate = await self.read_entry_gate()
            if gate is None:
                return None, False
            if change(gate):
                try:
                    await self._state.set_flag(ENTRY_GATE_FLAG, gate.to_payload())
                except Exception as failure:  # noqa: BLE001 - the bot reports an unreachable service
                    log.error("Could not store the entry gate: %s", failure)
                    return None, False
        reply = await self._request(self._subjects.engine_control(), {"action": "set_entry_gate"})
        return gate, reply is not None and reply.get("entry_gate") == gate.to_payload()

    async def strategy_names(self) -> tuple[list[str], bool]:
        """Every strategy the running runner drives, and whether it answered.

        A silent runner is replaced by the mount's list and the mapping table, so
        new positions can be stopped before it is started again. Both, because the
        mount's list is only as good as the last ``make strategy-mount``.
        """
        status = await self.runner_status()
        if status is None:
            names = set(await self.mounted_strategy_names())
            try:
                names.update((await self.strategy_mapping()).strategies)
            except (OSError, ValueError) as failure:
                log.warning("Could not read the strategy mapping: %s", failure)
            return sorted(names), False
        names = {
            str(row["strategy"]) for row in status.get("strategies") or [] if row.get("strategy")
        }
        return sorted(names), True

    # ── Ingestion ─────────────────────────────────────────────────────

    async def ingestion_status(self) -> dict[str, Any] | None:
        return await self._request(self._subjects.ingestion_control(), {"action": "status"})

    async def warmup(self, symbols: list[str] | None) -> dict[str, Any] | None:
        """Re-request the warm-up windows. ``None`` means every planned symbol."""
        return await self._request(
            self._subjects.ingestion_control(),
            {"action": "warmup", "symbols": symbols},
            timeout=self._flat_timeout,
        )

    async def flush(self, symbols: list[str] | None) -> dict[str, Any] | None:
        """Drop the warm-up windows. ``None`` means every planned symbol."""
        return await self._request(
            self._subjects.ingestion_control(),
            {"action": "flush", "symbols": symbols},
            timeout=self._flat_timeout,
        )

    # ── Forecasts ─────────────────────────────────────────────────────

    async def forecast_models(self) -> list[dict[str, Any]] | None:
        """Every running model, as the forecast service describes it."""
        reply = await self._request(self._subjects.forecast_control(), {"action": "models"})
        return None if reply is None else list(reply.get("models") or [])

    async def run_forecast(
        self, model_name: str, symbol: str, timeframe: str | None, params: dict[str, str]
    ) -> SymbolForecast | str | None:
        """One manual request: its answers, or the reason the service refused it.

        *model_name* may be ``all``, and no *timeframe* is every one a model runs on.
        Values travel as they were typed. The service reads them against the
        model's own declaration, so a new model needs nothing changed here.
        """
        reply = await self._request(
            self._subjects.forecast_control(),
            {
                "action": "run",
                "model": model_name,
                "symbol": symbol,
                "timeframe": timeframe,
                "params": params,
            },
            timeout=self._forecast_timeout,
        )
        if reply is None:
            return None
        if "error" in reply:
            return str(reply["error"])
        try:
            results = tuple(map(ForecastResult.model_validate, reply["results"]))
            picture = reply.get("image_png")
            return SymbolForecast(symbol, results, base64.b64decode(picture) if picture else None)
        except (KeyError, ValueError) as failure:
            log.warning("Unreadable forecast for %s %s: %s", model_name, symbol, failure)
            return "the service answered with a result this bot cannot read; deploy both together"

    # ── The forecast broadcast ────────────────────────────────────────

    async def read_forecast_broadcast(self) -> ForecastBroadcast | None:
        """What the public feed is set to, or ``None`` when Redis cannot be read.

        Not the bar gate's "nothing" on a failure: a change is read, edited and
        written back, and an unreadable record answered as an empty one would be
        written over the models and channels an operator had built.
        """
        try:
            return ForecastBroadcast.from_payload(
                await self._state.get_flag(FORECAST_BROADCAST_FLAG, None)
            )
        except Exception as failure:  # noqa: BLE001 - the bot reports an unreachable service
            log.warning("Could not read the forecast broadcast setting: %s", failure)
            return None

    async def change_forecast_broadcast(
        self, change: Callable[[ForecastBroadcast], bool]
    ) -> tuple[ForecastBroadcast | None, bool]:
        """Apply *change* to the stored setting; returns it and whether it changed anything.

        ``(None, False)`` when it could not be read or stored, in which case nothing was
        changed. No message is sent to the forecast service: it reads the setting again
        before each delivery, so the change applies to the next message it posts.
        """
        async with self._broadcast_lock:
            broadcast = await self.read_forecast_broadcast()
            if broadcast is None:
                return None, False
            changed = change(broadcast)
            if not changed:
                return broadcast, False
            try:
                await self._state.set_flag(FORECAST_BROADCAST_FLAG, broadcast.to_payload())
            except Exception as failure:  # noqa: BLE001 - the bot reports an unreachable service
                log.error("Could not store the forecast broadcast setting: %s", failure)
                return None, False
            return broadcast, True

    async def forecast_model_names(self) -> list[str]:
        """The models that can be broadcast: those running, and those that passed the mount.

        Both, because the service may be down while an operator prepares the list,
        and a model it has not loaded yet is still one the mount published.
        """
        names = {
            str(entry["name"]) for entry in await self.forecast_models() or [] if entry.get("name")
        }
        for repository in await self.mounted_forecasts():
            names.update(alias for alias, passed in repository.published.items() if passed)
        return sorted(names, key=str.lower)

    # ── Internals ─────────────────────────────────────────────────────

    async def _request(
        self, subject: str, payload: dict[str, Any], *, timeout: float | None = None
    ) -> dict[str, Any] | None:
        """One control request. ``None`` means nobody answered in time.

        A service that answered only to say it could not serve the request at
        all (:func:`~qte_shared.bus.is_control_failure`) counts as no answer: it
        is a service that is down for this purpose, and showing its error reply
        as a real answer would read as an empty book or a live runner.
        """
        try:
            reply = await self._bus.request(
                subject, payload, timeout=timeout or self._request_timeout
            )
        except Exception as failure:  # noqa: BLE001 - the bot reports an unreachable service
            log.warning("No answer on %s for %s: %s", subject, payload.get("action"), failure)
            return None
        if is_control_failure(reply):
            log.warning(
                "%s could not serve %s: %s",
                subject,
                payload.get("action"),
                reply[CONTROL_ERROR_KEY],
            )
            return None
        return reply if isinstance(reply, dict) else None


def _build_demos(
    strategy: str | None,
) -> tuple[list[DemoPair], list[DemoSignal], list[str]]:
    """Build every pair's payload in one thread, keeping the ones that worked.

    A pair whose payload cannot be built is the drill's finding, not a reason
    to drop the pairs that can: an operator firing the whole mount wants the
    working ones fired and the broken ones named.
    """
    pairs = build_demo_pairs(strategy)
    demos: list[DemoSignal] = []
    failures: list[str] = []
    for pair in pairs:
        try:
            demos.append(build_demo_signal(pair))
        except Exception as failure:
            log.exception(
                "Demo drill could not build a payload for %s on %s",
                pair.strategy_name,
                pair.symbol,
            )
            failures.append(f"{pair.strategy_name} on {pair.symbol}: {failure}")
    return pairs, demos, failures
