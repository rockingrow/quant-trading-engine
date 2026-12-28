"""Strategy-runner configuration (prefix ``QTE_RUNNER__``).

Telegram lives in :class:`qte_shared.config.TelegramSettings` (``QTE_TELEGRAM__``)
instead: ingestion announces itself and forwards its errors through the same
chats, and a setting two services read belongs in ``qte_shared``."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

#: The fallback margin per symbol, as a price distance, for a bar that carries no
#: spread of its own — the bid has to clear a short's target by this much before
#: it is booked. Two to four times what each account quotes now
#: (``config/costs.toml``), so a rollover spike is mostly covered: US30 1.2-1.3
#: (at most 4.0 since August 2026), USTEC 1.1, US500 0.4, XAUUSD 0.25 — a flat
#: ``bracket_short_margin_bps`` of 3 is ~15 points on US30 and kept a filled
#: target open. USOIL and XAGUSD quote wider than
#: the bps default. ``QTE_RUNNER__BRACKET_SHORT_MARGINS`` overrides an entry.
WIDE_SPREAD_MARGINS: dict[str, float] = {
    "USOIL": 0.06,
    "XAGUSD": 0.045,
    "XAUUSD": 1.0,
    "US30": 4.0,
    "USTEC": 2.5,
    "US500": 1.0,
}

PriceDistance = Annotated[float, Field(ge=0, allow_inf_nan=False)]


class RunnerSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="QTE_RUNNER__", extra="ignore")

    #: Whether the runner audits __strategies__/ before it loads them, and how
    #: much authority the verdict has. See :mod:`qte_strategy_engine.preflight`
    #: — "warn" is the default because it changes nothing about which
    #: strategies run, it only makes the loader's skipping legible.
    audit_on_start: Literal["off", "warn", "error", "strict"] = "warn"
    #: Default size attached to an entry whose strategy did not set one.
    default_quantity: float = 0.01
    #: Subscription label. A Redis ownership claim enforces one active runner;
    #: queue distribution alone cannot share its candle or position state.
    queue_group: str = "qte-runners"
    #: Let a restart of the *same container* take back the claim its crashed
    #: predecessor left in Redis. Only the container's PID 1 qualifies; a
    #: recreated container, another host or a host process is still refused.
    #: See :mod:`qte_strategy_engine.instance`.
    reclaim_own_claim: bool = True
    #: Seconds the ownership claim may stay unreadable before the runner stops.
    #: Nothing is decided or sent meanwhile: each caller waits for a reading. The
    #: claim has no expiry, so a Redis that does not answer cannot have given it
    #: to another runner. A claim that is read and is not ours still stops the
    #: runner at once. Zero stops it on the first failed read.
    ownership_read_grace: float = Field(default=60.0, ge=0)
    #: Where that container keeps its identity. It must stay on the container's
    #: own writable layer — never on a mounted volume another container shares.
    instance_file: str = "/tmp/qte-runner.instance"
    #: Subscribe to ticks. Only worth it when a strategy overrides ``on_tick``;
    #: the runner turns it on automatically when one does.
    subscribe_ticks: bool = False
    #: Seconds between retries of broker deliveries whose acknowledgement
    #: timed out. The durable row keeps every attempt on the same delivery ID.
    delivery_retry_interval: float = Field(default=5.0, gt=0)
    #: Seconds after it was staged within which an *entry* whose outcome is not
    #: known is sent again. The payload goes out unchanged, and
    #: algo-trading-broker recognises it by its content for as long as it keeps
    #: the signal, so a second copy opens no second trade. That is the broker's
    #: guarantee and not the transport's: with a consumer that does not make it,
    #: set this and ``close_retry_max_age`` to zero. An entry stops at
    #: ``entry_max_age`` below, however long this is. Past the window the pair
    #: stays blocked until an operator settles the row, because the first copy
    #: may have been taken. Zero never resends one.
    delivery_retry_max_age: float = Field(default=60.0, ge=0)
    #: The same window for every other action. Longer, because the broker holds a
    #: close to no age and an unsent one leaves a position open: it has to outlast
    #: a broker redeploy, not only a lost acknowledgement. Bounded, because it
    #: relies on the broker still having the first copy on record.
    close_retry_max_age: float = Field(default=3600.0, ge=0)
    #: Seconds after the moment an entry is stamped with (its bar's close, or its
    #: tick) within which it may still be sent. An older one is recorded as
    #: ``failed`` and opens no cycle; a close goes out at any age. It is QTE's
    #: copy of a number it cannot read: the broker refuses an entry more than
    #: ``SIGNAL_MAX_AGE_SECONDS`` (60 by default) from its clock and does not
    #: tell the producer, so keep this below that limit, with room for the
    #: publish and the broker's own queue. Zero turns the check off.
    entry_max_age: float = Field(default=45.0, ge=0)
    #: Reconcile Redis history even if the last NATS close was lost entirely.
    history_sync_interval: float = Field(default=5.0, gt=0)
    #: Level for the ``numba`` logger tree, independent of QTE_LOG_LEVEL. JIT
    #: compilation of pandas-ta indicators logs one DEBUG line per SSA/byteflow
    #: step, which drowns the runner's own output when QTE_LOG_LEVEL=DEBUG.
    numba_log_level: str = "WARNING"
    #: Seconds after a bar closed within which the runner still decides on a
    #: close it missed — one published while it was down or still starting. An
    #: older missed bar joins the window as history only: an entry decided
    #: minutes late would go out at a price the backtest never traded. Longer
    #: than ``entry_max_age`` on purpose: a close decided late is still sent.
    catch_up_max_age: float = Field(default=120.0, ge=0)
    #: Seconds between checks that Redis and Postgres both hold the book this
    #: process holds. Every transition writes both, so a difference is a write
    #: that failed; it is repaired from memory and logged. Zero turns it off.
    book_check_interval: float = Field(default=300.0, ge=0)
    #: Seconds between sweeps that flatten an open position whose strategy's
    #: declared weekend window has opened, with no candle close to trigger it.
    #: Bar-driven flattening is the path the backtest also takes, but it leaves
    #: a feed that stalls at 16:50 on a Friday holding the position all weekend.
    #: Zero disables the sweep, leaving only the bar-driven path.
    weekend_flat_sweep_interval: float = Field(default=60.0, ge=0)
    #: What to do on start about an open position the outage left behind. One
    #: pair holds one cycle at a time, so a stale row locks it: every entry the
    #: strategy proposes is refused while the position it is locked on was sized
    #: against a bracket the market left behind hours ago.
    #:
    #:   off     leave the table alone.
    #:   warn    report what would be closed, send nothing — look before acting.
    #:   close   send R_SL for it, which ends the cycle and frees the pair.
    #:
    #: Off by default. Age is not evidence that a position is wrong: a strategy
    #: that holds a cycle until its own exit condition is met can be right to
    #: carry one for days, and an outage nobody can attend to -- overnight, a
    #: weekend, a host that needs hands -- outlasts any window worth setting.
    #: Closing a cycle the strategy would still be managing costs more than
    #: leaving it, and what genuinely has nobody deciding on it is closed by
    #: ``close_orphan_positions`` below on a surer test than age.
    flush_stale_positions: Literal["off", "warn", "close"] = "off"
    #: How old a position has to be, in seconds since its last transition,
    #: before the flush above counts it as stale. Read only when that mode is
    #: not ``off``. The restart it protects against is the long one; a deploy or
    #: a config change comes back inside this window and keeps its positions,
    #: which is what the Redis/Postgres recovery path exists for. Zero makes
    #: every open position stale, which is the unconditional flush.
    stale_position_max_age: float = Field(default=3600.0, ge=0)
    #: What to do on start about an open cycle the mapping table no longer
    #: claims — a strategy dropped from a symbol's list, or a symbol carrying
    #: ``enabled = false``. Nothing decides on those: no slot holds them, no
    #: bar reaches them, and their size is still charged against the account on
    #: every later sizing. Unlike the age flush above this is not a guess —
    #: the operator's own table says the pair is retired.
    #:
    #:   off     leave the table alone, report it as today.
    #:   warn    report what would be closed, send nothing.
    #:   close   send FLAT for it, which ends the cycle.
    #:
    #: A pair the table still claims is never closed here, however long its
    #: slot has been missing: that is a strategy that failed to load or a
    #: repository that is not mounted, and a half-mounted
    #: ``__strategies__/`` must not flatten the book.
    close_orphan_positions: Literal["off", "warn", "close"] = "close"
    #: Whether the runner books the fills of each cycle's resting bracket from
    #: its own bars — see :mod:`qte_strategy_engine.bracket_watch`. The broker
    #: fills a stop or a target without telling QTE, so off leaves every such
    #: cycle open in QTE's book forever. Nothing is ever sent either way; this
    #: is the kill switch, not a mode.
    bracket_watch: Literal["on", "off"] = "on"
    #: For a bar that carries no spread (a bar that does is judged on its own
    #: ask): how far the bid has to trade below a short's target before that
    #: watch books it. The target is bought at the ask and the bars are bid, so a
    #: bare touch is not a fill. In basis points of the price, for any symbol
    #: without a distance of its own. Wider than the spread by enough to survive
    #: it, and no wider: a fill the broker makes inside the margin is not booked.
    bracket_short_margin_bps: float = Field(default=3.0, ge=0, allow_inf_nan=False)
    #: The same distance per symbol, in price units, as JSON:
    #: ``{"XAUUSD": 0.5, "USOIL": 0.08}``.
    bracket_short_margins: dict[str, PriceDistance] = Field(default_factory=dict)

    def short_target_margin(self, symbol: str, price: float) -> float:
        """The price distance a short's target must be cleared by on *symbol*."""
        distances = dict(WIDE_SPREAD_MARGINS)
        distances.update(
            (listed.upper(), distance) for listed, distance in self.bracket_short_margins.items()
        )
        distance = distances.get(symbol.upper())
        if distance is not None:
            return distance
        return price * self.bracket_short_margin_bps / 10_000


runner_settings = RunnerSettings()
