"""``make demo-chart``: a fake position, start to finish, with its charts.

What it proves is the picture path, end to end, without a live runner:

1. synthetic bars are generated for one symbol and timeframe, with a setup, an
   entry and a move to the exit the operator asked for (``--exit``);
2. the entry and exit charts are rendered by the real renderer and, by
   default, written to ``data/chart_png/``;
3. **QTE's chats** get a DEMO position message, the entry chart as a *reply*
   to it, then the message edited to the close and the chart *replaced* by the
   exit one — exactly the sequence a real cycle produces;
4. **the broker** gets the same cycle on ``SIGNALS_DEMO.<strategy>`` (Telegram
   only, never a worker) and both charts on ``CHARTS.<strategy>``. Each chart
   is published right behind its signal, before the broker can have posted
   the broadcast message, so the broker's wait-and-retry is exercised every
   run.

``--scenario out-of-cache`` drops the bars before the entry from the exit
chart's window, the case where a long-held position's entry has scrolled out
of Redis: the exit path then starts from the chart's corner.

It touches no engine state: nothing is read from or written to Redis,
Postgres or the outbox, and the Telegram message is a DEMO card.
"""

from __future__ import annotations

import asyncio
import json
import math
import random
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

from qte_shared.bus import NatsBus, Subjects
from qte_shared.config import settings
from qte_shared.logging_setup import get_logger
from qte_shared.models import BrokerSignal, Candle, PositionBlock, SignalAction, new_uxid
from qte_shared.notifications.telegram_sink import TelegramSink, parse_chat_targets
from qte_shared.strategies.signal_serialization import authenticated_signal
from qte_shared.timeframes import floor_to_bucket, normalize_timeframe, timeframe_seconds
from qte_strategy_engine.chart_notify import (
    CHART_KIND_ENTRY,
    CHART_KIND_EXIT,
    ChartDelivery,
    broker_chart_envelope,
    chart_caption,
    export_png,
)
from qte_strategy_engine.db.repository import TelegramCycleRecord
from qte_strategy_engine.position_chart import (
    ChartExit,
    ChartLevels,
    charts_available,
    render_position_chart,
    select_window,
)
from qte_strategy_engine.telegram_notify import (
    BROADCAST_AUDIENCE,
    PRIVATE_AUDIENCE,
    STATUS_CLOSED,
    format_cycle,
)

log = get_logger(__name__)

DEMO_STRATEGY = "QTE_DEMO_CHART"
SCENARIO_IN_CACHE = "in-cache"
SCENARIO_OUT_OF_CACHE = "out-of-cache"
EXIT_ACTIONS = ("TP2", "SL", "R_SL", "FLAT")

#: Bars generated in total, bars before the entry, and bars the trade runs.
TOTAL_BARS = 500
ENTRY_BAR = 330
#: In the out-of-cache scenario the exit chart's history starts this many bars
#: after the entry, as if Redis had trimmed the entry away.
OUT_OF_CACHE_SKIP = 30

#: A plausible price per symbol family, so the axis reads like the real thing.
BASE_PRICES = {"XAU": 2340.0, "XAG": 29.5, "US500": 5900.0, "USTEC": 21000.0, "US30": 43000.0}
DEFAULT_BASE_PRICE = 1.0850


@dataclass(slots=True)
class DemoChartResult:
    """What the run did, for the console report."""

    png_paths: list[Path] = field(default_factory=list)
    telegram_messages: list[str] = field(default_factory=list)
    broker_subjects: list[str] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)


def _base_price(symbol: str) -> float:
    for prefix, price in BASE_PRICES.items():
        if symbol.upper().startswith(prefix):
            return price
    return DEFAULT_BASE_PRICE


def demo_candles(
    symbol: str, timeframe: str, *, side: str, exit_action: str, seed: int = 7
) -> tuple[list[Candle], ChartLevels, ChartExit, int]:
    """Bars with a setup, an entry and a move to *exit_action*.

    Returns the bars, the entry levels, the exit and the exit bar's index. The
    walk is seeded, so a run draws the same picture every time.
    """
    generator = random.Random(seed)
    label = normalize_timeframe(timeframe)
    bar_seconds = timeframe_seconds(label)
    base = _base_price(symbol)
    volatility = base * 0.0011
    is_long = side.upper() == "LONG"
    direction = 1.0 if is_long else -1.0
    newest_open = floor_to_bucket(datetime.now(UTC), label) - timedelta(seconds=bar_seconds)
    first_open = newest_open - timedelta(seconds=bar_seconds * (TOTAL_BARS - 1))

    def bar(index: int, open_price: float, close_price: float) -> Candle:
        wick = abs(generator.gauss(0, volatility * 0.6))
        return Candle(
            symbol=symbol,
            timeframe=label,
            open_time=first_open + timedelta(seconds=bar_seconds * index),
            open=open_price,
            high=max(open_price, close_price) + wick,
            low=min(open_price, close_price) - abs(generator.gauss(0, volatility * 0.6)),
            close=close_price,
        )

    candles: list[Candle] = []
    price = base
    for index in range(ENTRY_BAR + 1):
        # A slow swing against the trade, then the turn the entry comes out of.
        swing = -direction * volatility * 0.12 * math.sin(index / 55.0)
        turn = direction * volatility * 0.3 if index > ENTRY_BAR - 30 else 0.0
        close_price = price + swing + turn + generator.gauss(0, volatility)
        candles.append(bar(index, price, close_price))
        price = close_price

    entry_price = candles[-1].close
    recent = candles[-14:]
    atr = sum(candle.high - candle.low for candle in recent) / len(recent)
    levels = ChartLevels(
        side="LONG" if is_long else "SHORT",
        entry=entry_price,
        entry_time=candles[-1].open_time + timedelta(seconds=bar_seconds),
        sl=entry_price - direction * 3.0 * atr,
        tp1=entry_price + direction * 3.0 * atr,
        tp2=entry_price + direction * 6.0 * atr,
    )
    action = exit_action.upper()
    target = {
        "TP2": levels.tp2,
        "SL": levels.sl,
        "R_SL": entry_price + direction * 0.5 * atr,
        "FLAT": entry_price + direction * 1.0 * atr,
    }[action]

    # The trade: a walk that ends on the exit price, with noise around the path.
    trade_bars = generator.randint(70, 110)
    for step in range(1, trade_bars + 1):
        progress = step / trade_bars
        anchor = entry_price + (target - entry_price) * progress
        close_price = anchor + generator.gauss(0, volatility * 0.8) * (1 - progress)
        if step == trade_bars:
            close_price = target
        candles.append(bar(len(candles), price, close_price))
        price = close_price
    exit_index = len(candles) - 1
    while len(candles) < TOTAL_BARS:
        close_price = price + generator.gauss(0, volatility)
        candles.append(bar(len(candles), price, close_price))
        price = close_price

    exit_at = ChartExit(
        action=action,
        price=target,
        exit_time=candles[exit_index].open_time + timedelta(seconds=bar_seconds),
    )
    return candles, levels, exit_at, exit_index


def _event(levels: ChartLevels, action: str, price: float, moment: datetime) -> dict:
    """A lifecycle event shaped like :func:`telegram_notify.lifecycle_event`'s."""
    is_entry = action in ("LONG", "SHORT")
    return {
        "delivery_id": f"demo-{action}",
        "action": action,
        "timestamp": moment.astimezone(UTC).isoformat(),
        "price": price,
        "sl": levels.sl if is_entry else None,
        "tp1": levels.tp1 if is_entry else None,
        "tp2": levels.tp2 if is_entry else None,
        "delivery_status": "shadow",
        "transport": "demo",
    }


def _broker_signal(
    symbol: str,
    timeframe: str,
    uxid: str,
    action: str,
    price: float,
    levels: ChartLevels,
    timestamp: datetime,
) -> BrokerSignal:
    is_entry = action in ("LONG", "SHORT")
    return BrokerSignal(
        strategy=DEMO_STRATEGY,
        symbol=symbol,
        timeframe=str(timeframe_seconds(timeframe) // 60),
        signal_uxid=uxid,
        timestamp=timestamp,
        position=PositionBlock(
            action=SignalAction(action),
            price=price,
            quantity=0.01 if is_entry else None,
            sl=levels.sl if is_entry else None,
            tp1=levels.tp1 if is_entry else None,
            tp2=levels.tp2 if is_entry else None,
        ),
        inputs={"demo": "position chart drill"},
    )


async def run_demo_chart(
    *,
    symbol: str = "XAUUSD",
    timeframe: str = "M15",
    side: str = "LONG",
    exit_action: str = "TP2",
    scenario: str = SCENARIO_IN_CACHE,
    export: bool = True,
    telegram: bool = True,
    broker: bool = True,
    pause_seconds: float = 3.0,
) -> DemoChartResult:
    """Draw, store and deliver one fake cycle's two charts."""
    if not charts_available():
        raise ValueError("mplfinance is not installed — run `uv sync --extra charts`")
    if exit_action.upper() not in EXIT_ACTIONS:
        raise ValueError(f"--exit must be one of {', '.join(EXIT_ACTIONS)}")
    label = normalize_timeframe(timeframe)
    side = side.upper()
    result = DemoChartResult()
    candles, levels, exit_at, exit_index = demo_candles(
        symbol, label, side=side, exit_action=exit_action
    )

    entry_window = select_window(candles[: ENTRY_BAR + 1], label, levels)
    exit_history = candles[: exit_index + 1]
    if scenario == SCENARIO_OUT_OF_CACHE:
        exit_history = exit_history[ENTRY_BAR + OUT_OF_CACHE_SKIP :]
    exit_window = select_window(exit_history, label, levels, exit_at)

    zone = settings.telegram.display_zone
    dpi = settings.chart.dpi
    entry_png = await asyncio.to_thread(
        render_position_chart,
        entry_window,
        symbol=symbol,
        timeframe=label,
        levels=levels,
        display_zone=zone,
        dpi=dpi,
    )
    exit_png = await asyncio.to_thread(
        render_position_chart,
        exit_window,
        symbol=symbol,
        timeframe=label,
        levels=levels,
        exit_at=exit_at,
        display_zone=zone,
        dpi=dpi,
    )

    uxid = new_uxid()
    now = datetime.now(UTC)
    entry_delivery = ChartDelivery(
        strategy=DEMO_STRATEGY,
        symbol=symbol,
        timeframe=label,
        signal_uxid=uxid,
        kind=CHART_KIND_ENTRY,
        action=side,
        image_png=entry_png,
        caption=chart_caption(symbol, label, levels, None),
        created_at=now,
    )
    exit_delivery = ChartDelivery(
        strategy=DEMO_STRATEGY,
        symbol=symbol,
        timeframe=label,
        signal_uxid=uxid,
        kind=CHART_KIND_EXIT,
        action=exit_at.action,
        image_png=exit_png,
        caption=chart_caption(symbol, label, levels, exit_at),
        exit_at=exit_at,
        created_at=now + timedelta(seconds=1),
    )

    if export:
        directory = settings.chart.png_dir
        for delivery in (entry_delivery, exit_delivery):
            path = await asyncio.to_thread(export_png, delivery, directory)
            if path is not None:
                result.png_paths.append(path)

    if telegram:
        await _deliver_to_qte_chats(
            result,
            levels,
            exit_at,
            uxid,
            symbol,
            label,
            entry_delivery,
            exit_delivery,
            pause_seconds,
        )
    if broker:
        await _deliver_to_broker(
            result,
            levels,
            exit_at,
            uxid,
            symbol,
            label,
            entry_delivery,
            exit_delivery,
            pause_seconds,
        )
    return result


async def _deliver_to_qte_chats(
    result: DemoChartResult,
    levels: ChartLevels,
    exit_at: ChartExit,
    uxid: str,
    symbol: str,
    timeframe: str,
    entry_delivery: ChartDelivery,
    exit_delivery: ChartDelivery,
    pause_seconds: float,
) -> None:
    """The DEMO card, the entry chart as its reply, then the close over both."""
    sink = TelegramSink()
    audiences = {
        BROADCAST_AUDIENCE: parse_chat_targets(settings.telegram.broadcast_chat_ids),
        PRIVATE_AUDIENCE: parse_chat_targets(settings.telegram.private_chat_ids),
    }
    if not sink.configured or not any(audiences.values()):
        result.problems.append(
            "QTE Telegram is not configured (QTE_TELEGRAM__BOT_TOKEN and a chat list)"
        )
        return
    record = TelegramCycleRecord(
        strategy=DEMO_STRATEGY,
        symbol=symbol,
        signal_uxid=uxid,
        timeframe=timeframe,
        events=[_event(levels, levels.side, levels.entry, levels.entry_time)],
    )
    await sink.start()
    try:
        sent: list[tuple[str, object, str, str | None]] = []
        for audience, targets in audiences.items():
            body = "DEMO — position chart drill\n" + format_cycle(record, audience=audience)
            for target in targets:
                message_id = await sink.send_message(target, body)
                if message_id is None:
                    result.problems.append(f"could not post the DEMO card to {target.label}")
                    continue
                photo_id = await sink.send_photo(
                    target,
                    entry_delivery.image_png,
                    entry_delivery.caption,
                    reply_to_message_id=message_id,
                )
                if photo_id is None:
                    result.problems.append(f"could not reply the entry chart in {target.label}")
                sent.append((audience, target, message_id, photo_id))
                result.telegram_messages.append(
                    f"{audience} {target.label}: message {message_id}, chart {photo_id}"
                )
        await asyncio.sleep(pause_seconds)
        record.events.append(_event(levels, exit_at.action, exit_at.price, exit_at.exit_time))
        record.status = STATUS_CLOSED
        for audience, target, message_id, photo_id in sent:
            body = "DEMO — position chart drill\n" + format_cycle(record, audience=audience)
            await sink.edit_message(target, message_id, body)
            if photo_id is None:
                continue
            outcome = await sink.edit_photo(
                target, photo_id, exit_delivery.image_png, exit_delivery.caption
            )
            result.telegram_messages.append(
                f"{audience} {target.label}: chart {photo_id} replaced by the exit "
                f"({outcome.value})"
            )
    finally:
        await sink.stop()


async def _deliver_to_broker(
    result: DemoChartResult,
    levels: ChartLevels,
    exit_at: ChartExit,
    uxid: str,
    symbol: str,
    timeframe: str,
    entry_delivery: ChartDelivery,
    exit_delivery: ChartDelivery,
    pause_seconds: float,
) -> None:
    """Entry signal + chart, pause, exit signal + chart, on the broker's NATS."""
    bus = NatsBus(
        url=settings.broker_nats_url,
        token=settings.broker_nats_token,
        user=settings.broker.nats_user,
        name="qte-demo-chart",
    )
    try:
        await bus.connect()
    except Exception as exc:  # noqa: BLE001 - reported on the console, not raised
        result.problems.append(f"broker NATS {settings.broker_nats_url} unreachable: {exc}")
        return
    try:
        steps = (
            (levels.side, levels.entry, entry_delivery),
            (exit_at.action, exit_at.price, exit_delivery),
        )
        for index, (action, price, delivery) in enumerate(steps):
            if index:
                await asyncio.sleep(pause_seconds)
            moment = exit_at.exit_time if index else levels.entry_time
            signal = _broker_signal(symbol, timeframe, uxid, action, price, levels, moment)
            signal_subject = Subjects.broker_signal_demo(DEMO_STRATEGY)
            await bus.publish(
                signal_subject, {"payload": authenticated_signal(signal, settings.broker.token)}
            )
            chart_subject = Subjects.broker_chart(DEMO_STRATEGY)
            await bus.publish(
                chart_subject,
                json.dumps(broker_chart_envelope(delivery, demo=True)).encode(),
            )
            await bus.confirm_published()
            result.broker_subjects.append(
                f"{signal_subject} {action} + {chart_subject} {delivery.kind}"
            )
    except Exception as exc:  # noqa: BLE001 - reported on the console, not raised
        result.problems.append(f"broker publish failed: {type(exc).__name__}: {exc}")
    finally:
        await bus.close()


def render_report(result: DemoChartResult) -> str:
    lines = ["Position chart drill"]
    for path in result.png_paths:
        lines.append(f"  PNG       {path}")
    for message in result.telegram_messages:
        lines.append(f"  Telegram  {message}")
    for subject in result.broker_subjects:
        lines.append(f"  Broker    {subject}")
    for problem in result.problems:
        lines.append(f"  Skipped   {problem}")
    return "\n".join(lines)
