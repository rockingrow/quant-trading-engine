"""Executable spec for delivering the position chart.

What is pinned here is the bookkeeping, not the picture: an entry chart is a
reply to the cycle's message, an exit chart replaces it, a chart that is ready
before its message waits and retries instead of being lost, a shadow cycle is
never handed to the broker, and the copy on disk is named for its cycle.

The renderer is replaced by a stub returning fixed bytes, Redis by a dict and
the Bot API by a recorder, so nothing here needs mplfinance or the network.
"""

from __future__ import annotations

import asyncio
import base64
import json
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from qte_shared.config import settings
from qte_shared.models import Candle
from qte_shared.notifications.telegram_sink import ChatTarget, EditOutcome, TelegramSink
from qte_strategy_engine.chart_notify import (
    CHART_KIND_ENTRY,
    CHART_KIND_EXIT,
    PositionChartNotifier,
    broker_chart_envelope,
    chart_caption,
    chart_file_name,
    chart_kind,
    levels_from_event,
)
from qte_strategy_engine.db.repository import TelegramCycleRecord

CYCLE_UXID = "9F2C4B7E18A3D605"
PRIVATE_CHAT = ChatTarget("-1002173777783", 924584)
BAR = timedelta(minutes=15)
FIRST_OPEN = datetime(2026, 12, 1, tzinfo=UTC)
FAKE_PNG = b"\x89PNG\r\n\x1a\nfake"


class FakeRedisClient:
    def __init__(self) -> None:
        self.values: dict[str, str] = {}
        self.hashes: dict[str, dict[str, str]] = {}

    async def set(self, key, value, ex=None):
        self.values[key] = value

    async def get(self, key):
        return self.values.get(key)

    async def hset(self, key, field_name, value):
        self.hashes.setdefault(key, {})[field_name] = value

    async def hget(self, key, field_name):
        return self.hashes.get(key, {}).get(field_name)

    async def expire(self, key, seconds):
        return True


class FakeState:
    def __init__(self, candles: list[Candle]) -> None:
        self.client = FakeRedisClient()
        self._candles = candles

    def key(self, *parts: str) -> str:
        return ":".join(("qte", *parts))

    async def connect(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def get_candles(self, symbol, timeframe, count=0):
        return list(self._candles)


class FakeCycles:
    """Answers ``load`` with whatever message ids the test has posted so far."""

    def __init__(self) -> None:
        self.messages: dict[str, str] = {}
        self.loads = 0

    async def load(self, strategy, symbol, signal_uxid):
        self.loads += 1
        if not self.messages:
            return None
        return TelegramCycleRecord(
            strategy=strategy, symbol=symbol, signal_uxid=signal_uxid, messages=dict(self.messages)
        )


class FakePhotoSink:
    def __init__(self, *, edit_outcome: EditOutcome = EditOutcome.OK) -> None:
        self.configured = True
        self.photos: list[tuple[ChatTarget, str | None, str]] = []
        self.edits: list[tuple[ChatTarget, str, str]] = []
        self._edit_outcome = edit_outcome
        self._next_id = 500

    async def send_photo(self, target, image_png, caption, *, reply_to_message_id=None):
        self._next_id += 1
        self.photos.append((target, reply_to_message_id, caption))
        return str(self._next_id)

    async def edit_photo(self, target, message_id, image_png, caption):
        self.edits.append((target, message_id, caption))
        return self._edit_outcome

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None


class RecordingBus:
    def __init__(self) -> None:
        self.published: list[tuple[str, bytes]] = []

    async def connect(self):
        return None

    async def publish(self, subject, payload):
        self.published.append((subject, payload))

    async def confirm_published(self):
        return None

    async def close(self):
        return None


def _candles(count: int = 300) -> list[Candle]:
    return [
        Candle(
            symbol="XAUUSD",
            timeframe="M15",
            open_time=FIRST_OPEN + BAR * index,
            open=2340.0 + index * 0.1,
            high=2341.0 + index * 0.1,
            low=2339.0 + index * 0.1,
            close=2340.5 + index * 0.1,
        )
        for index in range(count)
    ]


def _event(action: str, price: float, bar_index: int, *, delivery_status: str = "sent") -> dict:
    return {
        "strategy": "QTE_EXAMPLE",
        "symbol": "XAUUSD",
        "timeframe": "15",
        "signal_uxid": CYCLE_UXID,
        "action": action,
        "price": price,
        "sl": price - 5 if action == "LONG" else None,
        "tp1": price + 5 if action == "LONG" else None,
        "tp2": price + 10 if action == "LONG" else None,
        "timestamp": (FIRST_OPEN + BAR * (bar_index + 1)).isoformat(),
        "delivery_status": delivery_status,
    }


@pytest.fixture
def chart_settings(monkeypatch, tmp_path):
    monkeypatch.setattr(settings.chart, "enabled", True)
    monkeypatch.setattr(settings.chart, "export_png", False)
    monkeypatch.setattr(settings.chart, "publish_to_broker", True)
    monkeypatch.setattr(settings.chart, "png_dir", tmp_path)
    monkeypatch.setattr(settings.chart, "reply_retry_seconds", 5.0)
    return tmp_path


def _notifier(sink, cycles, state, bus=None, *, retry_delays=(0.01,)):
    return PositionChartNotifier(
        sink=sink,
        cycles=cycles,
        audiences={"private": [PRIVATE_CHAT], "broadcast": []},
        state=state,
        broker_bus=bus,
        renderer=lambda *arguments, **keywords: FAKE_PNG,
        retry_delays=retry_delays,
    )


def test_chart_kind_draws_entries_and_closes_only():
    assert chart_kind("LONG") == CHART_KIND_ENTRY
    assert chart_kind("SHORT") == CHART_KIND_ENTRY
    assert chart_kind("TP2") == CHART_KIND_EXIT
    assert chart_kind("R_SL") == CHART_KIND_EXIT
    assert chart_kind("FLAT") == CHART_KIND_EXIT
    # A partial take-profit leaves the position open: no new picture.
    assert chart_kind("TP1") is None
    assert chart_kind("bogus") is None


def test_a_single_target_entry_caption_names_tp_alone():
    levels = levels_from_event(
        {"action": "LONG", "price": 2340.0, "sl": 2330.0, "tp": 2360.0, "timestamp": FIRST_OPEN}
    )
    assert levels is not None and levels.tp == 2360.0
    caption = chart_caption("XAUUSD", "M15", levels, None)
    assert caption.endswith("Entry 2340.00 | SL 2330.00 | TP 2360.00")
    assert "TP1" not in caption


def test_chart_file_name_names_the_cycle():
    moment = datetime(2026, 12, 5, 10, 15, tzinfo=UTC)
    assert (
        chart_file_name("US500.cash", "M15", CYCLE_UXID, moment)
        == f"US500.cash_M15_{CYCLE_UXID}_20261205T101500Z.png"
    )
    assert chart_file_name("BTC/USDT", "H1", CYCLE_UXID, moment).startswith("BTC-USDT_H1_")


async def test_entry_chart_replies_to_the_cycle_message(chart_settings):
    sink, cycles, state = FakePhotoSink(), FakeCycles(), FakeState(_candles())
    cycles.messages["private:-1002173777783_924584"] = "77"
    notifier = _notifier(sink, cycles, state)

    delivery = await notifier.process(_event("LONG", 2360.0, 200))
    await asyncio.wait_for(asyncio.gather(*notifier._line_tasks.values()), 2)

    assert delivery is not None and delivery.kind == CHART_KIND_ENTRY
    assert sink.photos == [(PRIVATE_CHAT, "77", delivery.caption)]
    photos_key = state.key("chart", "photos", "QTE_EXAMPLE", "XAUUSD", CYCLE_UXID)
    assert state.client.hashes[photos_key] == {"private:-1002173777783_924584": "501"}


async def test_chart_ready_before_its_message_waits_and_then_replies(chart_settings):
    sink, cycles, state = FakePhotoSink(), FakeCycles(), FakeState(_candles())
    notifier = _notifier(sink, cycles, state)

    await notifier.process(_event("LONG", 2360.0, 200))
    await asyncio.sleep(0.05)
    assert sink.photos == []
    assert cycles.loads >= 2

    # The lifecycle message lands; the next retry finds it and replies.
    cycles.messages["private:-1002173777783_924584"] = "77"
    await asyncio.wait_for(asyncio.gather(*notifier._line_tasks.values()), 2)
    assert [reply_to for _, reply_to, _ in sink.photos] == ["77"]


async def test_exit_chart_replaces_the_entry_photo(chart_settings):
    sink, cycles, state = FakePhotoSink(), FakeCycles(), FakeState(_candles())
    cycles.messages["private:-1002173777783_924584"] = "77"
    notifier = _notifier(sink, cycles, state)

    await notifier.process(_event("LONG", 2360.0, 200))
    exit_delivery = await notifier.process(_event("TP2", 2370.0, 260))
    await asyncio.wait_for(asyncio.gather(*notifier._line_tasks.values()), 2)

    assert exit_delivery is not None and exit_delivery.kind == CHART_KIND_EXIT
    assert len(sink.photos) == 1
    assert sink.edits == [(PRIVATE_CHAT, "501", exit_delivery.caption)]


async def test_exit_chart_waits_behind_an_entry_chart_still_retrying(chart_settings):
    sink, cycles, state = FakePhotoSink(), FakeCycles(), FakeState(_candles())
    notifier = _notifier(sink, cycles, state)

    await notifier.process(_event("LONG", 2360.0, 200))
    await notifier.process(_event("SL", 2355.0, 230))
    await asyncio.sleep(0.05)
    cycles.messages["private:-1002173777783_924584"] = "77"
    await asyncio.wait_for(asyncio.gather(*notifier._line_tasks.values()), 2)

    # Entry first as a reply, then the exit over it — never two photos.
    assert len(sink.photos) == 1
    assert [message_id for _, message_id, _ in sink.edits] == ["501"]


async def test_exit_with_its_photo_gone_is_sent_as_a_fresh_reply(chart_settings):
    sink = FakePhotoSink(edit_outcome=EditOutcome.MISSING)
    cycles, state = FakeCycles(), FakeState(_candles())
    cycles.messages["private:-1002173777783_924584"] = "77"
    notifier = _notifier(sink, cycles, state)

    await notifier.process(_event("LONG", 2360.0, 200))
    await notifier.process(_event("FLAT", 2365.0, 240))
    await asyncio.wait_for(asyncio.gather(*notifier._line_tasks.values()), 2)

    assert len(sink.edits) == 1
    assert [reply_to for _, reply_to, _ in sink.photos] == ["77", "77"]


async def test_an_exit_whose_entry_is_unknown_draws_nothing(chart_settings):
    notifier = _notifier(FakePhotoSink(), FakeCycles(), FakeState(_candles()))

    assert await notifier.process(_event("TP2", 2370.0, 260)) is None


async def test_a_reply_that_never_finds_its_message_gives_up(chart_settings, monkeypatch):
    monkeypatch.setattr(settings.chart, "reply_retry_seconds", 0.05)
    sink, cycles, state = FakePhotoSink(), FakeCycles(), FakeState(_candles())
    notifier = _notifier(sink, cycles, state)

    await notifier.process(_event("LONG", 2360.0, 200))
    await asyncio.wait_for(asyncio.gather(*notifier._line_tasks.values()), 2)

    assert sink.photos == []
    assert notifier._lines == {}


async def test_only_a_signal_the_broker_took_is_published(chart_settings):
    bus = RecordingBus()
    notifier = _notifier(FakePhotoSink(), FakeCycles(), FakeState(_candles()), bus)

    await notifier.process(_event("LONG", 2360.0, 200, delivery_status="shadow"))
    await notifier.process(_event("TP2", 2370.0, 260, delivery_status="sent"))
    await asyncio.gather(*notifier._side_tasks)

    assert [subject for subject, _ in bus.published] == ["CHARTS.QTE_EXAMPLE"]
    envelope = json.loads(bus.published[0][1])
    assert envelope["schema_version"] == 1
    assert envelope["kind"] == CHART_KIND_EXIT
    assert envelope["signal_uxid"] == CYCLE_UXID
    assert envelope["timeframe"] == "M15"
    assert base64.b64decode(envelope["image_png"]) == FAKE_PNG


async def test_export_writes_the_png_under_its_cycle_name(chart_settings, monkeypatch):
    monkeypatch.setattr(settings.chart, "export_png", True)
    notifier = _notifier(FakePhotoSink(), FakeCycles(), FakeState(_candles()))
    notifier._audiences = {}

    await notifier.process(_event("LONG", 2360.0, 200))

    written = list(chart_settings.glob("*.png"))
    assert len(written) == 1
    assert written[0].name.startswith(f"XAUUSD_M15_{CYCLE_UXID}_")
    assert written[0].read_bytes() == FAKE_PNG


def test_envelope_carries_the_demo_flag():
    from qte_strategy_engine.chart_notify import ChartDelivery

    delivery = ChartDelivery(
        strategy="S",
        symbol="XAUUSD",
        timeframe="M15",
        signal_uxid=CYCLE_UXID,
        kind=CHART_KIND_ENTRY,
        action="LONG",
        image_png=FAKE_PNG,
        caption="c",
        created_at=FIRST_OPEN,
    )
    assert broker_chart_envelope(delivery, demo=True)["demo"] is True


async def test_sink_uploads_a_reply_and_replaces_media(monkeypatch):
    monkeypatch.setattr(settings.telegram, "enabled", True)
    requests: list[httpx.Request] = []

    def answer(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json={"ok": True, "result": {"message_id": 901}})

    sink = TelegramSink("123:ABC")
    sink._client = httpx.AsyncClient(transport=httpx.MockTransport(answer))

    photo_id = await sink.send_photo(PRIVATE_CHAT, FAKE_PNG, "<b>c</b>", reply_to_message_id="77")
    outcome = await sink.edit_photo(PRIVATE_CHAT, "901", FAKE_PNG, "closed")
    await sink.stop()

    assert photo_id == "901"
    assert outcome is EditOutcome.OK
    assert requests[0].url.path.endswith("/sendPhoto")
    body = requests[0].content
    assert b'"message_id": 77' in body and b"allow_sending_without_reply" in body
    assert b"924584" in body  # the forum topic
    assert requests[1].url.path.endswith("/editMessageMedia")
    assert b"attach://chart" in requests[1].content


class RecordingCharts:
    def __init__(self) -> None:
        self.events: list[dict] = []
        self.started = False

    async def start(self) -> None:
        self.started = True

    async def stop(self, *, drain_timeout: float = 5.0) -> None:
        return None

    def note(self, event: dict) -> None:
        self.events.append(event)


async def test_lifecycle_notifier_feeds_charts_even_without_chats_of_its_own(monkeypatch):
    from qte_shared.models import BrokerSignal, PositionBlock, SignalAction
    from qte_strategy_engine.telegram_notify import TelegramLifecycleNotifier

    monkeypatch.setattr(settings.telegram, "broadcast_chat_ids", "")
    monkeypatch.setattr(settings.telegram, "private_chat_ids", "")
    charts = RecordingCharts()
    notifier = TelegramLifecycleNotifier(sink=FakePhotoSink(), cycles=FakeCycles(), charts=charts)
    await notifier.start()

    signal = BrokerSignal(
        strategy="QTE_EXAMPLE",
        symbol="XAUUSD",
        timeframe="15",
        signal_uxid=CYCLE_UXID,
        position=PositionBlock(action=SignalAction.LONG, price=2360.0, quantity=0.1, sl=2355.0),
    )
    notifier.note_signal(signal, delivery_id="d1", delivery_status="sent", transport="nats")
    await notifier.stop()

    assert charts.started
    assert [event["action"] for event in charts.events] == ["LONG"]
    assert charts.events[0]["signal_uxid"] == CYCLE_UXID
    assert charts.events[0]["delivery_status"] == "sent"
