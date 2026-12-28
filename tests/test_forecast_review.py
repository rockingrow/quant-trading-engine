"""A forecast after it was sent: kept, graded at each close, and shown in its message."""

from __future__ import annotations

import asyncio
import io
from contextlib import asynccontextmanager
from datetime import timedelta

import pytest
from PIL import Image
from sqlalchemy import select
from test_database_namespaces import MemoryDatabase
from test_forecast_service import (  # noqa: F401 - the fixture is used by name
    FEEDS,
    HOUR,
    MONDAY,
    PNG_HEADER,
    ClockedService,
    bar,
    model_class,
    state,
    store,
)

from qte_forecast.review import MOST_REFRESH_ATTEMPTS
from qte_forecast.telegram import MAX_CAPTION_CHARS, ForecastNotifier, format_review
from qte_shared.db.forecasts import ForecastMessageRow, ForecastRepository, ForecastRow
from qte_shared.forecasts.broadcast import FORECAST_BROADCAST_FLAG, ForecastBroadcast
from qte_shared.notifications import ChatTarget, EditOutcome, SendReceipt, SendVerdict

PRIVATE = ChatTarget("-100", 7)
PUBLIC = ChatTarget("-200")


def level(label: str, direction: str, price: float, horizon: int = 3) -> dict:
    return {
        "label": label,
        "direction": direction,
        "price_low": price,
        "probability": 0.6,
        "baseline": 0.58,
        "detail": "2.0 ATR away",
        "target": {"price": price, "horizon_bars": horizon},
        "features": {"distance": 2.0},
    }


def two_levels(self, candles, context):
    """A level each side of a market that ``store`` leaves at 200."""
    return {
        "lines": [level("Gap above", "UP", 205), level("Gap below", "DOWN", 195)],
        "note": "touched within 3 bars",
        "chart": {
            "title": "gaps",
            "scenarios": [
                {"label": "Touched", "price": 205, "probability": 0.6, "baseline": 0.58},
                {"label": "Touched", "price": 195, "probability": 0.6, "baseline": 0.58},
            ],
        },
    }


class RecordingSink:
    """Takes everything, and remembers what was sent and what was edited."""

    ALBUM_LIMIT = 10
    configured = True

    def __init__(self) -> None:
        self.sent: list[tuple] = []
        self.edits: list[tuple] = []
        self.outcome = EditOutcome.OK

    def _receipt(self, *sent) -> SendReceipt:
        self.sent.append(sent)
        return SendReceipt(SendVerdict.TAKEN, message_id=str(len(self.sent)))

    async def post_photo(self, target, image_png, caption, *, reply_to_message_id=None):
        return self._receipt("photo", target, caption)

    async def post_message(self, target, message_text):
        return self._receipt("text", target, message_text)

    async def post_album(self, target, pictures, *, reply_to_message_id=None):
        self.sent.append(("album", target, [symbol for symbol, _ in pictures]))
        return SendReceipt(
            SendVerdict.TAKEN, album_ids=tuple(f"album-{symbol}" for symbol, _ in pictures)
        )

    async def edit_photo(self, target, message_id, image_png, caption):
        assert image_png.startswith(PNG_HEADER)
        self.edits.append(("photo", target, message_id, caption))
        return self.outcome

    async def edit_caption(self, target, message_id, caption):
        self.edits.append(("caption", target, message_id, caption))
        return self.outcome

    async def edit_message(self, target, message_id, message_text):
        self.edits.append(("text", target, message_id, message_text))
        return self.outcome

    async def stop(self) -> None:
        return None


@pytest.fixture
def database():
    database = MemoryDatabase()
    yield database
    database.engine.dispose()


@pytest.fixture
def sink() -> RecordingSink:
    return RecordingSink()


def service_with(redis_state, database, sink, private_model=None, **overrides) -> ClockedService:
    return ClockedService(
        redis_state,
        private_model or model_class(answer=two_levels),
        notifier=ForecastNotifier("-100_7", sink),
        database=database,
        **overrides,
    )


async def close(service, hours: int, *, symbol: str = "XAUUSD", **prices) -> None:
    """The bar closing *hours* after Monday began, and everything it sets off."""
    service.now = MONDAY + hours * HOUR
    candle = bar(service.now, symbol, close=200.0).model_copy(update=prices)
    await service.close_bar(candle)
    await service.review.settled()


async def rows(database, table):
    async with database.session() as session:
        return list((await session.execute(select(table))).scalars())


# ── Keeping it ────────────────────────────────────────────────────────────


async def test_a_scheduled_forecast_is_kept_and_a_manual_one_is_not(state, database, sink):  # noqa: F811
    await store(state, MONDAY - HOUR)
    service = service_with(state, database, sink)
    await close(service, 0)
    [stored] = await rows(database, ForecastRow)
    assert (stored.model, stored.symbol, stored.status) == ("FVG", "XAUUSD", "OPEN")
    assert stored.outcomes == [None, None]
    assert stored.result["params"] == {"min_gap": 0.25}
    assert stored.result["lines"][0]["features"] == {"distance": 2.0}
    [message] = await rows(database, ForecastMessageRow)
    assert message.receipts["private:-100_7"]["photo:XAUUSD"]["message_ids"] == ["1"]
    await service.ask(action="run", model="FVG", symbol="XAUUSD")
    assert len(await rows(database, ForecastRow)) == 1


async def test_a_quiet_run_leaves_nothing_and_an_ungraded_one_says_so(state, database, sink):  # noqa: F811
    await store(state, MONDAY - HOUR)
    quiet = service_with(state, database, sink, model_class(answer=lambda *_: None))
    await close(quiet, 0)
    assert await rows(database, ForecastRow) == []
    ungraded = service_with(state, database, sink, {"INSIDE": model_class()})
    await close(ungraded, 1)
    [stored] = await rows(database, ForecastRow)
    assert stored.status == "UNSCORED"
    assert await ForecastRepository(database).open_series() == set()


async def test_a_database_that_is_down_costs_the_record_and_not_the_message(
    state,  # noqa: F811
    database,
    sink,
):
    class Down(MemoryDatabase):
        @asynccontextmanager
        async def session(self):
            raise ConnectionError("no route")
            yield

    await store(state, MONDAY - HOUR)
    service = service_with(state, Down(), sink)
    await close(service, 0)
    await close(service, 1)
    assert [kind for kind, *_ in sink.sent] == ["photo"]


# ── Grading and showing it ────────────────────────────────────────────────


async def test_each_level_is_shown_as_it_settles_and_the_last_completes_it(state, database, sink):  # noqa: F811
    await store(state, MONDAY - HOUR)
    service = service_with(state, database, sink)
    await close(service, 0)
    await close(service, 1)
    assert sink.edits == []
    await close(service, 2, high=206.0)
    [(kind, target, message_id, caption)] = sink.edits
    assert (kind, target, message_id) == ("photo", PRIVATE, "1")
    assert "Gap above · reached · 2 bars" in caption
    assert "Gap below · open" in caption
    # Only what happened: no chance, no baseline, no detail, no note.
    for gone in ("60%", "58%", "ATR", "touched within"):
        assert gone not in caption
    [stored] = await rows(database, ForecastRow)
    assert (stored.status, stored.outcomes[1]) == ("OPEN", None)
    await close(service, 3)
    assert "Gap below · expired · 3 bars" in sink.edits[1][3]
    [stored] = await rows(database, ForecastRow)
    assert stored.status == "COMPLETED"
    assert [outcome["state"] for outcome in stored.outcomes] == ["REACHED", "EXPIRED"]
    # Done with: later closes edit nothing.
    await close(service, 4, high=300.0)
    assert len(sink.edits) == 2


async def test_a_restart_grades_what_closed_while_it_was_down(state, database, sink):  # noqa: F811
    await store(state, MONDAY - HOUR)
    await close(service_with(state, database, sink), 0)
    for hours in range(1, 6):
        await state.push_candle(
            bar(MONDAY + hours * HOUR, close=200.0).model_copy(
                update={"low": 194.0} if hours == 2 else {}
            )
        )
    # No model runs on the symbol any more, and its forecast is still followed.
    restarted = service_with(state, database, sink, feeds=[FEEDS[1]], now=MONDAY + 5 * HOUR)
    await restarted.start()
    await restarted.review.settled()
    assert restarted.subjects.candle_closed("XAUUSD", "H1") in restarted.bus.handlers
    [stored] = await rows(database, ForecastRow)
    assert [outcome["state"] for outcome in stored.outcomes] == ["EXPIRED", "REACHED"]
    assert stored.outcomes[1]["bars"] == 2
    assert len(sink.edits) == 1
    await restarted.stop()


async def test_an_album_changes_the_picture_and_the_rows_of_one_symbol(state, database, sink):  # noqa: F811
    for symbol in ("XAUUSD", "US500"):
        await store(state, MONDAY - HOUR, symbol)
    service = service_with(state, database, sink, group_seconds=0.05)
    for symbol in ("XAUUSD", "US500"):
        candle = bar(MONDAY, symbol, close=200.0)
        await service.state.push_candle(candle)
        await service.on_candle(candle)
    await service.settled()
    assert [kind for kind, *_ in sink.sent] == ["text", "album"]
    await close(service, 1, high=206.0)
    text, picture = sink.edits
    assert text[0] == "text"
    assert "Gap above · reached · 1 bar\n" in text[3]
    # The other symbol still says what it said.
    assert "60% (any level 58%)" in text[3].split("XAUUSD")[0]
    assert picture == ("photo", PRIVATE, "album-XAUUSD", "XAUUSD")


async def test_the_public_channel_is_brought_up_to_date_too(state, database, sink):  # noqa: F811
    broadcast = ForecastBroadcast(enabled=True, models=["FVG"], channels=["-200"])
    await state.set_flag(FORECAST_BROADCAST_FLAG, broadcast.to_payload())
    await store(state, MONDAY - HOUR)
    service = service_with(state, database, sink)
    await close(service, 0)
    await close(service, 1, high=206.0)
    assert {target for _, target, *_ in sink.edits} == {PRIVATE, PUBLIC}


async def test_an_edit_put_off_is_tried_again_and_a_deleted_message_is_not(state, database, sink):  # noqa: F811
    await store(state, MONDAY - HOUR)
    service = service_with(state, database, sink)
    await close(service, 0)
    sink.outcome = EditOutcome.FAILED
    await close(service, 1, high=206.0)
    await close(service, 2)
    assert len(sink.edits) == 2
    sink.outcome = EditOutcome.MISSING
    await close(service, 3)
    assert len(sink.edits) == 3
    [message] = await rows(database, ForecastMessageRow)
    assert not message.needs_refresh
    assert message.receipts["private:-100_7"]["photo:XAUUSD"]["message_ids"] == [None]


async def test_a_message_telegram_never_takes_is_given_up(state, database, sink):  # noqa: F811
    await store(state, MONDAY - HOUR)
    service = service_with(state, database, sink)
    await close(service, 0)
    sink.outcome = EditOutcome.FAILED
    for hours in range(3, MOST_REFRESH_ATTEMPTS + 8):
        await state.push_candle(bar(MONDAY + (hours - 2) * HOUR, close=200.0))
        await close(service, hours, high=206.0)
    assert len(sink.edits) < MOST_REFRESH_ATTEMPTS + 5
    [message] = await rows(database, ForecastMessageRow)
    assert not message.needs_refresh


async def test_another_namespace_neither_sees_nor_grades_it(state, database, sink):  # noqa: F811
    await store(state, MONDAY - HOUR)
    await close(service_with(state, database, sink), 0)
    elsewhere = ForecastRepository(database)
    elsewhere._namespace = "prod:live:mt5"
    assert await elsewhere.open_series() == set()
    assert await elsewhere.visible("XAUUSD", MONDAY - 9 * HOUR, MONDAY + HOUR) == []
    here = ForecastRepository(database)
    assert len(await here.visible("XAUUSD", MONDAY - 9 * HOUR, MONDAY + HOUR)) == 1
    assert await here.visible("XAUUSD", MONDAY - 9 * HOUR, MONDAY - HOUR) == []


async def test_the_redrawn_picture_runs_on_past_the_forecast(state, database, sink):  # noqa: F811
    await store(state, MONDAY - HOUR, count=120)
    service = service_with(state, database, sink, model_class(answer=two_levels, history_bars=100))
    await close(service, 0)
    seen = []
    draw = service.review._draw

    async def spy(answers):
        seen.extend(answers)
        return await draw(answers)

    service.review._draw = spy
    await close(service, 1)
    await close(service, 2, high=206.0, low=194.0)
    [answer] = seen
    assert answer.candles[-1].open_time == MONDAY + HOUR
    picture = await draw(seen)
    assert Image.open(io.BytesIO(picture)).size[0] > 1000


async def test_a_reviewed_caption_fits_whatever_the_model_named(state, database, sink):  # noqa: F811
    def wordy(self, candles, context):
        lines = [level(f"<{'long' * 25}> {place}", "UP", 205) for place in range(20)]
        return {**two_levels(self, candles, context), "lines": lines}

    await store(state, MONDAY - HOUR)
    service = service_with(state, database, sink, model_class(answer=wordy))
    await close(service, 0)
    await close(service, 1, high=206.0)
    [forecast] = await ForecastRepository(database).visible(
        "XAUUSD", MONDAY - timedelta(days=1), MONDAY + HOUR
    )
    text = format_review([forecast], MAX_CAPTION_CHARS)
    assert len(text) <= MAX_CAPTION_CHARS + len("\n… truncated")


async def test_series_closing_together_spend_one_attempt(state, database, sink):  # noqa: F811
    await store(state, MONDAY - HOUR)
    service = service_with(state, database, sink)
    await close(service, 0)
    sink.outcome = EditOutcome.FAILED
    await close(service, 1, high=206.0)
    for _ in range(MOST_REFRESH_ATTEMPTS + 1):
        service.review._refresh_soon()
        await service.review.settled()
    assert len(sink.edits) == 1
    sink.outcome = EditOutcome.OK
    await close(service, 2)
    assert len(sink.edits) == 2
    [message] = await rows(database, ForecastMessageRow)
    assert (message.needs_refresh, message.refresh_attempts) == (False, 0)


async def test_a_database_that_hangs_does_not_hold_later_refreshes(
    state,  # noqa: F811
    database,
    sink,
    monkeypatch,
):
    await store(state, MONDAY - HOUR)
    service = service_with(state, database, sink)
    await close(service, 0)
    monkeypatch.setattr("qte_forecast.review.DATABASE_TIMEOUT", 0.05)
    reading = service.review._repository.messages_to_refresh

    async def hang():
        await asyncio.Event().wait()

    service.review._repository.messages_to_refresh = hang
    service.review._refresh_soon()
    await asyncio.wait_for(service.review.settled(), 2)
    monkeypatch.undo()
    service.review._repository.messages_to_refresh = reading
    await close(service, 1, high=206.0)
    assert len(sink.edits) == 1


async def test_a_forecast_that_cannot_be_read_costs_the_others_nothing(state, database, sink):  # noqa: F811
    await store(state, MONDAY - HOUR)
    service = service_with(state, database, sink)
    await close(service, 0)
    async with database.session() as session:
        [good] = (await session.execute(select(ForecastRow))).scalars()
        session.add(
            ForecastRow(
                namespace=good.namespace,
                model="OLD",
                symbol=good.symbol,
                timeframe=good.timeframe,
                as_of=good.as_of,
                status=good.status,
                result={"model": "OLD"},
                outcomes=[None],
            )
        )
    await close(service, 1, high=206.0)
    assert len(sink.edits) == 1


async def test_the_picture_stays_when_its_first_candle_is_gone(state, database, sink):  # noqa: F811
    await store(state, MONDAY - HOUR)
    service = service_with(state, database, sink)
    await close(service, 0)
    sink.outcome = EditOutcome.FAILED
    await close(service, 1, high=206.0)
    sink.outcome = EditOutcome.OK

    async def later_only(series, up_to):
        return [bar(MONDAY + 5 * HOUR, close=200.0)]

    service.review._read_candles = later_only
    await close(service, 2)
    assert [kind for kind, *_ in sink.edits] == ["photo", "caption"]
    assert "Gap above · reached" in sink.edits[-1][3]


async def test_a_shared_note_does_not_push_an_outcome_out(state, database, sink):  # noqa: F811
    def noted(self, candles, context):
        return {**two_levels(self, candles, context), "note": "about the model " * 30}

    await store(state, MONDAY - HOUR)
    service = service_with(state, database, sink, model_class(answer=noted))
    await close(service, 0)
    [forecast] = await ForecastRepository(database).visible(
        "XAUUSD", MONDAY - timedelta(days=1), MONDAY + HOUR
    )
    text = format_review([forecast] * 8)
    assert "about the model" not in text
    assert text.count("XAUUSD") == 8
