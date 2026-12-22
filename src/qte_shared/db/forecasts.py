"""Every scheduled forecast, what became of it, and the messages that carry it.

Two tables, written by ``qte-forecast`` alone. They live in shared, not with that
service, because the runner reads the first one to draw forecasts on a trade's
chart, and one service may not import another.

``forecasts`` holds one row per answer of a model: what it said (``result``, the
whole :class:`~qte_shared.forecasts.ForecastResult`) and, line by line, how it
ended (``outcomes``). Together they are a labelled training set.

``forecast_messages`` holds one row per message that went out. A message can be
about many symbols, and a repeated one can carry a forecast again, so it names its
forecasts rather than the other way round. The message ids are what lets a picture
already in a chat be replaced once the market has answered.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from pydantic import ValidationError
from sqlalchemy import (
    Boolean,
    DateTime,
    Index,
    Integer,
    String,
    UniqueConstraint,
    func,
    or_,
    select,
    update,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from qte_shared.config import settings
from qte_shared.db.base import Base, new_uuid
from qte_shared.db.session import Database, get_database
from qte_shared.forecasts import ForecastOutcome, ForecastResult
from qte_shared.logging_setup import get_logger

log = get_logger(__name__)

#: At least one line is still waiting for its answer.
STATUS_OPEN = "OPEN"
#: Every line that can be graded has been.
STATUS_COMPLETED = "COMPLETED"
#: No line states a target, so nothing will ever grade it.
STATUS_UNSCORED = "UNSCORED"

#: Most forecasts one chart asks for. It draws a handful; this bounds the read.
MOST_VISIBLE = 200


class ForecastRow(Base):
    """One answer of one model on one close, and how each of its lines ended."""

    __tablename__ = "forecasts"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=new_uuid)
    namespace: Mapped[str] = mapped_column(String(160), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False
    )
    model: Mapped[str] = mapped_column(String(128), nullable=False)
    symbol: Mapped[str] = mapped_column(String(64), nullable=False)
    timeframe: Mapped[str] = mapped_column(String(16), nullable=False)
    #: Close of the last bar the model saw.
    as_of: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    #: When the last line was settled.
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    result: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    #: One entry per line of ``result``, in its order; ``null`` while it is open.
    outcomes: Mapped[list[dict[str, Any] | None]] = mapped_column(JSONB, nullable=False)

    __table_args__ = (
        UniqueConstraint(
            "namespace", "model", "symbol", "timeframe", "as_of", name="uq_forecasts_answer"
        ),
        # The two questions asked of it: what is open on this series, at every
        # close, and what a chart of this symbol can still show.
        Index("ix_forecasts_open", "namespace", "status", "symbol", "timeframe"),
        Index("ix_forecasts_symbol_as_of", "namespace", "symbol", "as_of"),
    )


class ForecastMessageRow(Base):
    """One message about some forecasts, and where in which chat it is."""

    __tablename__ = "forecast_messages"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=new_uuid)
    namespace: Mapped[str] = mapped_column(String(160), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    #: The forecasts each text of the message is about, in the order they are said.
    layout: Mapped[list[list[str]]] = mapped_column(JSONB, nullable=False)
    #: ``<audience>:<chat>`` → part → its Telegram ids, as the notifier reports them.
    receipts: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    #: Forecasts whose outcome the chats do not show yet.
    unshown: Mapped[list[str]] = mapped_column(JSONB, nullable=False)
    #: Whether ``unshown`` holds anything: what the service looks for.
    needs_refresh: Mapped[bool] = mapped_column(Boolean, nullable=False)
    refresh_attempts: Mapped[int] = mapped_column(Integer, nullable=False)

    __table_args__ = (
        Index("ix_forecast_messages_refresh", "namespace", "needs_refresh"),
        Index("ix_forecast_messages_created", "namespace", "created_at"),
    )


@dataclass(frozen=True, slots=True)
class StoredForecast:
    """A forecast as it was made, with what is known of its outcome."""

    forecast_id: str
    result: ForecastResult
    outcomes: tuple[ForecastOutcome | None, ...]
    status: str = STATUS_OPEN

    @property
    def is_answered(self) -> bool:
        """Whether at least one line has its answer."""
        return any(self.outcomes)


@dataclass(frozen=True, slots=True)
class StoredMessage:
    """A message to bring up to date, and the forecasts it is about."""

    message_id: str
    layout: list[list[str]]
    receipts: dict[str, dict[str, Any]]
    unshown: list[str]
    attempts: int
    forecasts: dict[str, StoredForecast] = field(default_factory=dict)


class ForecastRepository:
    """Reads and writes both tables, inside this deployment's namespace.

    It raises. Each caller has a different answer to a database that is down: the
    service still sends the forecast, and the chart is drawn without its overlay.
    """

    def __init__(self, database: Database | None = None) -> None:
        self._db = database or get_database()
        self._namespace = settings.state_scope.namespace

    async def close(self) -> None:
        """Let go of the database's connections."""
        await self._db.close()

    # ── Making a forecast ─────────────────────────────────────────────

    async def save_message(self, layout: Sequence[Sequence[ForecastResult]]) -> str:
        """Store the forecasts of one message about to be sent; the message's id.

        A forecast already stored, by a run that is being repeated, is kept as it is.
        """
        message = ForecastMessageRow(
            id=new_uuid(),
            namespace=self._namespace,
            layout=[],
            receipts={},
            unshown=[],
            needs_refresh=False,
            refresh_attempts=0,
        )
        async with self._db.session() as session:
            stored_layout: list[list[str]] = []
            for results in layout:
                stored_layout.append(
                    [str(await self._forecast_id(session, result)) for result in results]
                )
            message.layout = stored_layout
            session.add(message)
        return str(message.id)

    async def _forecast_id(self, session: Any, result: ForecastResult) -> uuid.UUID:
        statement = select(ForecastRow.id).where(
            ForecastRow.namespace == self._namespace,
            ForecastRow.model == result.model,
            ForecastRow.symbol == result.symbol,
            ForecastRow.timeframe == result.timeframe,
            ForecastRow.as_of == result.as_of,
        )
        found = (await session.execute(statement)).scalar_one_or_none()
        if found is not None:
            return found
        is_graded = any(line.target is not None for line in result.lines)
        row = ForecastRow(
            id=new_uuid(),
            namespace=self._namespace,
            model=result.model,
            symbol=result.symbol,
            timeframe=result.timeframe,
            as_of=result.as_of,
            status=STATUS_OPEN if is_graded else STATUS_UNSCORED,
            result=result.model_dump(mode="json"),
            outcomes=[None] * len(result.lines),
        )
        session.add(row)
        await session.flush()
        return row.id

    async def record_delivery(
        self, message_id: str, audience: str, receipts: Mapping[str, Mapping[str, Any]]
    ) -> None:
        """Keep where *audience* got the message.

        A delivery that is retried for minutes can end after the first outcome is
        in, which then has to be shown like one that came later.
        """
        async with self._db.session() as session:
            message = await self._message(session, message_id)
            message.receipts = {
                **message.receipts,
                **{f"{audience}:{chat}": dict(parts) for chat, parts in receipts.items()},
            }
            forecasts = await self._forecasts(session, _named_in(message.layout))
            message.unshown = [entry.forecast_id for entry in forecasts if entry.is_answered]
            message.needs_refresh = bool(message.unshown)

    # ── Grading it ────────────────────────────────────────────────────

    async def open_series(self) -> set[tuple[str, str]]:
        """``(symbol, timeframe)`` of every forecast still waiting for an answer."""
        statement = (
            select(ForecastRow.symbol, ForecastRow.timeframe)
            .where(ForecastRow.namespace == self._namespace, ForecastRow.status == STATUS_OPEN)
            .distinct()
        )
        async with self._db.session() as session:
            return {(symbol, timeframe) for symbol, timeframe in await session.execute(statement)}

    async def open_forecasts(self, symbol: str, timeframe: str) -> list[StoredForecast]:
        statement = (
            select(ForecastRow)
            .where(
                ForecastRow.namespace == self._namespace,
                ForecastRow.status == STATUS_OPEN,
                ForecastRow.symbol == symbol,
                ForecastRow.timeframe == timeframe,
            )
            .order_by(ForecastRow.as_of)
        )
        async with self._db.session() as session:
            return _readable((await session.execute(statement)).scalars())

    async def settle(
        self, forecast: StoredForecast, outcomes: Sequence[ForecastOutcome | None]
    ) -> None:
        """Write *outcomes* back, and mark every message that shows the forecast."""
        is_complete = all(
            outcome is not None
            for line, outcome in zip(forecast.result.lines, outcomes, strict=True)
            if line.target is not None
        )
        known = [outcome.settled_at for outcome in outcomes if outcome is not None]
        async with self._db.session() as session:
            await session.execute(
                update(ForecastRow)
                .where(ForecastRow.id == uuid.UUID(forecast.forecast_id))
                .values(
                    outcomes=[
                        None if outcome is None else outcome.model_dump(mode="json")
                        for outcome in outcomes
                    ],
                    status=STATUS_COMPLETED if is_complete else STATUS_OPEN,
                    completed_at=max(known) if is_complete and known else None,
                )
            )
            # A message is written just after the forecasts in it, so only those of
            # that time on can name this one. The layout is a list inside a JSON
            # column, searched here because there are few and it needs no index.
            created = select(ForecastRow.created_at).where(
                ForecastRow.id == uuid.UUID(forecast.forecast_id)
            )
            candidates = select(ForecastMessageRow).where(
                ForecastMessageRow.namespace == self._namespace,
                ForecastMessageRow.created_at >= created.scalar_subquery(),
            )
            for message in (await session.execute(candidates)).scalars():
                # With no receipt it is still on its way out, or reached nobody:
                # :meth:`record_delivery` marks it if it arrives.
                if not message.receipts or forecast.forecast_id not in _named_in(message.layout):
                    continue
                message.unshown = sorted({*message.unshown, forecast.forecast_id})
                message.needs_refresh = True
                message.refresh_attempts = 0

    # ── Showing it ────────────────────────────────────────────────────

    async def messages_to_refresh(self) -> list[StoredMessage]:
        """The messages that do not show an outcome yet, oldest first."""
        statement = (
            select(ForecastMessageRow)
            .where(
                ForecastMessageRow.namespace == self._namespace,
                ForecastMessageRow.needs_refresh.is_(True),
            )
            .order_by(ForecastMessageRow.created_at)
        )
        async with self._db.session() as session:
            messages = []
            for row in (await session.execute(statement)).scalars().all():
                forecasts = await self._forecasts(session, _named_in(row.layout))
                messages.append(
                    StoredMessage(
                        message_id=str(row.id),
                        layout=row.layout,
                        receipts=row.receipts,
                        unshown=row.unshown,
                        attempts=row.refresh_attempts,
                        forecasts={entry.forecast_id: entry for entry in forecasts},
                    )
                )
            return messages

    async def finish_refresh(
        self, message: StoredMessage, receipts: Mapping[str, Mapping[str, Any]], *, done: bool
    ) -> None:
        """Keep what is left of *message* in the chats, and whether to try it again.

        What settled while it was being edited stays marked: only a forecast whose
        outcomes are still the ones that were drawn is struck off.
        """
        async with self._db.session() as session:
            row = await self._message(session, message.message_id)
            row.receipts = {
                **row.receipts,
                **{chat: dict(parts) for chat, parts in receipts.items()},
            }
            # What settled meanwhile starts with every attempt of its own.
            row.refresh_attempts = 0 if done else message.attempts + 1
            if not done:
                return
            current = await self._forecasts(session, row.unshown)
            row.unshown = [
                entry.forecast_id
                for entry in current
                if entry.outcomes != message.forecasts[entry.forecast_id].outcomes
            ]
            row.needs_refresh = bool(row.unshown)

    async def visible(self, symbol: str, starts: datetime, ends: datetime) -> list[StoredForecast]:
        """What was forecast on *symbol* and alive between two moments, newest first."""
        statement = (
            select(ForecastRow)
            .where(
                ForecastRow.namespace == self._namespace,
                ForecastRow.symbol == symbol,
                ForecastRow.status != STATUS_UNSCORED,
                ForecastRow.as_of <= ends,
                or_(ForecastRow.completed_at.is_(None), ForecastRow.completed_at >= starts),
            )
            .order_by(ForecastRow.as_of.desc())
            .limit(MOST_VISIBLE)
        )
        async with self._db.session() as session:
            return _readable((await session.execute(statement)).scalars())

    # ── Internals ─────────────────────────────────────────────────────

    async def _message(self, session: Any, message_id: str) -> ForecastMessageRow:
        statement = select(ForecastMessageRow).where(ForecastMessageRow.id == uuid.UUID(message_id))
        return (await session.execute(statement)).scalar_one()

    async def _forecasts(self, session: Any, forecast_ids: Collection[str]) -> list[StoredForecast]:
        if not forecast_ids:
            return []
        wanted = [uuid.UUID(forecast_id) for forecast_id in forecast_ids]
        statement = select(ForecastRow).where(ForecastRow.id.in_(wanted))
        return _readable((await session.execute(statement)).scalars())


def _named_in(layout: Sequence[Sequence[str]]) -> list[str]:
    return [forecast_id for body in layout for forecast_id in body]


def _readable(records: Iterable[ForecastRow]) -> list[StoredForecast]:
    """*records* without those this version cannot read: one must not cost the others."""
    readable = []
    for record in records:
        try:
            readable.append(_stored(record))
        except ValidationError as failure:
            log.warning(
                "Left out the stored forecast %s, which cannot be read: %s", record.id, failure
            )
    return readable


def _stored(row: ForecastRow) -> StoredForecast:
    return StoredForecast(
        forecast_id=str(row.id),
        result=ForecastResult.model_validate(row.result),
        outcomes=tuple(
            None if outcome is None else ForecastOutcome.model_validate(outcome)
            for outcome in row.outcomes
        ),
        status=row.status,
    )


__all__ = [
    "STATUS_COMPLETED",
    "STATUS_OPEN",
    "STATUS_UNSCORED",
    "ForecastMessageRow",
    "ForecastRepository",
    "ForecastRow",
    "StoredForecast",
    "StoredMessage",
]
