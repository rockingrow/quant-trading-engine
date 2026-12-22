"""Keep every scheduled forecast, how it ended, and the messages that carry it.

``qte-forecast`` used to leave only the newest result of a series in Redis, so
nobody could say afterwards whether a forecast had come true. ``forecasts`` holds
each one with the outcome of every line; ``forecast_messages`` holds the Telegram
ids, so the picture in the chat can be replaced when the outcome is known.
"""

from collections.abc import Sequence

import sqlalchemy as sqlalchemy
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "a8d5f3b1c429"
down_revision: str | None = "f7c4e2a9b318"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _moment(name: str) -> sqlalchemy.Column:
    return sqlalchemy.Column(
        name,
        sqlalchemy.DateTime(timezone=True),
        server_default=sqlalchemy.func.now(),
        nullable=False,
    )


def upgrade() -> None:
    op.create_table(
        "forecasts",
        sqlalchemy.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sqlalchemy.Column("namespace", sqlalchemy.String(160), nullable=False),
        _moment("created_at"),
        _moment("updated_at"),
        sqlalchemy.Column("model", sqlalchemy.String(128), nullable=False),
        sqlalchemy.Column("symbol", sqlalchemy.String(64), nullable=False),
        sqlalchemy.Column("timeframe", sqlalchemy.String(16), nullable=False),
        sqlalchemy.Column("as_of", sqlalchemy.DateTime(timezone=True), nullable=False),
        sqlalchemy.Column("status", sqlalchemy.String(16), nullable=False),
        sqlalchemy.Column("completed_at", sqlalchemy.DateTime(timezone=True), nullable=True),
        sqlalchemy.Column("result", postgresql.JSONB, nullable=False),
        sqlalchemy.Column("outcomes", postgresql.JSONB, nullable=False),
        sqlalchemy.UniqueConstraint(
            "namespace", "model", "symbol", "timeframe", "as_of", name="uq_forecasts_answer"
        ),
    )
    op.create_index(
        "ix_forecasts_open", "forecasts", ["namespace", "status", "symbol", "timeframe"]
    )
    op.create_index("ix_forecasts_symbol_as_of", "forecasts", ["namespace", "symbol", "as_of"])
    op.create_table(
        "forecast_messages",
        sqlalchemy.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sqlalchemy.Column("namespace", sqlalchemy.String(160), nullable=False),
        _moment("created_at"),
        sqlalchemy.Column("layout", postgresql.JSONB, nullable=False),
        sqlalchemy.Column("receipts", postgresql.JSONB, nullable=False),
        sqlalchemy.Column("unshown", postgresql.JSONB, nullable=False),
        sqlalchemy.Column("needs_refresh", sqlalchemy.Boolean, nullable=False),
        sqlalchemy.Column("refresh_attempts", sqlalchemy.Integer, nullable=False),
    )
    op.create_index(
        "ix_forecast_messages_refresh", "forecast_messages", ["namespace", "needs_refresh"]
    )
    op.create_index(
        "ix_forecast_messages_created", "forecast_messages", ["namespace", "created_at"]
    )


def downgrade() -> None:
    # The record of what was forecast and how it ended is lost with these; no
    # trade state is.
    op.drop_table("forecast_messages")
    op.drop_table("forecasts")
