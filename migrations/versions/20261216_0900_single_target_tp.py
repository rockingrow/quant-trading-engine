"""Record a single-target entry's one take-profit, ``tp``.

A trade with one target used to be spelled ``tp2`` with ``tp1 = null`` and
closed with ``TP2``. It now has its own action, ``TP``, and its own level,
``tp``, carried on the payload instead of ``tp1``/``tp2``. The three tables that
keep the levels as columns gain a nullable ``tp``: the audit of every signal,
the open cycles, and a backtest's trades. Rows already stored keep it null —
nothing before this revision carried it. ``open_positions.state`` already holds
the whole cycle as JSON, so a restored cycle never depended on the column.
"""

from collections.abc import Sequence

import sqlalchemy as sqlalchemy
from alembic import op

revision: str = "f7c4e2a9b318"
down_revision: str | None = "e6b3d9a1c247"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLES = ("signals", "open_positions", "backtest_trades")


def upgrade() -> None:
    for table_name in _TABLES:
        op.add_column(table_name, sqlalchemy.Column("tp", sqlalchemy.Float(), nullable=True))


def downgrade() -> None:
    for table_name in reversed(_TABLES):
        op.drop_column(table_name, "tp")
