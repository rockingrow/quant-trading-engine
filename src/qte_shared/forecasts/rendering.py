"""A forecast as the rows a chat shows, whoever posts it.

The service's own message, the bot's answer to ``/forecast`` and the private
message of a trade all print the same findings, so they print them the same way.
Rows are escaped for Telegram's HTML and carry no markup of their own.

Not re-exported by the package: this half needs the notification helpers, and a
model repository importing the contract should not.
"""

from __future__ import annotations

from datetime import datetime

from qte_shared.config import settings
from qte_shared.forecasts.report import ForecastLine, ForecastResult
from qte_shared.notifications.telegram_sink import escaped

_DIRECTION_MARKS = {"UP": "↑", "DOWN": "↓", None: "•"}


def display_moment(moment: datetime | None) -> str:
    """*moment* in the zone every notification is shown in."""
    if moment is None:
        return "—"
    return f"{moment.astimezone(settings.telegram.display_zone):%Y-%m-%d %H:%M %Z}"


def finding_rows(result: ForecastResult) -> list[str]:
    """What *result* found: a row per line, its detail below it, then the note."""
    rows: list[str] = []
    for line in result.lines:
        rows.append(f"{_DIRECTION_MARKS[line.direction]} {_described(line)}")
        if line.detail:
            rows.append(f"  {escaped(line.detail)}")
    if result.note:
        rows.append(escaped(result.note))
    return rows


def _described(line: ForecastLine) -> str:
    parts = [escaped(line.label)]
    prices = [price for price in (line.price_low, line.price_high) if price is not None]
    if prices:
        parts.append("–".join(f"{price:.8g}" for price in dict.fromkeys(prices)))
    if line.probability is not None and line.baseline is not None:
        parts.append(f"{line.probability:.0%} (any level {line.baseline:.0%})")
    return "  ".join(parts)


__all__ = ["display_moment", "finding_rows"]
