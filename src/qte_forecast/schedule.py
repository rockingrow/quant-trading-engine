"""When a model runs by itself.

Both schedules are driven by a closing candle, never by a timer, so a model
always has the bar it is about to read:

* ``candle_close`` — on every close of its timeframe.
* ``weekly`` — on the first close **at or after** a weekday and time. Not "the
  close at exactly that time": a holiday Monday has no bar at 00:00, and the
  first one that week may be a day late.

A run is identified by its *occurrence*: the bar's own close time, or the weekly
moment it belongs to. Two closes of one week share an occurrence, which is what
lets the service run a weekly model once however often it restarts.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, time, timedelta
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from qte_shared.timeframes import timeframe_seconds

CANDLE_CLOSE = "candle_close"
WEEKLY = "weekly"

#: ``datetime.weekday()`` order.
WEEKDAY_NAMES = ("MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN")

TRIGGER_KEY = "trigger"
WEEKLY_KEYS = frozenset({"weekday", "time", "timezone", "grace_hours"})
SCHEDULE_KEYS = WEEKLY_KEYS | {TRIGGER_KEY}

#: How long after its moment a weekly run is still worth making. The latest
#: first bar of a holiday week measured on 2020-2026 history closes 24h late.
DEFAULT_GRACE_HOURS = 30.0


@dataclass(frozen=True, slots=True)
class ForecastSchedule:
    """One parsed schedule. Build it with :meth:`parse`."""

    trigger: str = CANDLE_CLOSE
    weekday: int = 0
    at_time: time = time(0, 0)
    timezone: ZoneInfo = ZoneInfo("UTC")
    grace: timedelta = timedelta(hours=DEFAULT_GRACE_HOURS)

    @classmethod
    def parse(cls, declared: Mapping[str, Any]) -> ForecastSchedule:
        """Read a schedule table, refusing what it cannot honour."""
        unknown = sorted(set(declared) - SCHEDULE_KEYS)
        if unknown:
            raise ValueError(f"unknown schedule key(s): {', '.join(unknown)}")
        trigger = declared.get(TRIGGER_KEY, CANDLE_CLOSE)
        if trigger == CANDLE_CLOSE:
            misplaced = sorted(set(declared) & WEEKLY_KEYS)
            if misplaced:
                raise ValueError(f"{', '.join(misplaced)} only applies to trigger = {WEEKLY!r}")
            return cls()
        if trigger != WEEKLY:
            raise ValueError(f"trigger must be {CANDLE_CLOSE!r} or {WEEKLY!r}, got {trigger!r}")
        return cls(
            trigger=WEEKLY,
            weekday=_weekday(declared.get("weekday", "MON")),
            at_time=_clock_time(declared.get("time", "00:00")),
            timezone=_timezone(declared.get("timezone", "UTC")),
            grace=_grace(declared.get("grace_hours", DEFAULT_GRACE_HOURS)),
        )

    def occurrence(self, closed_at: datetime) -> datetime:
        """The run a bar closing at *closed_at* belongs to, in UTC."""
        if self.trigger == CANDLE_CLOSE:
            return closed_at.astimezone(UTC)
        local_close = closed_at.astimezone(self.timezone)
        days_back = (local_close.weekday() - self.weekday) % 7
        # Rebuilt from the date rather than subtracted from the close, so the
        # wall-clock time holds across a daylight-saving change.
        moment = datetime.combine(
            local_close.date() - timedelta(days=days_back), self.at_time, tzinfo=self.timezone
        )
        if moment > local_close:
            moment = datetime.combine(
                moment.date() - timedelta(days=7), self.at_time, tzinfo=self.timezone
            )
        return moment.astimezone(UTC)

    def is_due(self, occurrence: datetime, timeframe: str, *, now: datetime) -> bool:
        """Whether a run for *occurrence* is still worth making at *now*.

        A candle-close run is stale once the next bar has closed: what it would
        say has been superseded. That keeps a backlog — ingestion reconnecting
        after an outage — from turning into one message per missed bar.
        """
        allowance = (
            self.grace
            if self.trigger == WEEKLY
            else timedelta(seconds=timeframe_seconds(timeframe))
        )
        return now - occurrence <= allowance

    def valid_until(self, occurrence: datetime, timeframe: str) -> datetime:
        """When the run after *occurrence* is expected, in UTC."""
        if self.trigger == CANDLE_CLOSE:
            return occurrence + timedelta(seconds=timeframe_seconds(timeframe))
        # On the wall clock, for the same reason as in :meth:`occurrence`.
        following = occurrence.astimezone(self.timezone) + timedelta(days=7)
        return following.astimezone(UTC)

    def describe(self) -> str:
        if self.trigger == CANDLE_CLOSE:
            return "every candle close"
        return (
            f"weekly, {WEEKDAY_NAMES[self.weekday]} {self.at_time:%H:%M} {self.timezone.key}, "
            "first close from then"
        )


def merge_schedule(declared: Mapping[str, Any], configured: Mapping[str, Any]) -> dict[str, Any]:
    """The model's schedule with the configuration's keys on top.

    Naming a *different* trigger replaces the model's schedule whole: the
    weekday of a weekly model means nothing once it runs on every close.
    """
    if configured.get(TRIGGER_KEY, declared.get(TRIGGER_KEY)) != declared.get(TRIGGER_KEY):
        return dict(configured)
    return {**declared, **configured}


def _weekday(declared: Any) -> int:
    label = str(declared).strip().upper()[:3]
    if label not in WEEKDAY_NAMES:
        raise ValueError(f"weekday must be one of {', '.join(WEEKDAY_NAMES)}, got {declared!r}")
    return WEEKDAY_NAMES.index(label)


def _clock_time(declared: Any) -> time:
    try:
        parsed = datetime.strptime(str(declared), "%H:%M")
    except ValueError:
        raise ValueError(f'time must look like "00:00", got {declared!r}') from None
    return parsed.time()


def _timezone(declared: Any) -> ZoneInfo:
    try:
        return ZoneInfo(str(declared))
    except (ZoneInfoNotFoundError, ValueError):
        raise ValueError(f"timezone must be an IANA name, got {declared!r}") from None


def _grace(declared: Any) -> timedelta:
    if isinstance(declared, bool) or not isinstance(declared, int | float):
        raise ValueError(f"grace_hours must be a number, got {declared!r}")
    if not 0 < declared < 7 * 24:
        raise ValueError(f"grace_hours must be between 0 and 168, got {declared!r}")
    return timedelta(hours=declared)


__all__ = [
    "CANDLE_CLOSE",
    "SCHEDULE_KEYS",
    "WEEKDAY_NAMES",
    "WEEKLY",
    "ForecastSchedule",
    "merge_schedule",
]
