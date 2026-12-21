"""When a model runs by itself.

Every schedule is driven by a closing candle, never by a timer, so a model
always has the bar it is about to read:

* ``candle_close`` — on every close of its timeframe.
* ``daily`` — on the first close **at or after** a time of day.
* ``weekly`` — the same for a weekday and time. Not "the close at exactly that
  time": a holiday Monday has no bar at 00:00, and the first one that week may
  be a day late.

A run is identified by its *occurrence*: the bar's own close time, or the daily or
weekly moment it belongs to. Two closes of one week share an occurrence, which is
what lets the service run a weekly model once however often it restarts.

A model may have several schedules, each for timeframes of its own: H1 every day
and H4 every week. One timeframe has one schedule, because what was last answered
is remembered per model, symbol and timeframe.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, time, timedelta
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from qte_shared.timeframes import CLOCK_TOLERANCE, normalize_timeframe, timeframe_seconds

CANDLE_CLOSE = "candle_close"
DAILY = "daily"
WEEKLY = "weekly"
TRIGGERS = (CANDLE_CLOSE, DAILY, WEEKLY)

#: ``datetime.weekday()`` order.
WEEKDAY_NAMES = ("MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN")

TRIGGER_KEY = "trigger"
TIMEFRAMES_KEY = "timeframes"
DAILY_KEYS = frozenset({"time", "timezone", "grace_hours"})
WEEKLY_KEYS = DAILY_KEYS | {"weekday"}
SCHEDULE_KEYS = WEEKLY_KEYS | {TRIGGER_KEY}

#: How long after its moment a weekly run is still worth making. The latest
#: first bar of a holiday week measured on 2020-2026 history closes 24h late.
DEFAULT_GRACE_HOURS = 30.0
#: The same for a daily run. Shorter than the 22 to 23 hours between a Sunday's
#: midnight and the first close of the week, which would otherwise send Sunday's
#: forecast an hour before Monday's.
DEFAULT_DAILY_GRACE_HOURS = 12.0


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
                raise ValueError(f"{', '.join(misplaced)} does not apply to {CANDLE_CLOSE!r}")
            return cls()
        if trigger not in TRIGGERS:
            raise ValueError(f"trigger must be one of {', '.join(TRIGGERS)}, got {trigger!r}")
        if trigger == DAILY:
            if "weekday" in declared:
                raise ValueError(f"weekday only applies to trigger = {WEEKLY!r}")
            return cls(
                trigger=DAILY,
                at_time=_clock_time(declared.get("time", "00:00")),
                timezone=_timezone(declared.get("timezone", "UTC")),
                grace=_grace(declared.get("grace_hours", DEFAULT_DAILY_GRACE_HOURS), below=24),
            )
        return cls(
            trigger=WEEKLY,
            weekday=_weekday(declared.get("weekday", "MON")),
            at_time=_clock_time(declared.get("time", "00:00")),
            timezone=_timezone(declared.get("timezone", "UTC")),
            grace=_grace(declared.get("grace_hours", DEFAULT_GRACE_HOURS), below=7 * 24),
        )

    @property
    def period(self) -> timedelta:
        """How far apart two daily or two weekly moments are, on the wall clock."""
        return timedelta(days=1 if self.trigger == DAILY else 7)

    def occurrence(self, closed_at: datetime) -> datetime:
        """The run a bar closing at *closed_at* belongs to, in UTC."""
        if self.trigger == CANDLE_CLOSE:
            return closed_at.astimezone(UTC)
        local_close = closed_at.astimezone(self.timezone)
        days_back = (local_close.weekday() - self.weekday) % 7 if self.trigger == WEEKLY else 0
        # Rebuilt from the date rather than subtracted from the close, so the
        # wall-clock time holds across a daylight-saving change.
        moment = datetime.combine(
            local_close.date() - timedelta(days=days_back), self.at_time, tzinfo=self.timezone
        )
        if moment > local_close:
            moment = datetime.combine(
                moment.date() - self.period, self.at_time, tzinfo=self.timezone
            )
        return moment.astimezone(UTC)

    def is_due(self, occurrence: datetime, timeframe: str, *, now: datetime) -> bool:
        """Whether a run for *occurrence* is still worth making at *now*.

        A candle-close run is stale once the next bar has closed: what it would
        say has been superseded. That keeps a backlog — ingestion reconnecting
        after an outage — from turning into one message per missed bar.
        """
        if occurrence > now + CLOCK_TOLERANCE:
            return False
        if self.trigger == CANDLE_CLOSE:
            return now < self.valid_until(occurrence, timeframe)
        return now - occurrence <= self.grace

    def valid_until(self, occurrence: datetime, timeframe: str) -> datetime:
        """When the run after *occurrence* is expected, in UTC."""
        if self.trigger == CANDLE_CLOSE:
            return occurrence + timedelta(seconds=timeframe_seconds(timeframe))
        # On the wall clock, for the same reason as in :meth:`occurrence`.
        following = occurrence.astimezone(self.timezone) + self.period
        return following.astimezone(UTC)

    def describe(self) -> str:
        if self.trigger == CANDLE_CLOSE:
            return "every candle close"
        if self.trigger == DAILY:
            return f"daily, {self.at_time:%H:%M} {self.timezone.key}, first close from then"
        return (
            f"weekly, {WEEKDAY_NAMES[self.weekday]} {self.at_time:%H:%M} {self.timezone.key}, "
            "first close from then"
        )


@dataclass(frozen=True, slots=True)
class ScheduleSet:
    """Every schedule of one model, by the timeframe it is for."""

    by_timeframe: Mapping[str, ForecastSchedule] = field(default_factory=dict)
    #: The one that names no timeframe: for all those no other one names.
    remaining: ForecastSchedule | None = None

    @classmethod
    def parse(cls, declared: Any) -> ScheduleSet:
        """Read one schedule table, or a list of them with ``timeframes`` in each."""
        by_timeframe: dict[str, ForecastSchedule] = {}
        remaining = None
        for table in schedule_tables(declared):
            schedule = ForecastSchedule.parse(
                {key: chosen for key, chosen in table.items() if key != TIMEFRAMES_KEY}
            )
            if TIMEFRAMES_KEY not in table:
                if remaining is not None:
                    raise ValueError("only one schedule may leave out its timeframes")
                remaining = schedule
                continue
            for timeframe in _timeframe_labels(table[TIMEFRAMES_KEY]):
                if timeframe in by_timeframe:
                    raise ValueError(f"{timeframe} has more than one schedule")
                by_timeframe[timeframe] = schedule
        return cls(by_timeframe, remaining)

    def over(self, timeframes: Iterable[str]) -> dict[str, ForecastSchedule]:
        """The schedule of each of *timeframes*, refusing one that has none."""
        chosen = {label: self.by_timeframe.get(label, self.remaining) for label in timeframes}
        uncovered = [label for label, schedule in chosen.items() if schedule is None]
        if uncovered:
            raise ValueError(f"no schedule is for {', '.join(uncovered)}")
        return {label: schedule for label, schedule in chosen.items() if schedule is not None}


def schedule_tables(declared: Any) -> tuple[dict[str, Any], ...]:
    """*declared* as a list of tables, whether it is one or several."""
    if not declared:
        return ({},)
    tables = (declared,) if isinstance(declared, Mapping) else declared
    if not isinstance(tables, Sequence) or not all(isinstance(table, Mapping) for table in tables):
        raise ValueError(f"a schedule is a table or a list of tables, got {declared!r}")
    return tuple(dict(table) for table in tables)


def describe_schedules(schedules: Mapping[str, ForecastSchedule]) -> str:
    """One line for a person; the timeframes are named only when they differ."""
    described: dict[str, list[str]] = {}
    for timeframe, schedule in schedules.items():
        described.setdefault(schedule.describe(), []).append(timeframe)
    if len(described) == 1:
        return next(iter(described))
    return "; ".join(f"{', '.join(labels)}: {text}" for text, labels in described.items())


def merge_schedule(declared: Mapping[str, Any], configured: Mapping[str, Any]) -> dict[str, Any]:
    """The model's schedule with the configuration's keys on top.

    Naming a *different* trigger replaces the model's schedule whole: the
    weekday of a weekly model means nothing once it runs on every close.
    """
    if configured.get(TRIGGER_KEY, declared.get(TRIGGER_KEY)) != declared.get(TRIGGER_KEY):
        return dict(configured)
    return {**declared, **configured}


def _timeframe_labels(declared: Any) -> list[str]:
    if (
        not isinstance(declared, Sequence)
        or isinstance(declared, str)
        or not declared
        or not all(isinstance(label, str) for label in declared)
    ):
        raise ValueError(f"the timeframes of a schedule must be a list of names, got {declared!r}")
    return [normalize_timeframe(label) for label in declared]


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


def _grace(declared: Any, *, below: int) -> timedelta:
    if isinstance(declared, bool) or not isinstance(declared, int | float):
        raise ValueError(f"grace_hours must be a number, got {declared!r}")
    if not 0 < declared < below:
        raise ValueError(f"grace_hours must be between 0 and {below}, got {declared!r}")
    return timedelta(hours=declared)


__all__ = [
    "CANDLE_CLOSE",
    "DAILY",
    "SCHEDULE_KEYS",
    "TRIGGER_KEY",
    "WEEKDAY_NAMES",
    "WEEKLY",
    "ForecastSchedule",
    "ScheduleSet",
    "describe_schedules",
    "merge_schedule",
    "schedule_tables",
]
