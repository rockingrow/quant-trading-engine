"""What a forecast says, as a model writes it and as a reader receives it.

:class:`ForecastReport` is the model's half: lines and a note. The service adds
everything a model must not be trusted to state about itself — which model ran,
on which bar, with which parameters — and the two together are the
:class:`ForecastResult` that goes to Telegram, to Redis and over NATS.

**A probability never travels alone.** A line that carries one must carry its
``baseline``: the same number for any price level at the same distance. "72% to
touch this gap" reads as a property of the gap; next to "71% for any level there"
it reads as what it is. A pattern with no probability simply leaves both out.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

from qte_shared.forecasts.chart import ForecastChart

#: Version of the :class:`ForecastResult` record other services read.
RESULT_SCHEMA_VERSION = 1


class ForecastState(str, Enum):
    """Whether a result holds an answer, and if not, why."""

    READY = "READY"
    #: Fewer closed bars are stored than the model needs.
    WARMING_UP = "WARMING_UP"
    #: Not run: an earlier run of the same model has outlived its deadline.
    BUSY = "BUSY"
    #: The model raised, ran out of time or returned something unreadable.
    FAILED = "FAILED"


class ForecastTrigger(str, Enum):
    """What made a model run."""

    SCHEDULE = "SCHEDULE"
    REQUEST = "REQUEST"


class ForecastLine(BaseModel):
    """One finding: a zone, a pattern, a level."""

    # ``from_attributes`` is what lets a private repository return its own
    # dataclass: the fields are read by name, as they are for a strategy's intent.
    model_config = ConfigDict(
        frozen=True, from_attributes=True, allow_inf_nan=False, extra="forbid"
    )

    label: str = Field(min_length=1, max_length=120)
    direction: Literal["UP", "DOWN"] | None = None
    price_low: float | None = None
    price_high: float | None = None
    probability: float | None = Field(default=None, ge=0, le=1)
    #: The same probability for any level at the same distance.
    baseline: float | None = Field(default=None, ge=0, le=1)
    detail: str = Field(default="", max_length=400)

    @model_validator(mode="after")
    def _probability_has_a_baseline(self) -> ForecastLine:
        if (self.probability is None) != (self.baseline is None):
            raise ValueError(
                f"{self.label!r} must state probability and baseline together: a probability "
                "without the number for any level at that distance reads as skill"
            )
        return self

    @model_validator(mode="after")
    def _price_zone_is_ordered(self) -> ForecastLine:
        if (
            self.price_low is not None
            and self.price_high is not None
            and self.price_low > self.price_high
        ):
            raise ValueError(f"{self.label!r} has price_low above price_high")
        return self


class ForecastReport(BaseModel):
    """What one model returned for one symbol and timeframe."""

    # A misspelled key is refused: ignored, it would read as a quiet market.
    model_config = ConfigDict(frozen=True, from_attributes=True, extra="forbid")

    lines: tuple[ForecastLine, ...] = ()
    note: str = Field(default="", max_length=1000)
    #: What to draw over the candles; ``None`` sends text alone.
    chart: ForecastChart | None = None


class ForecastResult(BaseModel):
    """A report with its provenance: the record every other service reads."""

    model_config = ConfigDict(frozen=True)

    schema_version: int = RESULT_SCHEMA_VERSION
    model: str
    symbol: str
    timeframe: str
    trigger: ForecastTrigger
    state: ForecastState
    #: Close time of the newest bar the model saw; ``None`` when there was none.
    as_of: AwareDatetime | None = None
    #: Manual replies identify the last bar and warn about missed closes.
    provider: str = ""
    stale: bool = False
    #: When the next scheduled run replaces it; ``None`` for a manual run.
    valid_until: AwareDatetime | None = None
    params: dict[str, Any] = Field(default_factory=dict)
    lines: tuple[ForecastLine, ...] = ()
    note: str = ""
    chart: ForecastChart | None = None
    #: Why there is no answer, when :attr:`state` is not ``READY``.
    reason: str = ""


@dataclass(frozen=True, slots=True)
class SymbolForecast:
    """What the models say about one symbol, and the one picture of all their charts.

    The picture stays out of the records: it is sent, not stored.
    """

    symbol: str
    results: tuple[ForecastResult, ...]
    image_png: bytes | None = None


__all__ = [
    "RESULT_SCHEMA_VERSION",
    "ForecastLine",
    "ForecastReport",
    "ForecastResult",
    "ForecastState",
    "ForecastTrigger",
    "SymbolForecast",
]
