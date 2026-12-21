"""What to draw for a forecast, as the model describes it.

The model names prices and moments; the service owns every pixel. So a private
repository needs no plotting library, and every model's picture reads the same way:
candles up to now, the levels that matter, and to the right of them an arrow to each
place price could go next.

An arrow is a place to point at. It is neither a path nor a time, and like any other
probability its number is shown beside the one for any level at that distance.
"""

from __future__ import annotations

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

_STRICT = ConfigDict(frozen=True, from_attributes=True, allow_inf_nan=False, extra="forbid")


class ChartPoint(BaseModel):
    """A price on a candle."""

    model_config = _STRICT

    #: Open time of the candle.
    time: AwareDatetime
    price: float
    label: str = Field(default="", max_length=40)


class ChartLine(BaseModel):
    """A dashed level that runs on past the last candle.

    One point makes it flat from there on. Two points give it a slope.
    """

    model_config = _STRICT

    label: str = Field(default="", max_length=40)
    points: tuple[ChartPoint, ...] = Field(min_length=1, max_length=2)

    @model_validator(mode="after")
    def _runs_forward(self) -> ChartLine:
        if len(self.points) == 2 and self.points[0].time >= self.points[1].time:
            raise ValueError(f"the line {self.label!r} must have its earlier point first")
        return self


class ChartZone(BaseModel):
    """A shaded price range, from the candle that made it to the edge of the chart."""

    model_config = _STRICT

    label: str = Field(default="", max_length=40)
    since: AwareDatetime
    price_low: float
    price_high: float


class ChartScenario(BaseModel):
    """One thing price may do next: an arrow from the last close, and its chance."""

    model_config = _STRICT

    label: str = Field(min_length=1, max_length=40)
    price: float
    #: How far right the arrow ends, for a price that depends on it, such as a sloping
    #: line's. ``None`` leaves it to the chart. Not a time estimate either way.
    bars_ahead: int | None = Field(default=None, ge=1, le=100)
    probability: float = Field(ge=0, le=1)
    baseline: float = Field(ge=0, le=1)


class ForecastChart(BaseModel):
    """Everything drawn over the candles."""

    model_config = _STRICT

    title: str = Field(min_length=1, max_length=80)
    #: Turning points joined in order, and then joined to the last close.
    path: tuple[ChartPoint, ...] = Field(default=(), max_length=12)
    lines: tuple[ChartLine, ...] = Field(default=(), max_length=6)
    #: Room for every zone a model still holds open across the window it read, not
    #: only the handful it scores: a reader judges a level by the ones around it.
    zones: tuple[ChartZone, ...] = Field(default=(), max_length=40)
    #: Two at most: the second colour is the last one that is easy to tell apart.
    scenarios: tuple[ChartScenario, ...] = Field(default=(), max_length=2)


__all__ = ["ChartLine", "ChartPoint", "ChartScenario", "ChartZone", "ForecastChart"]
