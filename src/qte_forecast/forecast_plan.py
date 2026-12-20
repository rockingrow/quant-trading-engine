"""``config/forecast.toml``: which model runs, on what, and when.

.. code-block:: toml

    [models.FVG]
    symbols = ["XAUUSD", "US500"]
    weekday = "MON"
    time = "00:00"

    [models.FVG.params]
    min_gap_atr = 0.25

Every key is optional and overrides what the model declares. The file decides
*which* models run the way ``strategies_mapping.toml`` does: with no file, every
mounted model runs on its defaults; once there is one, only what it lists runs.

Anything the file asks for that cannot happen — an unknown model, a timeframe
the model does not support, a symbol the feed does not carry at that timeframe —
raises at start-up. A forecast that silently never arrives looks exactly like a
quiet market.
"""

from __future__ import annotations

import tomllib
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from qte_forecast.forecast_loader import ForecastModel
from qte_forecast.parameters import resolve_parameters
from qte_forecast.schedule import SCHEDULE_KEYS, ForecastSchedule, merge_schedule
from qte_shared.logging_setup import get_logger
from qte_shared.market_data_plan import SymbolFeed
from qte_shared.timeframes import normalize_timeframe

log = get_logger(__name__)

MODELS_TABLE = "models"
_MODEL_KEYS = frozenset({"enabled", "symbols", "timeframes", "params"}) | SCHEDULE_KEYS


@dataclass(frozen=True, slots=True)
class ForecastSeries:
    """One (symbol, timeframe) a model runs on."""

    symbol: str
    timeframe: str


@dataclass(frozen=True, slots=True)
class PlannedModel:
    """One model as this deployment runs it."""

    model: ForecastModel
    schedule: ForecastSchedule
    params: dict[str, Any] = field(default_factory=dict)
    series: tuple[ForecastSeries, ...] = ()

    @property
    def model_name(self) -> str:
        return self.model.model_name

    @property
    def symbols(self) -> list[str]:
        return list(dict.fromkeys(entry.symbol for entry in self.series))

    @property
    def timeframes(self) -> list[str]:
        return list(dict.fromkeys(entry.timeframe for entry in self.series))


def load_forecast_plan(
    config_file: Path,
    models: Mapping[str, ForecastModel],
    feeds: Sequence[SymbolFeed],
    *,
    load_failures: Iterable[str] = (),
) -> tuple[PlannedModel, ...]:
    """Read *config_file* and pair every model it enables with the fed series."""
    if not config_file.is_file():
        log.info("No forecast configuration at %s; every model runs on its defaults", config_file)
        return tuple(_plan_model(model, {}, feeds) for model in models.values())

    with config_file.open("rb") as handle:
        document = tomllib.load(handle)
    stray = sorted(set(document) - {MODELS_TABLE})
    if stray:
        raise ValueError(f"{config_file}: unknown table(s) {', '.join(stray)}; use [models.<name>]")
    entries = document.get(MODELS_TABLE, {})
    if not isinstance(entries, dict):
        raise ValueError(f"{config_file}: [{MODELS_TABLE}] must be a table")

    planned: list[PlannedModel] = []
    for model_name, entry in entries.items():
        where = f"{config_file}: [{MODELS_TABLE}.{model_name}]"
        if not isinstance(entry, dict):
            raise ValueError(f"{where} must be a table")
        if not isinstance(entry.get("enabled", True), bool):
            raise ValueError(f"{where}.enabled must be true or false")
        if not entry.get("enabled", True):
            log.info("Forecast model %s is disabled in %s", model_name, config_file)
            continue
        model = models.get(model_name)
        if model is None:
            available = ", ".join(sorted(models)) or "none"
            reasons = "".join(f"\n  not loaded: {failure}" for failure in load_failures)
            raise ValueError(f"{where}: no such model (available: {available}){reasons}")
        try:
            planned.append(_plan_model(model, entry, feeds))
        except ValueError as error:
            raise ValueError(f"{where}: {error}") from None
    for model_name in sorted(set(models) - set(entries)):
        log.info("Forecast model %s is mounted but not in %s", model_name, config_file)
    return tuple(planned)


def _plan_model(
    model: ForecastModel, entry: Mapping[str, Any], feeds: Sequence[SymbolFeed]
) -> PlannedModel:
    unknown = sorted(set(entry) - _MODEL_KEYS)
    if unknown:
        raise ValueError(f"unknown key(s): {', '.join(unknown)}")
    configured_params = entry.get("params", {})
    if not isinstance(configured_params, dict):
        raise ValueError("params must be a table")
    schedule = ForecastSchedule.parse(
        merge_schedule(
            model.schedule, {key: chosen for key, chosen in entry.items() if key in SCHEDULE_KEYS}
        )
    )
    return PlannedModel(
        model=model,
        schedule=schedule,
        params=resolve_parameters(model.parameters, configured_params),
        series=_series(model, entry, feeds),
    )


def _series(
    model: ForecastModel, entry: Mapping[str, Any], feeds: Sequence[SymbolFeed]
) -> tuple[ForecastSeries, ...]:
    timeframes = [
        normalize_timeframe(label) for label in _labels(entry, "timeframes")
    ] or model.default_timeframes
    unsupported = [label for label in timeframes if label not in model.timeframes]
    if unsupported:
        raise ValueError(
            f"{model.model_name} does not support {', '.join(unsupported)} "
            f"(supported: {', '.join(model.timeframes)})"
        )
    fed = {feed.symbol: feed.timeframes for feed in feeds}
    symbols = [label.upper() for label in _labels(entry, "symbols")]
    # A symbol left out is a choice; a symbol named and not fed is a mistake.
    wanted = [
        ForecastSeries(symbol, timeframe)
        for timeframe in dict.fromkeys(timeframes)
        for symbol in dict.fromkeys(symbols or fed)
        if symbols or timeframe in fed[symbol]
    ]
    missing = [series for series in wanted if series.timeframe not in fed.get(series.symbol, ())]
    if missing or not wanted:
        names = ", ".join(f"{series.symbol} {series.timeframe}" for series in missing)
        raise ValueError(
            f"{model.model_name} needs candles the feed does not carry: "
            f"{names or ', '.join(timeframes)}. Add the timeframe to the symbol in "
            "config/data_providers/<provider>.toml"
        )
    return tuple(wanted)


def _labels(entry: Mapping[str, Any], key: str) -> list[str]:
    declared = entry.get(key, [])
    if not isinstance(declared, list) or not all(isinstance(label, str) for label in declared):
        raise ValueError(f"{key} must be a list of names, got {declared!r}")
    if key in entry and not declared:
        raise ValueError(f"{key} is empty; remove it for the default, or set enabled = false")
    return declared


__all__ = ["ForecastSeries", "PlannedModel", "load_forecast_plan"]
