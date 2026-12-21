"""``config/forecast.toml``: which model runs, on what, and when.

.. code-block:: toml

    [symbols]
    XAUUSD = true
    US500 = false

    [models.FVG]
    enabled = true

    [models.FVG.params]
    min_gap_atr = 0.25

A model with several schedules lists them, each with its own timeframes:

.. code-block:: toml

    [[models.FVG.schedules]]
    timeframes = ["H1"]
    trigger = "daily"

    [[models.FVG.schedules]]
    timeframes = ["H4"]
    trigger = "weekly"

Every key is optional and overrides what the model declares. The file decides
*which* models run the way ``strategies_mapping.toml`` does: with no file, every
mounted model runs on its defaults; once there is one, only what it lists runs.

Top-level ``symbols`` controls both scheduled and manual runs. A model may
narrow the selection. Without this key the provider plan still determines
which series are available and validates explicitly requested candles.
"""

from __future__ import annotations

import tomllib
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from qte_forecast.forecast_loader import ForecastModel
from qte_forecast.parameters import resolve_parameters
from qte_forecast.schedule import (
    SCHEDULE_KEYS,
    TRIGGER_KEY,
    ForecastSchedule,
    ScheduleSet,
    describe_schedules,
    merge_schedule,
)
from qte_shared.logging_setup import get_logger
from qte_shared.market_data_plan import SymbolFeed
from qte_shared.timeframes import normalize_timeframe

log = get_logger(__name__)

MODELS_TABLE = "models"
SYMBOLS_KEY = "symbols"
SCHEDULES_KEY = "schedules"
_MODEL_KEYS = (
    frozenset({"enabled", "symbols", "timeframes", "params", SCHEDULES_KEY}) | SCHEDULE_KEYS
)


@dataclass(frozen=True, slots=True)
class ForecastSeries:
    """One (symbol, timeframe) a model runs on."""

    symbol: str
    timeframe: str


@dataclass(frozen=True, slots=True)
class PlannedModel:
    """One model as this deployment runs it."""

    model: ForecastModel
    #: Keep the configured schedules even when every symbol is off.
    schedules: Mapping[str, ForecastSchedule]
    params: dict[str, Any] = field(default_factory=dict)
    series: tuple[ForecastSeries, ...] = ()
    #: An explicit global selection also limits manual requests.
    explicit_symbols: bool = False

    @property
    def model_name(self) -> str:
        return self.model.model_name

    @property
    def symbols(self) -> list[str]:
        return list(dict.fromkeys(entry.symbol for entry in self.series))

    @property
    def timeframes(self) -> list[str]:
        return list(self.schedules)

    def describe_schedule(self) -> str:
        return describe_schedules(self.schedules)

    def outside_feed(self, feeds: Sequence[SymbolFeed]) -> list[str]:
        """Selected subscriptions for which the local provider plan promises no bars."""
        available = {feed.symbol: feed.timeframes for feed in feeds}
        return [
            f"{entry.symbol} {entry.timeframe}"
            for entry in self.series
            if entry.timeframe not in available.get(entry.symbol, ())
        ]


def _document(config_file: Path) -> dict[str, Any]:
    with config_file.open("rb") as handle:
        return tomllib.load(handle)


def has_symbol_selection(config_file: Path) -> bool:
    """Whether the forecast configuration can run without provider subscriptions."""
    return config_file.is_file() and SYMBOLS_KEY in _document(config_file)


def _selected_symbols(document: Mapping[str, Any]) -> tuple[str, ...] | None:
    """None inherits the feed. An explicit empty selection stays empty."""
    if SYMBOLS_KEY not in document:
        return None
    declared = document[SYMBOLS_KEY]
    if isinstance(declared, list):
        entries = [(symbol, True) for symbol in declared]
    elif isinstance(declared, dict):
        entries = list(declared.items())
    else:
        raise ValueError("symbols must be a list of names or a table of true/false switches")
    selected: dict[str, bool] = {}
    for original, enabled in entries:
        symbol = _symbol_name(original)
        if not isinstance(enabled, bool):
            raise ValueError(f"symbols.{symbol} must be true or false")
        if symbol in selected and selected[symbol] != enabled:
            raise ValueError(f"conflicting switches for {symbol}")
        selected[symbol] = enabled
    return tuple(symbol for symbol, enabled in selected.items() if enabled)


def _symbol_name(original: object) -> str:
    """A literal NATS subject component that the bot can also request by name."""
    symbol = original.strip().upper() if isinstance(original, str) else ""
    if (
        not symbol.isprintable()
        or not all(symbol.split("."))
        or any(character.isspace() or character in "*>:=" for character in symbol)
        or symbol == "ALL"
    ):
        raise ValueError(f"invalid forecast symbol {original!r}")
    return symbol


def load_forecast_plan(
    config_file: Path,
    models: Mapping[str, ForecastModel],
    feeds: Sequence[SymbolFeed],
    *,
    load_failures: Iterable[str] = (),
) -> tuple[PlannedModel, ...]:
    """Pair each enabled model with the selected symbols and its own timeframes."""
    if not config_file.is_file():
        log.info("No forecast configuration at %s; every model runs on its defaults", config_file)
        return tuple(_plan_model(model, {}, feeds) for model in models.values())

    document = _document(config_file)
    stray = sorted(set(document) - {MODELS_TABLE, SYMBOLS_KEY})
    if stray:
        raise ValueError(f"{config_file}: unknown table(s) {', '.join(stray)}")
    try:
        selected = _selected_symbols(document)
    except ValueError as error:
        raise ValueError(f"{config_file}: {error}") from None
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
            planned.append(_plan_model(model, entry, feeds, selected))
        except ValueError as error:
            raise ValueError(f"{where}: {error}") from None
    for model_name in sorted(set(models) - set(entries)):
        log.info("Forecast model %s is mounted but not in %s", model_name, config_file)
    return tuple(planned)


def _plan_model(
    model: ForecastModel,
    entry: Mapping[str, Any],
    feeds: Sequence[SymbolFeed],
    selected: tuple[str, ...] | None = None,
) -> PlannedModel:
    unknown = sorted(set(entry) - _MODEL_KEYS)
    if unknown:
        raise ValueError(f"unknown key(s): {', '.join(unknown)}")
    configured_params = entry.get("params", {})
    if not isinstance(configured_params, dict):
        raise ValueError("params must be a table")
    schedule_set = ScheduleSet.parse(_declared_schedules(model, entry))
    timeframes = _planned_timeframes(model, entry, schedule_set)
    if selected is None:
        series = _series(model, entry, feeds, timeframes)
        timeframes = list(dict.fromkeys(planned.timeframe for planned in series))
    else:
        subset = {_symbol_name(label) for label in _labels(entry, SYMBOLS_KEY)}
        series = tuple(
            ForecastSeries(symbol, timeframe)
            for timeframe in timeframes
            for symbol in selected
            if not subset or symbol in subset
        )
        if not series:
            log.info("No symbols enabled for %s", model.model_name)
    return PlannedModel(
        model=model,
        schedules=schedule_set.over(timeframes),
        params=resolve_parameters(model.parameters, configured_params),
        series=series,
        explicit_symbols=selected is not None,
    )


def _declared_schedules(model: ForecastModel, entry: Mapping[str, Any]) -> Any:
    """The model's own schedules with what the configuration says of them on top."""
    configured = {key: chosen for key, chosen in entry.items() if key in SCHEDULE_KEYS}
    if SCHEDULES_KEY in entry:
        if configured:
            raise ValueError(
                f"{', '.join(sorted(configured))} belongs in one of the "
                f"{SCHEDULES_KEY}, not beside them"
            )
        listed = entry[SCHEDULES_KEY]
        if not isinstance(listed, list) or not listed:
            raise ValueError(f"{SCHEDULES_KEY} must be a list of tables, got {listed!r}")
        return listed
    if not configured:
        return model.schedules
    if len(model.schedules) > 1:
        if TRIGGER_KEY not in configured:
            raise ValueError(
                f"{model.model_name} has {len(model.schedules)} schedules, so "
                f"{', '.join(sorted(configured))} could mean either; "
                f"list them all as {SCHEDULES_KEY}"
            )
        return configured
    return merge_schedule(model.schedules[0], configured)


def _planned_timeframes(
    model: ForecastModel, entry: Mapping[str, Any], schedule_set: ScheduleSet
) -> list[str]:
    """What the file names, in ``timeframes`` or in its schedules, or the model's default."""
    named = [normalize_timeframe(label) for label in _labels(entry, "timeframes")]
    scheduled = list(schedule_set.by_timeframe) if SCHEDULES_KEY in entry else []
    stray = [label for label in scheduled if named and label not in named]
    if stray:
        raise ValueError(f"{', '.join(stray)} has a schedule but is not in timeframes")
    if not named:
        others = model.default_timeframes if schedule_set.remaining or not scheduled else ()
        named = [*others, *scheduled]
    unsupported = [label for label in dict.fromkeys(named) if label not in model.timeframes]
    if unsupported:
        raise ValueError(
            f"{model.model_name} does not support {', '.join(unsupported)} "
            f"(supported: {', '.join(model.timeframes)})"
        )
    return list(dict.fromkeys(named))


def _series(
    model: ForecastModel,
    entry: Mapping[str, Any],
    feeds: Sequence[SymbolFeed],
    timeframes: Sequence[str],
) -> tuple[ForecastSeries, ...]:
    fed = {feed.symbol: feed.timeframes for feed in feeds}
    symbols = [label.upper() for label in _labels(entry, "symbols")]
    # A symbol left out is a choice; a symbol named and not fed is a mistake.
    wanted = [
        ForecastSeries(symbol, timeframe)
        for timeframe in timeframes
        for symbol in dict.fromkeys(symbols or fed)
        if symbols or timeframe in fed[symbol]
    ]
    missing = [
        f"{series.symbol} {series.timeframe}"
        for series in wanted
        if series.timeframe not in fed.get(series.symbol, ())
    ]
    unfed = [label for label in timeframes if label not in {series.timeframe for series in wanted}]
    # A timeframe the file names and no symbol is fed would otherwise never be heard of.
    if entry.get("timeframes") or entry.get(SCHEDULES_KEY) or not wanted:
        missing += unfed
    elif unfed:
        log.warning("%s does not run on %s: no symbol is fed it", model.model_name, unfed)
    if missing:
        raise ValueError(
            f"{model.model_name} needs candles the feed does not carry: "
            f"{', '.join(missing)}. Add the timeframe to the symbol in "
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


__all__ = ["ForecastSeries", "PlannedModel", "has_symbol_selection", "load_forecast_plan"]
