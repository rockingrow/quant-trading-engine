"""Finding the forecast models mounted in ``__forecasts__/``.

The same layout as ``__strategies__/``, with less of it: a private repository is
cloned into its own folder, and a ``manifest.py`` at that folder's root exposes
``load_all()``, returning ``{alias: model class}``. The alias is the name the
model runs under, in the configuration and in ``/forecast``.

Only what a manifest publishes is loaded; loose files are never scanned. A
repository or a model that cannot be read is logged and left out, and the rest
still load — :attr:`ForecastLoader.failures` keeps the reasons, so a
configuration naming a missing model can say why it is missing.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from qte_forecast.parameters import ForecastParameter, parse_parameters
from qte_forecast.schedule import ForecastSchedule
from qte_shared.forecasts import ForecastLike, implements_forecast_contract
from qte_shared.logging_setup import get_logger
from qte_shared.plugin_import import import_plugin_file
from qte_shared.timeframes import normalize_timeframe

log = get_logger(__name__)

MANIFEST_FILENAME = "manifest.py"
MANIFEST_HOOK = "load_all"

#: An alias is typed in a chat and used in a Redis key, so it is one plain word.
_ALIAS = re.compile(r"[A-Za-z][A-Za-z0-9_]{0,47}")


@dataclass(frozen=True, slots=True)
class ForecastModel:
    """One published model with everything it declares already checked."""

    model_name: str
    model_class: ForecastLike
    source: Path
    timeframes: tuple[str, ...]
    default_timeframes: tuple[str, ...]
    #: As declared; the configuration is merged over it before it is parsed.
    schedule: Mapping[str, Any]
    parameters: tuple[ForecastParameter, ...]
    history_bars: int
    minimum_bars: int

    @classmethod
    def read(cls, model_name: str, model_class: ForecastLike, source: Path) -> ForecastModel:
        """Check one published class, raising ``ValueError`` on what it gets wrong."""
        if not _ALIAS.fullmatch(model_name):
            raise ValueError("an alias is one word of letters, digits and underscores")
        if not implements_forecast_contract(model_class):
            raise ValueError("a model needs a concrete forecast() and at least one timeframe")
        timeframes = _timeframes(model_class.timeframes)
        defaults = _timeframes(getattr(model_class, "default_timeframes", ())) or timeframes
        unsupported = [label for label in defaults if label not in timeframes]
        if unsupported:
            raise ValueError(f"default timeframe(s) {', '.join(unsupported)} are not supported")
        schedule = dict(getattr(model_class, "schedule", None) or {})
        ForecastSchedule.parse(schedule)
        history_bars = int(getattr(model_class, "history_bars", 1000))
        minimum_bars = int(getattr(model_class, "minimum_bars", 1))
        if not 1 <= minimum_bars <= history_bars:
            raise ValueError("minimum_bars must be between 1 and history_bars")
        return cls(
            model_name=model_name,
            model_class=model_class,
            source=source,
            timeframes=timeframes,
            default_timeframes=defaults,
            schedule=schedule,
            parameters=parse_parameters(getattr(model_class, "parameters", ())),
            history_bars=history_bars,
            minimum_bars=minimum_bars,
        )


@dataclass(slots=True)
class ForecastLoader:
    """Reads every manifest under *directory*."""

    directory: Path
    #: What could not be loaded, as ``<where>: <why>`` lines.
    failures: list[str] = field(default_factory=list)

    def discover(self) -> dict[str, ForecastModel]:
        """Every model that can be run, by alias."""
        self.failures = []
        models: dict[str, ForecastModel] = {}
        for manifest in self._manifests():
            for model in self._read_manifest(manifest):
                taken = next(
                    (
                        other
                        for other in models.values()
                        if other.model_name.casefold() == model.model_name.casefold()
                    ),
                    None,
                )
                if taken is not None:
                    self._fail(
                        f"{manifest} {model.model_name}", f"already published by {taken.source}"
                    )
                    continue
                models[model.model_name] = model
                log.info("Registered forecast model %s from %s", model.model_name, manifest)
        return models

    def _manifests(self) -> list[Path]:
        if not self.directory.is_dir():
            log.warning("Forecast directory %s does not exist — nothing loaded", self.directory)
            return []
        # ``_`` as well as ``.``: ``_boilerplate`` is a template, not a model.
        mounted = [
            child
            for child in sorted(self.directory.iterdir())
            if child.is_dir() and not child.name.startswith((".", "_"))
        ]
        return [
            folder / MANIFEST_FILENAME
            for folder in (self.directory, *mounted)
            if (folder / MANIFEST_FILENAME).is_file()
        ]

    def _read_manifest(self, manifest: Path) -> list[ForecastModel]:
        try:
            module = import_plugin_file(
                manifest, directory=self.directory, namespace="__forecasts__"
            )
            published = dict(getattr(module, MANIFEST_HOOK)())
        except Exception as error:  # noqa: BLE001 - one broken repository must not stop the others
            self._fail(str(manifest), f"{type(error).__name__}: {error}", traceback=True)
            return []
        models = []
        for alias, model_class in published.items():
            try:
                models.append(ForecastModel.read(str(alias), model_class, manifest))
            except Exception as error:  # noqa: BLE001 - nor one broken model its siblings
                self._fail(f"{manifest} {alias}", f"{type(error).__name__}: {error}")
        return models

    def _fail(self, where: str, reason: str, *, traceback: bool = False) -> None:
        self.failures.append(f"{where}: {reason}")
        log.error("Not loading a forecast model from %s: %s", where, reason, exc_info=traceback)


def _timeframes(declared: Any) -> tuple[str, ...]:
    if isinstance(declared, str):
        raise ValueError(f"timeframes must be a list, got the string {declared!r}")
    return tuple(dict.fromkeys(normalize_timeframe(label) for label in declared))


__all__ = ["MANIFEST_FILENAME", "MANIFEST_HOOK", "ForecastLoader", "ForecastModel"]
