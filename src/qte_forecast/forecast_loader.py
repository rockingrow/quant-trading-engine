"""Finding the forecast models mounted in ``__forecasts__/``.

The same layout as ``__strategies__/``, with less of it: a private repository is
cloned into its own folder, and a ``manifest.py`` at that folder's root exposes
``load_all()``, returning ``{alias: model class}``. The alias is the name the
model runs under, in the configuration and in ``/forecast``.

Only what a manifest publishes is loaded; loose files are never scanned. A
repository or a model that cannot be read is logged and left out, and the rest
still load — :attr:`ForecastLoader.failures` keeps the reasons, so a
configuration naming a missing model can say why it is missing.

``make forecast-mount`` audits each repository it mounts and records one verdict
per model in ``__forecasts__/forecasts.toml``. The loader honours that record the
way the strategy loader honours its own: a model that failed is left out, and a
repository with nothing left that passed is not imported at all.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from qte_forecast.parameters import ForecastParameter, parse_parameters
from qte_forecast.schedule import ScheduleSet, schedule_tables
from qte_shared.forecasts import ForecastLike, implements_forecast_contract
from qte_shared.forecasts.mount_manifest import (
    FORECAST_MANIFEST_FILENAME,
    FORECAST_MANIFEST_HOOK,
    ForecastMountManifest,
)
from qte_shared.logging_setup import get_logger
from qte_shared.plugin_import import import_plugin_file
from qte_shared.timeframes import normalize_timeframe

log = get_logger(__name__)

MANIFEST_FILENAME = FORECAST_MANIFEST_FILENAME
MANIFEST_HOOK = FORECAST_MANIFEST_HOOK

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
    schedules: tuple[Mapping[str, Any], ...]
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
        schedules = schedule_tables(getattr(model_class, "schedule", None))
        schedule_set = ScheduleSet.parse(schedules)
        stray = [label for label in schedule_set.by_timeframe if label not in timeframes]
        if stray:
            raise ValueError(f"scheduled timeframe(s) {', '.join(stray)} are not supported")
        schedule_set.over(defaults)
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
            schedules=schedules,
            parameters=parse_parameters(getattr(model_class, "parameters", ())),
            history_bars=history_bars,
            minimum_bars=minimum_bars,
        )


@dataclass(slots=True)
class ForecastLoader:
    """Reads every manifest under *directory*, or the one repository *repository* names."""

    directory: Path
    #: Read only ``<directory>/<repository>``. The mount-time audit asks one
    #: repository at a time, so a sibling that will not import cannot fail it.
    repository: str | None = None
    #: Leave out what the mount record says failed its audit. The audit itself
    #: turns this off: it is what writes the record, and must judge everything.
    honor_mount_record: bool = True
    #: What could not be loaded, as ``<where>: <why>`` lines.
    failures: list[str] = field(default_factory=list)
    #: Published and refused, alias to why: a model that is not one the service
    #: can run. A repository that would not import has no aliases to name.
    rejected: dict[str, str] = field(default_factory=dict)
    #: Left out because the mount record says it failed its audit, as
    #: ``<where>: <why>`` lines. Not a failure: the deploy already said so.
    skipped: list[str] = field(default_factory=list)
    #: Manifests that would not import, or whose ``load_all()`` raised. The audit
    #: records that as a verdict of its own: no alias exists to key it on.
    unimportable: list[Path] = field(default_factory=list)

    def discover(self) -> dict[str, ForecastModel]:
        """Every model that can be run, by alias."""
        self.failures = []
        self.rejected = {}
        self.skipped = []
        self.unimportable = []
        record = self._mount_record()
        models: dict[str, ForecastModel] = {}
        for manifest in self._manifests():
            published = record.repositories.get(manifest.parent.name, {})
            if manifest.parent.name in record.disabled_repositories:
                self._skip(
                    str(manifest),
                    "its manifest.py would not import when the repository was mounted"
                    if manifest.parent.name in record.unimportable_repositories
                    else "every model in it failed its audit",
                )
                continue
            for model in self._read_manifest(manifest, published):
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
                        f"{manifest} {model.model_name}",
                        f"already published by {taken.source}",
                        model_alias=model.model_name,
                    )
                    continue
                models[model.model_name] = model
                log.info("Registered forecast model %s from %s", model.model_name, manifest)
        return models

    def _mount_record(self) -> ForecastMountManifest:
        """What ``make forecast-mount`` recorded, or nothing when it cannot be read.

        A missing record leaves every model on: the file is generated, and a
        directory that was never mounted has no verdicts to honour. One that is
        there but will not parse is logged and treated the same way, because a
        generated file that lost a bracket must not trade an outage for the
        risk it was written to remove — ``make forecast-mount`` regenerates it.
        """
        if not self.honor_mount_record:
            return ForecastMountManifest()
        try:
            return ForecastMountManifest.load(self.directory)
        except (OSError, ValueError) as failure:
            log.error(
                "Could not read %s (%s) — loading every mounted model. Re-run "
                "`make forecast-mount` to regenerate it.",
                ForecastMountManifest.path_in(self.directory),
                failure,
            )
            return ForecastMountManifest()

    def _manifests(self) -> list[Path]:
        if not self.directory.is_dir():
            log.warning("Forecast directory %s does not exist — nothing loaded", self.directory)
            return []
        if self.repository is not None:
            folder = self.directory / self.repository
            return [folder / MANIFEST_FILENAME] if (folder / MANIFEST_FILENAME).is_file() else []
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

    def _read_manifest(self, manifest: Path, verdicts: dict[str, bool]) -> list[ForecastModel]:
        try:
            module = import_plugin_file(
                manifest, directory=self.directory, namespace="__forecasts__"
            )
            published = dict(getattr(module, MANIFEST_HOOK)())
        except Exception as error:  # noqa: BLE001 - one broken repository must not stop the others
            self.unimportable.append(manifest)
            self._fail(str(manifest), f"{type(error).__name__}: {error}", traceback=True)
            return []
        models = []
        for alias, model_class in published.items():
            if verdicts.get(str(alias)) is False:
                self._skip(
                    f"{manifest} {alias}", "it failed its audit when the repository was mounted"
                )
                continue
            try:
                models.append(ForecastModel.read(str(alias), model_class, manifest))
            except Exception as error:  # noqa: BLE001 - nor one broken model its siblings
                self._fail(
                    f"{manifest} {alias}",
                    f"{type(error).__name__}: {error}",
                    model_alias=str(alias),
                )
        return models

    def _fail(
        self,
        location: str,
        reason: str,
        *,
        traceback: bool = False,
        model_alias: str | None = None,
    ) -> None:
        self.failures.append(f"{location}: {reason}")
        if model_alias is not None:
            self.rejected[model_alias] = reason
        log.error("Not loading a forecast model from %s: %s", location, reason, exc_info=traceback)

    def _skip(self, location: str, reason: str) -> None:
        self.skipped.append(f"{location}: {reason}")
        log.warning(
            "Leaving out a forecast model from %s: %s (make forecast-mount)", location, reason
        )


def _timeframes(declared: Any) -> tuple[str, ...]:
    if isinstance(declared, str):
        raise ValueError(f"timeframes must be a list, got the string {declared!r}")
    return tuple(dict.fromkeys(normalize_timeframe(label) for label in declared))


__all__ = ["MANIFEST_FILENAME", "MANIFEST_HOOK", "ForecastLoader", "ForecastModel"]
