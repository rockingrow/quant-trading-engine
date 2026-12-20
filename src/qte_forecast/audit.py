"""Is a mounted model repository fit to run? One verdict per model it publishes.

The forecast counterpart of :mod:`qte_strategy_audit`, with the same job and a
smaller contract. ``make forecast-mount`` installs a repository's dependencies
and then asks this module about it, *after* the install: the commonest failure
is a missing third-party import, which is exactly what installing fixes.

A model passes when it is published by a manifest that imports, satisfies the
contract (:meth:`ForecastModel.read`: an alias that fits a chat command and a
Redis key, a concrete ``forecast()``, supported timeframes, a schedule and
parameters that parse, a window that makes sense) and can be built with its own
default parameters, which is how the service builds it for every run. A model
with a parameter that has no default is not built: the operator supplies it in
``config/forecast.toml``, so the contract check is all that can be judged. What a
deployment *configures* — ``config/forecast.toml``, the feed — is not judged
here, because a model that no symbol is configured for yet is unmounted, not
unfit; ``make forecast-check`` answers that.

A manifest that will not import publishes no alias to key a verdict on, so it is
recorded as ``manifest.py = false``: the repository is broken, not empty.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from qte_forecast.forecast_loader import MANIFEST_FILENAME, MANIFEST_HOOK, ForecastLoader
from qte_forecast.parameters import resolve_parameters
from qte_shared.logging_setup import get_logger

log = get_logger(__name__)


@dataclass(frozen=True, slots=True)
class RepositoryAudit:
    """What the audit found in one mounted repository."""

    repository: str
    #: Model alias to whether it passed.
    verdicts: dict[str, bool]
    #: Every reason something did not load, as ``<where>: <why>`` lines.
    problems: tuple[str, ...] = ()

    @property
    def passed(self) -> bool:
        """Something is published, all of it passes, and nothing failed to load."""
        return bool(self.verdicts) and all(self.verdicts.values()) and not self.problems

    def describe(self) -> str:
        """The result as a human reads it, ASCII for a Windows console."""
        report_lines = [f"Forecast audit - {self.repository}"]
        for model_alias in sorted(self.verdicts):
            status = "ok" if self.verdicts[model_alias] else "FAIL"
            report_lines.append(f"  [{status:>4}] {model_alias}")
        if not self.verdicts:
            report_lines.append("  publishes no model")
        report_lines.extend(f"  - {problem}" for problem in self.problems)
        return "\n".join(report_lines)


def audit_repository(directory: Path, repository: str) -> RepositoryAudit:
    """Audit ``<directory>/<repository>`` on its own.

    One repository at a time, never the whole directory: a sibling that will not
    import is not this one's problem, and mounting one must not be able to flip
    another's verdict. The record is not consulted either, since the audit is
    what writes it.
    """
    repository_root = directory / repository
    if not repository_root.is_dir():
        raise FileNotFoundError(f"No mounted forecast repository at {repository_root}")
    manifest = repository_root / MANIFEST_FILENAME
    if not manifest.is_file():
        return RepositoryAudit(
            repository,
            {},
            (
                f"{repository_root}: no {MANIFEST_FILENAME}; "
                f"a repository publishes its models from {MANIFEST_HOOK}()",
            ),
        )

    loader = ForecastLoader(directory, repository=repository, honor_mount_record=False)
    models = loader.discover()
    verdicts = dict.fromkeys(loader.rejected, False)
    if loader.unimportable:
        # Nothing was published, so there is no alias to fail. Without a verdict
        # the record would say "publishes nothing", and the service would import
        # the same broken manifest again on every start.
        verdicts[MANIFEST_FILENAME] = False
    problems = list(loader.failures)
    for model_alias, forecast_model in models.items():
        if any(parameter.default is None for parameter in forecast_model.parameters):
            # A parameter without a default is the operator's to set in
            # config/forecast.toml; there is nothing honest to build it with here.
            verdicts[model_alias] = True
            continue
        try:
            forecast_model.model_class(resolve_parameters(forecast_model.parameters, {}))
        except Exception as failure:  # noqa: BLE001 - a private model's constructor may raise anything
            verdicts[model_alias] = False
            problems.append(
                f"{manifest} {model_alias}: cannot be built with its default parameters "
                f"({type(failure).__name__}: {failure})"
            )
        else:
            verdicts[model_alias] = True
    if not verdicts and not problems:
        problems.append(f"{manifest}: {MANIFEST_HOOK}() publishes no model")
    return RepositoryAudit(repository, verdicts, tuple(problems))


__all__ = ["RepositoryAudit", "audit_repository"]
