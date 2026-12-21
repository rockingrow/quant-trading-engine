"""Record what a mounted model repository publishes, and how it fared.

    python -m qte_forecast.mount --record my-forecasts   # audit that repo, write its verdicts
    python -m qte_forecast.mount --audit my-forecasts    # audit it, print true or false only
    python -m qte_forecast.mount --passing               # repos with a model still worth freezing
    python -m qte_forecast.mount --show                  # the whole record, for a human
    python -m qte_forecast.mount --ensure                # write the record if there is none

The forecast counterpart of ``qte-strategy-mount``. ``make forecast-mount``
installs a repository's dependencies and then calls ``--record`` on it; what
comes back is one verdict per published model, in ``__forecasts__/forecasts.toml``
— see :mod:`qte_shared.forecasts.mount_manifest` for the file and who reads it.

``python -m`` and not a console script on purpose: the Makefile runs it with
``uv run --no-sync`` against an environment that was installed before this module
existed on the host, and a console script appears only when the project is
installed again.

One repository at a time, replacing only its own table, because
``make forecast-mount FORECAST=<name>`` has to refresh that repo without
re-auditing — or discarding — everything mounted beside it.
"""

from __future__ import annotations

import argparse
import contextlib
import sys
from pathlib import Path

from qte_forecast.audit import RepositoryAudit, audit_repository
from qte_forecast.settings import forecast_settings
from qte_shared.forecasts.mount_manifest import FORECAST_MANIFEST_FILENAME, ForecastMountManifest
from qte_shared.logging_setup import configure_logging, get_logger

log = get_logger(__name__)


def record_repository(
    directory: Path, repository: str
) -> tuple[ForecastMountManifest, RepositoryAudit]:
    """Audit one mounted repository and write its verdicts into the record."""
    audit_result = audit_repository(directory, repository)
    manifest = _existing_or_fresh(directory).with_repository(repository, audit_result.verdicts)
    record_path = manifest.write(directory)

    passed = sorted(
        model_alias for model_alias, verdict in audit_result.verdicts.items() if verdict
    )
    failed = sorted(
        model_alias for model_alias, verdict in audit_result.verdicts.items() if not verdict
    )
    log.info(
        "Recorded %s in %s: %s passing (%s), %s failing (%s)",
        repository,
        record_path,
        len(passed),
        ", ".join(passed) or "none",
        len(failed),
        ", ".join(failed) or "none",
    )
    return manifest, audit_result


def _existing_or_fresh(directory: Path) -> ForecastMountManifest:
    """The record on disk, or an empty one when it cannot be built on.

    Recording is the step that *regenerates* the file, so one it cannot parse
    must not be able to block its own replacement.
    """
    try:
        return ForecastMountManifest.load(directory)
    except (OSError, ValueError) as failure:
        log.warning(
            "Starting the forecast mount record over (%s). Run `make forecast-mount` with no "
            "FORECAST to record every mounted repository again.",
            failure,
        )
        return ForecastMountManifest()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m qte_forecast.mount", description=__doc__)
    parser.add_argument(
        "--dir",
        type=Path,
        default=None,
        help="Forecasts directory; defaults to QTE_FORECAST__FORECASTS_DIR",
    )
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument(
        "--record",
        metavar="REPOSITORY",
        help="Audit that mounted repository and write its per-model verdicts",
    )
    action.add_argument(
        "--audit",
        metavar="REPOSITORY",
        help="Audit that mounted repository and print true or false; the record is untouched",
    )
    action.add_argument(
        "--passing",
        action="store_true",
        help="Print the repositories with at least one passing model, one per line",
    )
    action.add_argument("--show", action="store_true", help="Print what the record currently holds")
    action.add_argument(
        "--ensure",
        action="store_true",
        help="Write the record if it does not exist, so a directory with no repos has one",
    )
    return parser


def main(arguments: list[str] | None = None) -> int:
    options = build_parser().parse_args(arguments)
    # Auditing imports the plugins, and a plugin that logs on import should not
    # be the thing that decides this process's logging config.
    configure_logging()
    with contextlib.suppress(AttributeError, ValueError):
        # ``newline`` as well as the encoding: --passing is read by a shell loop
        # in the Makefile, and on Windows the CRLF print() would emit would
        # become part of each repository name.
        sys.stdout.reconfigure(encoding="utf-8", errors="replace", newline="\n")

    directory = Path(options.dir or forecast_settings.forecasts_dir)

    if options.ensure:
        # `forecast-requirements` refuses to run without this file, so a
        # directory holding no repository at all still has to end the mount step
        # with one. It says "nothing is mounted", which is a different claim
        # from its absence: that one says "nobody has looked".
        record_path = _existing_or_fresh(directory).write(directory)
        print(f"Forecast mount record ready - {record_path}")
        return 0

    if options.audit:
        # stdout carries the verdict alone, so a caller can read it; the detail
        # goes to stderr.
        try:
            audit_result = audit_repository(directory, options.audit)
        except FileNotFoundError as failure:
            print(failure, file=sys.stderr)
            print("false")
            return 0
        print(audit_result.describe(), file=sys.stderr)
        print("true" if audit_result.passed else "false")
        return 0

    try:
        if options.record:
            _, audit_result = record_repository(directory, options.record)
            print(audit_result.describe())
            return 0
        manifest = ForecastMountManifest.load(directory)
    except (FileNotFoundError, OSError, ValueError) as failure:
        print(failure, file=sys.stderr)
        return 1

    if options.passing:
        for repository in manifest.passing_repositories:
            print(repository)
        return 0

    print(_describe(manifest, directory))
    return 0


def _describe(manifest: ForecastMountManifest, directory: Path) -> str:
    """The record as a human reads it, deliberately ASCII for a Windows console."""
    report_lines = [f"Forecast mount record - {ForecastMountManifest.path_in(directory)}"]
    if not manifest.repositories:
        report_lines.append("")
        report_lines.append("  Nothing mounted. Run `make forecast-mount`.")
        return "\n".join(report_lines)

    for repository in sorted(manifest.repositories):
        published = manifest.repositories[repository]
        report_lines.append("")
        report_lines.append(f"  {repository}")
        if not published:
            report_lines.append("         publishes no model")
            continue
        for model_alias in sorted(published):
            status = "ok" if published[model_alias] else "FAIL"
            note = " (would not import)" if model_alias == FORECAST_MANIFEST_FILENAME else ""
            report_lines.append(f"    [{status:>4}] {model_alias}{note}")

    # The unimportable mark is a verdict on a file, not a model: it is not counted.
    counts = {
        model_alias: passed
        for model_alias, passed in manifest.verdicts.items()
        if model_alias != FORECAST_MANIFEST_FILENAME
    }
    report_lines.append("")
    report_lines.append(
        f"{len(counts)} models in {len(manifest.repositories)} repo(s), "
        f"{sum(counts.values())} passing audit"
    )
    return "\n".join(report_lines)


def run() -> None:
    sys.exit(main())


if __name__ == "__main__":
    run()
