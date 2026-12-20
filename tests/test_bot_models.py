"""Executable spec for ``/models``: the forecast mount, its stamps and the boxes.

The twin of ``test_bot_strategies``. Pinned here: which folders of
``__forecasts__/`` count as model repositories, what is read from each one's
``BUNDLE_VERSION.json`` and what happens when it is missing or broken, and the
shape of the message. The scan reads a directory and the presenters are pure
functions of what it returned, so none of this needs Telegram, Redis or a service.
"""

from __future__ import annotations

import json
from pathlib import Path

from qte_bot import presenters
from qte_bot.commands import COMMANDS, HELP
from qte_bot.mounts import (
    BUNDLE_VERSION_FILENAME,
    MountedForecastRepository,
    read_bundle_version,
    scan_mounted_forecasts,
)
from qte_shared.config import REPO_ROOT
from qte_shared.forecasts.mount_manifest import FORECAST_MOUNT_FILENAME, ForecastMountManifest

BUILD_STAMP = {
    "branch": "dev",
    "built_at": "2026-12-20T08:15:00Z",
    "commit": "a37cc17",
    "content": "0123456789abcdef",
    "dirty": False,
    "mode": "bytecode",
    "tree": "e5e209e41d1180cc98e1e5ce203b875651b7352b",
    "version": "20261220T081500Z-a37cc17-e5e209e4",
}

NAMESPACE = "prod.shadow.mt5"


def make_repository(
    mount_root: Path,
    repository_name: str,
    *,
    build_stamp: object = None,
    manifest: bool = True,
) -> Path:
    folder = mount_root / repository_name
    folder.mkdir(parents=True)
    if manifest:
        (folder / "manifest.py").write_text("def load_all():\n    return {}\n", encoding="utf-8")
    if build_stamp is not None:
        (folder / BUNDLE_VERSION_FILENAME).write_text(json.dumps(build_stamp), encoding="utf-8")
    return folder


def mounted(repository_name: str = "real-forecasts", **overrides) -> MountedForecastRepository:
    fields = {
        "name": repository_name,
        "models": {"FVG": True, "HEAD_AND_SHOULDERS": True},
        "recorded": True,
        "bundle": BUILD_STAMP,
    }
    return MountedForecastRepository(**{**fields, **overrides})


def text_of(listing) -> str:
    return "\n".join(listing.page_texts)


# ── The scan ──────────────────────────────────────────────────────────────


def test_every_mounted_repository_is_listed_by_name(tmp_path):
    make_repository(tmp_path, "zeta-forecasts")
    make_repository(tmp_path, "alpha-forecasts")
    repository_names = [repository.name for repository in scan_mounted_forecasts(tmp_path)]
    assert repository_names == ["alpha-forecasts", "zeta-forecasts"]


def test_templates_hidden_folders_and_loose_files_are_ignored(tmp_path):
    make_repository(tmp_path, "real-forecasts")
    make_repository(tmp_path, "_boilerplate", build_stamp=BUILD_STAMP)
    make_repository(tmp_path, ".hidden")
    make_repository(tmp_path, "__pycache__")
    make_repository(tmp_path, "no-manifest-here", manifest=False)
    (tmp_path / "loose_model.py").write_text("x = 1\n", encoding="utf-8")
    assert [repository.name for repository in scan_mounted_forecasts(tmp_path)] == [
        "real-forecasts"
    ]


def test_a_missing_directory_lists_nothing(tmp_path):
    assert scan_mounted_forecasts(tmp_path / "absent") == []


def test_models_come_from_the_mount_record_with_their_audit_verdict(tmp_path):
    make_repository(tmp_path, "real-forecasts")
    ForecastMountManifest().with_repository(
        "real-forecasts", {"FVG": True, "OLD_ONE": False}
    ).write(tmp_path)
    [repository] = scan_mounted_forecasts(tmp_path)
    assert repository.recorded
    assert repository.models == {"FVG": True, "OLD_ONE": False}


def test_a_manifest_marked_broken_is_not_a_model(tmp_path):
    make_repository(tmp_path, "real-forecasts")
    ForecastMountManifest().with_repository("real-forecasts", {"manifest.py": False}).write(
        tmp_path
    )
    [repository] = scan_mounted_forecasts(tmp_path)
    assert repository.manifest_failed
    assert repository.published == {}


def test_a_repository_the_record_never_saw_is_still_listed_and_says_so(tmp_path):
    make_repository(tmp_path, "fresh-clone")
    ForecastMountManifest().with_repository("other", {"FVG": True}).write(tmp_path)
    [repository] = scan_mounted_forecasts(tmp_path)
    assert not repository.recorded and repository.models == {}


def test_a_record_that_will_not_parse_does_not_hide_the_repositories(tmp_path):
    make_repository(tmp_path, "real-forecasts")
    (tmp_path / FORECAST_MOUNT_FILENAME).write_text("[forecasts\n", encoding="utf-8")
    [repository] = scan_mounted_forecasts(tmp_path)
    assert repository.name == "real-forecasts" and not repository.recorded


def test_the_strategy_record_is_not_mistaken_for_the_forecast_one(tmp_path):
    make_repository(tmp_path, "real-forecasts")
    (tmp_path / "strategies.toml").write_text("[strategies.real-forecasts]\nFVG = true\n")
    [repository] = scan_mounted_forecasts(tmp_path)
    assert not repository.recorded and repository.models == {}


def test_the_stamp_is_read_from_the_root_of_the_repository(tmp_path):
    make_repository(tmp_path, "real-forecasts", build_stamp=BUILD_STAMP)
    [repository] = scan_mounted_forecasts(tmp_path)
    assert repository.bundle == BUILD_STAMP and repository.bundle_problem is None


def test_a_repository_without_a_stamp_is_listed_with_nothing_to_show(tmp_path):
    make_repository(tmp_path, "real-forecasts")
    [repository] = scan_mounted_forecasts(tmp_path)
    assert repository.bundle is None and repository.bundle_problem is None


def test_the_committed_example_repository_carries_the_example_stamp():
    build_stamp, problem = read_bundle_version(
        REPO_ROOT / "examples" / "__forecasts__" / "inside_bar"
    )
    assert problem is None
    assert build_stamp is not None and set(build_stamp) == set(BUILD_STAMP)


def test_a_stamp_that_is_not_json_is_a_problem_not_a_crash(tmp_path):
    folder = make_repository(tmp_path, "real-forecasts")
    (folder / BUNDLE_VERSION_FILENAME).write_text('{"version": ', encoding="utf-8")
    [repository] = scan_mounted_forecasts(tmp_path)
    assert repository.bundle is None and repository.bundle_problem


# ── The boxes ─────────────────────────────────────────────────────────────


def test_a_box_shows_the_build_and_what_the_repository_publishes():
    [box_text] = presenters.forecast_bundles([mounted()], NAMESPACE).page_texts
    assert "Forecast models" in box_text and NAMESPACE in box_text
    assert "[📦 real-forecasts]" in box_text
    assert "20261220T081500Z-a37cc17-e5e209e4" in box_text
    assert presenters.moment(BUILD_STAMP["built_at"], full=True) in box_text
    assert "Branch: dev | Commit: a37cc17" in box_text
    assert "Mode: bytecode | Dirty: no" in box_text
    assert "Models (2):" in box_text
    assert "FVG" in box_text and "HEAD_AND_SHOULDERS" in box_text


def test_each_repository_is_its_own_box():
    box_text = text_of(
        presenters.forecast_bundles([mounted("one-repo"), mounted("two-repo")], NAMESPACE)
    )
    assert box_text.count("<pre>") == box_text.count("</pre>") == 2
    assert (
        box_text.index("[📦 one-repo]") < box_text.index("</pre>") < box_text.index("[📦 two-repo]")
    )


def test_a_repository_without_a_stamp_leaves_the_version_blank_and_still_lists_models():
    [box_text] = presenters.forecast_bundles([mounted(bundle=None)], NAMESPACE).page_texts
    assert "Version: — (no BUNDLE_VERSION.json)" in box_text
    assert "FVG" in box_text


def test_a_broken_stamp_is_flagged_in_its_box():
    broken = mounted(bundle=None, bundle_problem="Expecting value: line 1 column 1 (char 0)")
    [box_text] = presenters.forecast_bundles([broken], NAMESPACE).page_texts
    assert "⚠️ BUNDLE_VERSION.json unreadable" in box_text


def test_a_model_that_failed_its_audit_is_marked():
    failing = mounted(models={"GOOD_ONE": True, "BAD_ONE": False})
    [box_text] = presenters.forecast_bundles([failing], NAMESPACE).page_texts
    assert "🟢 GOOD_ONE" in box_text
    assert "🔴 BAD_ONE (failed audit)" in box_text


def test_a_repository_the_record_never_saw_points_at_the_mount_step():
    [box_text] = presenters.forecast_bundles(
        [mounted(models={}, recorded=False)], NAMESPACE
    ).page_texts
    assert "not in forecasts.toml" in box_text and "make forecast-mount" in box_text


def test_a_repository_whose_manifest_would_not_import_is_not_called_empty():
    broken = mounted(models={"manifest.py": False})
    [box_text] = presenters.forecast_bundles([broken], NAMESPACE).page_texts
    assert "🔴 manifest.py would not import" in box_text
    assert "make forecast-mount" in box_text
    assert "none published" not in box_text and "Models (" not in box_text


def test_a_repository_that_publishes_nothing_says_so():
    [box_text] = presenters.forecast_bundles([mounted(models={})], NAMESPACE).page_texts
    assert "Models: none published" in box_text


def test_values_from_disk_cannot_inject_markup():
    hostile = mounted(
        name="evil<b>repo",
        models={"A&B<i>": True},
        bundle={**BUILD_STAMP, "branch": "<script>", "version": "v&1"},
    )
    [box_text] = presenters.forecast_bundles([hostile], NAMESPACE).page_texts
    assert "evil&lt;b&gt;repo" in box_text and "A&amp;B&lt;i&gt;" in box_text
    assert "&lt;script&gt;" in box_text and "v&amp;1" in box_text
    assert "<script>" not in box_text and "<i>" not in box_text and "<b>repo" not in box_text


def test_a_large_mount_is_split_into_pages_that_each_fit_and_balance():
    repositories = [mounted(f"repository-{repository_index:02d}") for repository_index in range(30)]
    page_texts = presenters.forecast_bundles(repositories, NAMESPACE).page_texts
    assert len(page_texts) > 1
    for page_text in page_texts:
        assert page_text.count("<pre>") == page_text.count("</pre>")
        assert NAMESPACE in page_text and "read from disk" in page_text


def test_an_empty_mount_says_how_to_fill_it():
    [box_text] = presenters.forecast_bundles([], NAMESPACE).page_texts
    assert "No model repository is mounted" in box_text and "make forecast-mount" in box_text


def test_the_footer_counts_repositories_in_the_singular():
    [box_text] = presenters.forecast_bundles([mounted()], NAMESPACE).page_texts
    assert "1 repository ·" in box_text


# ── The menu ──────────────────────────────────────────────────────────────


def test_the_command_is_in_the_menu_and_in_the_help():
    assert "models" in {command.command for command in COMMANDS}
    assert "/models" in HELP
