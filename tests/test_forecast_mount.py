"""The forecast mount: what `make forecast-mount` audits, records, and who reads it back.

The record is the strategy mount's, so what is pinned here is the forecast side of
it: the file and its header, the audit's verdicts, the loader leaving out what
failed, and the CLI the Makefile drives.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

from qte_forecast import main as forecast_main
from qte_forecast import mount
from qte_forecast.audit import audit_repository
from qte_forecast.forecast_loader import ForecastLoader
from qte_forecast.forecast_plan import load_forecast_plan
from qte_forecast.service import load_planned_models
from qte_forecast.settings import ForecastSettings
from qte_shared.config import REPO_ROOT
from qte_shared.forecasts.mount_manifest import (
    FORECAST_MOUNT_FILENAME,
    ForecastMountManifest,
    ForecastMountSettings,
)
from qte_shared.market_data_plan import SymbolFeed
from qte_shared.strategies.mount_manifest import MountManifest

FED_SYMBOLS = [SymbolFeed(symbol="XAUUSD", market="fx", timeframes=("H1",))]

MODEL_SOURCE = """
class Model:
    timeframes = ("H1",)
    parameters = ({"name": "lookback", "type": "int", "default": 5},)
    def __init__(self, params): self.params = params
    def forecast(self, candles, context): return None
"""

PUBLISHING = MODEL_SOURCE + "\ndef load_all():\n    return {published}\n"


def mount_repository(directory: Path, repository: str, content: str) -> Path:
    folder = directory / repository
    folder.mkdir()
    (folder / "manifest.py").write_text(content, encoding="utf-8")
    return folder


def publishing(published: str) -> str:
    return PUBLISHING.replace("{published}", published)


# ── The record ────────────────────────────────────────────────────────────


def test_the_record_is_its_own_file_and_table(tmp_path):
    record = ForecastMountManifest().with_repository("my-forecasts", {"FVG": True, "OLD": False})
    record_path = record.write(tmp_path)
    assert record_path.name == FORECAST_MOUNT_FILENAME == "forecasts.toml"
    record_text = record_path.read_text(encoding="utf-8")
    assert "[forecasts.my-forecasts]" in record_text
    assert "make forecast-mount" in record_text and "strategy" not in record_text.lower()
    loaded = ForecastMountManifest.load(tmp_path)
    assert isinstance(loaded, ForecastMountManifest)
    assert loaded.repositories == {"my-forecasts": {"FVG": True, "OLD": False}}
    assert loaded.disabled_strategies == {"OLD"}
    assert loaded.passing_repositories == ("my-forecasts",)


def test_a_record_of_one_kind_is_never_read_as_the_other(tmp_path):
    ForecastMountManifest().with_repository("shared-name", {"FVG": False}).write(tmp_path)
    assert MountManifest.load(tmp_path).repositories == {}
    assert not (tmp_path / "strategies.toml").exists()


def test_a_record_in_the_flat_shape_names_the_forecast_command(tmp_path):
    (tmp_path / FORECAST_MOUNT_FILENAME).write_text("[forecasts]\nmy-forecasts = true\n")
    with pytest.raises(ValueError, match="make forecast-mount"):
        ForecastMountManifest.load(tmp_path)


def test_replacing_one_repository_keeps_the_others(tmp_path):
    record = ForecastMountManifest().with_repository("first", {"A": True})
    record = record.with_repository("second", {"B": False}).with_repository("first", {"C": True})
    assert isinstance(record, ForecastMountManifest)
    assert record.repositories == {"first": {"C": True}, "second": {"B": False}}


def test_the_mount_directory_is_one_setting_shared_with_the_bot(monkeypatch, tmp_path):
    monkeypatch.setenv("QTE_FORECAST__FORECASTS_DIR", str(tmp_path))
    assert ForecastMountSettings().forecasts_dir == tmp_path
    assert ForecastSettings().forecasts_dir == tmp_path
    assert issubclass(ForecastSettings, ForecastMountSettings)


# ── The audit ─────────────────────────────────────────────────────────────


def test_a_repository_that_publishes_sound_models_passes(tmp_path):
    mount_repository(tmp_path, "good", publishing("{'FVG': Model, 'GAPS': Model}"))
    audit_result = audit_repository(tmp_path, "good")
    assert audit_result.verdicts == {"FVG": True, "GAPS": True}
    assert audit_result.problems == () and audit_result.passed


def test_the_example_repository_passes_its_audit():
    audit_result = audit_repository(REPO_ROOT / "examples" / "__forecasts__", "inside_bar")
    assert audit_result.verdicts == {"QTE_EXAMPLE_INSIDE_BAR": True} and audit_result.passed


def test_a_model_that_breaks_the_contract_fails_alone(tmp_path):
    mount_repository(tmp_path, "mixed", publishing("{'GOOD': Model, 'BAD': object}"))
    audit_result = audit_repository(tmp_path, "mixed")
    assert audit_result.verdicts == {"BAD": False, "GOOD": True}
    assert not audit_result.passed
    assert any("BAD" in problem for problem in audit_result.problems)


def test_a_model_that_cannot_be_built_with_its_defaults_fails(tmp_path):
    unbuildable = MODEL_SOURCE.replace(
        "def __init__(self, params): self.params = params",
        "def __init__(self, params): raise RuntimeError('needs a trained file')",
    )
    mount_repository(
        tmp_path, "unbuildable", unbuildable + "\ndef load_all():\n    return {'M': Model}\n"
    )
    audit_result = audit_repository(tmp_path, "unbuildable")
    assert audit_result.verdicts == {"M": False}
    assert "needs a trained file" in audit_result.problems[0]
    assert "default parameters" in audit_result.problems[0]


def test_a_model_with_a_parameter_the_operator_sets_still_passes(tmp_path):
    # No default means config/forecast.toml supplies it, which the service
    # accepts; building the model with nothing would flag every such model.
    required = MODEL_SOURCE.replace('"default": 5', '"default": None').replace(
        '{"name": "lookback", "type": "int", "default": None}',
        '{"name": "lookback", "type": "int"}',
    )
    mount_repository(
        tmp_path, "required", required + "\ndef load_all():\n    return {'M': Model}\n"
    )
    audit_result = audit_repository(tmp_path, "required")
    assert audit_result.verdicts == {"M": True}
    assert audit_result.problems == () and audit_result.passed


def test_a_manifest_that_does_not_import_is_recorded_as_broken_and_says_why(tmp_path):
    mount_repository(tmp_path, "broken", "import a_dependency_nobody_installed\n")
    audit_result = audit_repository(tmp_path, "broken")
    # A verdict of its own: with no alias to key on, an empty table would read as
    # a repository that publishes nothing.
    assert audit_result.verdicts == {"manifest.py": False} and not audit_result.passed
    assert "a_dependency_nobody_installed" in audit_result.problems[0]
    assert not any(module_name.startswith("__forecasts__.broken") for module_name in sys.modules)


def test_a_load_all_that_raises_is_as_broken_as_a_manifest_that_does_not_import(tmp_path):
    mount_repository(tmp_path, "raising", "def load_all():\n    raise RuntimeError('no weights')\n")
    audit_result = audit_repository(tmp_path, "raising")
    assert audit_result.verdicts == {"manifest.py": False}
    assert "no weights" in audit_result.problems[0]


def test_a_broken_manifest_does_not_hide_the_models_a_sibling_publishes(tmp_path):
    mount_repository(tmp_path, "broken", "import a_dependency_nobody_installed\n")
    mount_repository(tmp_path, "good", publishing("{'FVG': Model}"))
    assert audit_repository(tmp_path, "good").verdicts == {"FVG": True}


def test_a_folder_without_a_manifest_does_not_pass(tmp_path):
    (tmp_path / "bare").mkdir()
    audit_result = audit_repository(tmp_path, "bare")
    assert audit_result.verdicts == {} and not audit_result.passed
    assert "manifest.py" in audit_result.problems[0]


def test_a_repository_that_publishes_no_model_does_not_pass(tmp_path):
    mount_repository(tmp_path, "empty", publishing("{}"))
    audit_result = audit_repository(tmp_path, "empty")
    assert audit_result.verdicts == {} and not audit_result.passed
    assert "publishes no model" in audit_result.problems[0]


def test_one_repository_is_audited_without_its_neighbours(tmp_path):
    mount_repository(tmp_path, "good", publishing("{'FVG': Model}"))
    mount_repository(tmp_path, "broken", "raise RuntimeError('neighbour')\n")
    assert audit_repository(tmp_path, "good").passed


def test_an_unknown_repository_is_an_error_not_a_verdict(tmp_path):
    with pytest.raises(FileNotFoundError, match="absent"):
        audit_repository(tmp_path, "absent")


def test_the_audit_ignores_what_the_record_already_says(tmp_path):
    """A model recorded as failing must be judged again, or it could never recover."""
    mount_repository(tmp_path, "fixed", publishing("{'FVG': Model}"))
    ForecastMountManifest().with_repository("fixed", {"FVG": False}).write(tmp_path)
    assert audit_repository(tmp_path, "fixed").verdicts == {"FVG": True}


# ── The loader honours the record ─────────────────────────────────────────


def test_a_model_the_record_marks_failed_is_not_loaded(tmp_path):
    mount_repository(tmp_path, "mixed", publishing("{'GOOD': Model, 'BAD': Model}"))
    ForecastMountManifest().with_repository("mixed", {"GOOD": True, "BAD": False}).write(tmp_path)
    loader = ForecastLoader(tmp_path)
    assert set(loader.discover()) == {"GOOD"}
    assert loader.failures == []
    assert len(loader.skipped) == 1 and "BAD" in loader.skipped[0]


def test_a_repository_with_nothing_passing_is_not_even_imported(tmp_path):
    mount_repository(tmp_path, "dead", "raise RuntimeError('must not be imported')\n")
    ForecastMountManifest().with_repository("dead", {"ONLY": False}).write(tmp_path)
    loader = ForecastLoader(tmp_path)
    assert loader.discover() == {}
    assert loader.failures == []
    assert "every model in it failed its audit" in loader.skipped[0]


def test_a_manifest_the_record_marks_broken_is_not_imported_again(tmp_path):
    mount_repository(tmp_path, "broken", "raise RuntimeError('must not be imported')\n")
    record = ForecastMountManifest().with_repository("broken", {"manifest.py": False})
    record.write(tmp_path)
    assert record.unimportable_repositories == {"broken"}
    assert record.passing_repositories == ()
    loader = ForecastLoader(tmp_path)
    assert loader.discover() == {}
    assert loader.failures == []
    assert "would not import" in loader.skipped[0]
    assert "every model" not in loader.skipped[0]


def test_a_repository_the_record_never_saw_loads_as_before(tmp_path):
    mount_repository(tmp_path, "fresh", publishing("{'FVG': Model}"))
    ForecastMountManifest().with_repository("other", {"FVG": False}).write(tmp_path)
    assert set(ForecastLoader(tmp_path).discover()) == {"FVG"}


def test_without_a_record_every_model_loads(tmp_path):
    mount_repository(tmp_path, "any", publishing("{'FVG': Model}"))
    assert set(ForecastLoader(tmp_path).discover()) == {"FVG"}


def test_a_record_that_will_not_parse_is_logged_and_everything_loads(tmp_path, caplog):
    mount_repository(tmp_path, "any", publishing("{'FVG': Model}"))
    (tmp_path / FORECAST_MOUNT_FILENAME).write_text("[forecasts\n", encoding="utf-8")
    assert set(ForecastLoader(tmp_path).discover()) == {"FVG"}
    assert "make forecast-mount" in caplog.text


def test_the_audits_own_loader_ignores_the_record(tmp_path):
    mount_repository(tmp_path, "mixed", publishing("{'BAD': Model}"))
    ForecastMountManifest().with_repository("mixed", {"BAD": False}).write(tmp_path)
    loader = ForecastLoader(tmp_path, repository="mixed", honor_mount_record=False)
    assert set(loader.discover()) == {"BAD"}


def test_a_configuration_naming_a_model_left_out_says_it_failed_its_audit(tmp_path):
    mount_repository(tmp_path, "mixed", publishing("{'GOOD': Model, 'BAD': Model}"))
    ForecastMountManifest().with_repository("mixed", {"GOOD": True, "BAD": False}).write(tmp_path)
    config = tmp_path / "forecast.toml"
    config.write_text("[models.BAD]\n", encoding="utf-8")
    settings = ForecastSettings(forecasts_dir=tmp_path, config_file=config)
    with pytest.raises(ValueError, match="failed its audit"):
        load_planned_models(settings, FED_SYMBOLS)


def test_loading_the_plan_hands_back_what_the_record_left_out(tmp_path):
    mount_repository(tmp_path, "mixed", publishing("{'GOOD': Model, 'BAD': Model}"))
    ForecastMountManifest().with_repository("mixed", {"GOOD": True, "BAD": False}).write(tmp_path)
    settings = ForecastSettings(forecasts_dir=tmp_path, config_file=tmp_path / "absent.toml")
    planned, failures, skipped = load_planned_models(settings, FED_SYMBOLS)
    assert [entry.model_name for entry in planned] == ["GOOD"]
    assert failures == []
    assert len(skipped) == 1 and "BAD" in skipped[0] and "failed its audit" in skipped[0]


def test_the_plan_is_unchanged_for_what_passed(tmp_path):
    mount_repository(tmp_path, "mixed", publishing("{'GOOD': Model, 'BAD': Model}"))
    ForecastMountManifest().with_repository("mixed", {"GOOD": True, "BAD": False}).write(tmp_path)
    loader = ForecastLoader(tmp_path)
    models = loader.discover()
    planned = load_forecast_plan(tmp_path / "absent.toml", models, FED_SYMBOLS)
    assert [planned_model.model_name for planned_model in planned] == ["GOOD"]


def test_the_check_lists_what_the_mount_left_out_without_failing(monkeypatch, capsys, tmp_path):
    mount_repository(tmp_path, "mixed", publishing("{'GOOD': Model, 'BAD': Model}"))
    ForecastMountManifest().with_repository("mixed", {"GOOD": True, "BAD": False}).write(tmp_path)
    settings = ForecastSettings(forecasts_dir=tmp_path, config_file=tmp_path / "absent.toml")
    monkeypatch.setattr(forecast_main, "configured_feeds", lambda config_file: FED_SYMBOLS)
    monkeypatch.setattr(forecast_main, "forecast_settings", settings)
    assert forecast_main.check() == 0
    printed = capsys.readouterr().out
    assert "GOOD:" in printed
    assert "Left out: " in printed and "BAD" in printed and "failed its audit" in printed
    assert "Not loaded" not in printed


# ── The command the Makefile drives ───────────────────────────────────────


def run_mount(directory: Path, *arguments: str) -> int:
    return mount.main(["--dir", str(directory), *arguments])


def test_recording_writes_one_repository_and_leaves_the_others(tmp_path, capsys):
    mount_repository(tmp_path, "first", publishing("{'FVG': Model}"))
    mount_repository(tmp_path, "second", publishing("{'GAPS': Model, 'BAD': object}"))
    assert run_mount(tmp_path, "--record", "first") == 0
    assert run_mount(tmp_path, "--record", "second") == 0
    record = ForecastMountManifest.load(tmp_path)
    assert record.repositories == {"first": {"FVG": True}, "second": {"BAD": False, "GAPS": True}}
    # Mounting `first` again does not re-audit, or discard, `second`.
    assert run_mount(tmp_path, "--record", "first") == 0
    assert ForecastMountManifest.load(tmp_path).repositories["second"] == {
        "BAD": False,
        "GAPS": True,
    }
    assert "BAD" in capsys.readouterr().out


def test_recording_a_broken_manifest_leaves_a_mark_the_deploy_can_read(tmp_path, capsys):
    mount_repository(tmp_path, "broken", "import a_dependency_nobody_installed\n")
    mount_repository(tmp_path, "good", publishing("{'FVG': Model}"))
    assert run_mount(tmp_path, "--record", "broken") == 0
    assert run_mount(tmp_path, "--record", "good") == 0
    assert ForecastMountManifest.load(tmp_path).repositories == {
        "broken": {"manifest.py": False},
        "good": {"FVG": True},
    }
    capsys.readouterr()
    assert run_mount(tmp_path, "--passing") == 0
    assert capsys.readouterr().out.split() == ["good"]
    assert run_mount(tmp_path, "--show") == 0
    shown = capsys.readouterr().out
    assert "[FAIL] manifest.py (would not import)" in shown
    # The mark is a verdict on a file; it is not a model in the count.
    assert "1 models in 2 repo(s), 1 passing audit" in shown


def test_recording_a_repository_that_is_not_there_fails(tmp_path, capsys):
    assert run_mount(tmp_path, "--record", "absent") == 1
    assert "absent" in capsys.readouterr().err


def test_recording_replaces_a_record_it_cannot_parse(tmp_path):
    mount_repository(tmp_path, "good", publishing("{'FVG': Model}"))
    (tmp_path / FORECAST_MOUNT_FILENAME).write_text("not = [valid", encoding="utf-8")
    assert run_mount(tmp_path, "--record", "good") == 0
    assert ForecastMountManifest.load(tmp_path).repositories == {"good": {"FVG": True}}


def test_passing_lists_only_repositories_with_a_passing_model(tmp_path, capsys):
    ForecastMountManifest().with_repository("alive", {"A": True, "B": False}).with_repository(
        "dead", {"C": False}
    ).with_repository("empty", {}).write(tmp_path)
    assert run_mount(tmp_path, "--passing") == 0
    assert capsys.readouterr().out == "alive\n"


def test_passing_stops_on_a_record_it_cannot_parse(tmp_path, capsys):
    (tmp_path / FORECAST_MOUNT_FILENAME).write_text("not = [valid", encoding="utf-8")
    assert run_mount(tmp_path, "--passing") == 1
    assert FORECAST_MOUNT_FILENAME in capsys.readouterr().err


def test_ensure_writes_a_record_for_a_directory_with_nothing_mounted(tmp_path, capsys):
    assert run_mount(tmp_path, "--ensure") == 0
    assert (tmp_path / FORECAST_MOUNT_FILENAME).is_file()
    assert ForecastMountManifest.load(tmp_path).repositories == {}
    assert run_mount(tmp_path, "--show") == 0
    assert "Nothing mounted" in capsys.readouterr().out


def test_show_prints_the_verdicts(tmp_path, capsys):
    ForecastMountManifest().with_repository("mine", {"FVG": True, "OLD": False}).write(tmp_path)
    assert run_mount(tmp_path, "--show") == 0
    printed = capsys.readouterr().out
    assert "[  ok] FVG" in printed and "[FAIL] OLD" in printed
    assert "2 models in 1 repo(s), 1 passing audit" in printed


def test_audit_prints_the_verdict_alone_on_stdout_and_writes_nothing(tmp_path, capsys):
    mount_repository(tmp_path, "good", publishing("{'FVG': Model}"))
    mount_repository(tmp_path, "bad", publishing("{'X': object}"))
    assert run_mount(tmp_path, "--audit", "good") == 0
    assert capsys.readouterr().out == "true\n"
    assert run_mount(tmp_path, "--audit", "bad") == 0
    assert capsys.readouterr().out == "false\n"
    assert run_mount(tmp_path, "--audit", "absent") == 0
    assert capsys.readouterr().out == "false\n"
    assert not (tmp_path / FORECAST_MOUNT_FILENAME).exists()


def test_the_command_defaults_to_the_configured_directory(monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(mount, "forecast_settings", ForecastSettings(forecasts_dir=tmp_path))
    assert mount.main(["--ensure"]) == 0
    assert (tmp_path / FORECAST_MOUNT_FILENAME).is_file()
