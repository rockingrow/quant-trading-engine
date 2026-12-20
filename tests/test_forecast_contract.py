"""What a forecast model may declare: schedule, parameters, report, configuration."""

from __future__ import annotations

import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import ValidationError

from qte_forecast.forecast_loader import ForecastLoader, ForecastModel
from qte_forecast.forecast_plan import ForecastSeries, load_forecast_plan
from qte_forecast.parameters import ForecastParameter, parse_parameters, resolve_parameters
from qte_forecast.schedule import ForecastSchedule, merge_schedule
from qte_shared.config import REPO_ROOT
from qte_shared.forecasts import ForecastLine, ForecastReport
from qte_shared.market_data_plan import SymbolFeed

WEEKLY_UTC = {"trigger": "weekly", "weekday": "MON", "time": "00:00"}
#: 2026-12-21 is a Monday.
MONDAY = datetime(2026, 12, 21, tzinfo=UTC)

FEEDS = [
    SymbolFeed(symbol="XAUUSD", market="fx", timeframes=("M15", "H1")),
    SymbolFeed(symbol="US500", market="fx", timeframes=("M15",)),
]


class WeeklyGap:
    """A private repository's own class: it imports nothing of ours."""

    timeframes = ("H1",)
    schedule = WEEKLY_UTC
    parameters = ({"name": "min_gap_atr", "default": 0.25, "minimum": 0},)

    def __init__(self, params):
        self.params = params

    def forecast(self, candles, context):
        return None


class EveryClose(WeeklyGap):
    timeframes = ("M15", "H1")
    default_timeframes = ("M15",)
    schedule = {"trigger": "candle_close"}


def published(**classes) -> dict[str, ForecastModel]:
    return {
        alias: ForecastModel.read(alias, model_class, Path("manifest.py"))
        for alias, model_class in classes.items()
    }


def write_plan(directory: Path, content: str) -> Path:
    config_file = directory / "forecast.toml"
    config_file.write_text(content, encoding="utf-8")
    return config_file


# ── Schedule ──────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("closed_at", "expected"),
    [
        (MONDAY, MONDAY),
        (MONDAY + timedelta(hours=5), MONDAY),
        # A holiday Monday: the first bar of the week closes a day late.
        (MONDAY + timedelta(hours=24), MONDAY),
        (MONDAY - timedelta(hours=1), MONDAY - timedelta(days=7)),
        (MONDAY + timedelta(days=6, hours=23), MONDAY),
    ],
)
def test_a_weekly_close_belongs_to_the_last_monday_midnight(closed_at, expected):
    assert ForecastSchedule.parse(WEEKLY_UTC).occurrence(closed_at) == expected


def test_a_weekly_moment_holds_its_local_time_across_a_clock_change():
    schedule = ForecastSchedule.parse(
        {**WEEKLY_UTC, "time": "08:00", "timezone": "America/New_York"}
    )
    # New York leaves daylight-saving time on Sunday 2026-11-01.
    summer = schedule.occurrence(datetime(2026, 10, 27, tzinfo=UTC))
    winter = schedule.occurrence(datetime(2026, 11, 3, tzinfo=UTC))
    assert summer == datetime(2026, 10, 26, 12, tzinfo=UTC)
    assert winter == datetime(2026, 11, 2, 13, tzinfo=UTC)
    assert schedule.valid_until(summer, "H1") == winter


def test_the_week_of_a_clock_change_still_finds_the_monday_before_it():
    schedule = ForecastSchedule.parse({**WEEKLY_UTC, "timezone": "America/New_York"})
    sunday_after_the_change = datetime(2026, 11, 2, 4, 30, tzinfo=UTC)
    assert schedule.occurrence(sunday_after_the_change) == datetime(2026, 10, 26, 4, tzinfo=UTC)


def test_a_weekly_run_is_due_until_its_grace_ends():
    schedule = ForecastSchedule.parse(WEEKLY_UTC)
    assert schedule.is_due(MONDAY, "H1", now=MONDAY + timedelta(hours=30))
    assert not schedule.is_due(MONDAY, "H1", now=MONDAY + timedelta(hours=31))


def test_a_candle_close_run_is_stale_once_the_next_bar_has_closed():
    schedule = ForecastSchedule.parse({"trigger": "candle_close"})
    assert schedule.is_due(MONDAY, "M15", now=MONDAY + timedelta(minutes=15))
    assert not schedule.is_due(MONDAY, "M15", now=MONDAY + timedelta(minutes=16))
    assert schedule.valid_until(MONDAY, "M15") == MONDAY + timedelta(minutes=15)


@pytest.mark.parametrize(
    "declared",
    [
        {"trigger": "hourly"},
        {"trigger": "candle_close", "weekday": "MON"},
        {"trigger": "weekly", "weekday": "MOONDAY"},
        {"trigger": "weekly", "time": "25:00"},
        {"trigger": "weekly", "timezone": "Mars/Olympus"},
        {"trigger": "weekly", "grace_hours": 0},
        {"trigger": "weekly", "grace_hours": True},
        {"trigger": "weekly", "wekday": "MON"},
    ],
)
def test_a_schedule_that_cannot_be_honoured_is_refused(declared):
    with pytest.raises(ValueError):
        ForecastSchedule.parse(declared)


def test_naming_another_trigger_drops_the_models_own_schedule():
    assert merge_schedule(WEEKLY_UTC, {"trigger": "candle_close"}) == {"trigger": "candle_close"}
    assert merge_schedule(WEEKLY_UTC, {"time": "06:00"}) == {**WEEKLY_UTC, "time": "06:00"}


# ── Parameters ────────────────────────────────────────────────────────────


def test_a_typed_word_becomes_the_declared_type():
    declared = parse_parameters(
        [
            {"name": "min_gap", "type": "float", "default": 0.25},
            {"name": "lookback", "type": "int", "default": 10},
            {"name": "only_fresh", "type": "bool", "default": False},
            {"name": "direction", "type": "str", "default": "both", "choices": ["both", "up"]},
        ]
    )
    assert resolve_parameters(
        declared, {"min_gap": 1}, {"lookback": "20", "only_fresh": "yes", "direction": "up"}
    ) == {"min_gap": 1.0, "lookback": 20, "only_fresh": True, "direction": "up"}


@pytest.mark.parametrize(
    "supplied",
    [{"min_gap": "wide"}, {"min_gap": "nan"}, {"min_gap": -1}, {"min_gap": True}, {"mingap": 1}],
)
def test_a_parameter_that_cannot_be_used_is_refused_by_name(supplied):
    declared = parse_parameters([{"name": "min_gap", "default": 0.25, "minimum": 0}])
    with pytest.raises(ValueError, match="min_?gap"):
        resolve_parameters(declared, supplied)


def test_a_parameter_without_a_default_is_required():
    with pytest.raises(ValueError, match="missing required.*threshold"):
        resolve_parameters(parse_parameters([{"name": "threshold"}]), {})


@pytest.mark.parametrize(
    "declared",
    [
        {"name": "two words"},
        {"name": "gap", "type": "decimal"},
        {"name": "gap", "default": 5, "maximum": 1},
        {"name": "gap", "units": "atr"},
        {"name": "side", "type": "str", "minimum": 1},
        {"name": "gap", "minimum": "0"},
        {"name": "gap", "type": "int", "choices": ["one"]},
    ],
)
def test_a_declaration_a_model_gets_wrong_is_refused(declared):
    with pytest.raises(ValueError):
        ForecastParameter.parse(declared)


# ── Report ────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("stated", [{"probability": 0.7}, {"baseline": 0.7}])
def test_a_probability_and_its_baseline_are_stated_together(stated):
    with pytest.raises(ValidationError, match="baseline"):
        ForecastLine(label="Gap", **stated)


@pytest.mark.parametrize(
    "fields",
    [{"price_low": float("nan")}, {"price_low": 2.0, "price_high": 1.0}, {"label": ""}],
)
def test_a_line_nobody_could_read_is_refused(fields):
    with pytest.raises(ValidationError):
        ForecastLine(**{"label": "Gap", **fields})


def test_a_report_is_read_from_a_private_repositorys_own_objects():
    class OwnLine:
        label = "Gap"
        direction = "UP"
        price_low = 1.0

    class OwnReport:
        lines = (OwnLine(),)

    report = ForecastReport.model_validate(OwnReport())
    assert report.lines[0].label == "Gap"
    assert report.lines[0].price_high is None


@pytest.mark.parametrize(
    "returned", [{"line": [{"label": "Gap"}]}, {"lines": [{"label": "Gap", "prob": 0.7}]}]
)
def test_a_misspelled_report_key_is_refused(returned):
    with pytest.raises(ValidationError, match="Extra inputs"):
        ForecastReport.model_validate(returned)


def test_choices_are_read_as_the_declared_type():
    declared = parse_parameters([{"name": "lookback", "type": "int", "choices": ["5", 10]}])
    assert resolve_parameters(declared, {"lookback": "5"}) == {"lookback": 5}


# ── Discovery ─────────────────────────────────────────────────────────────

MANIFEST = """
class Model:
    timeframes = ("H1",)
    def __init__(self, params): self.params = params
    def forecast(self, candles, context): return None

def load_all():
    return {published}
"""


def mount(directory: Path, repository: str, content: str) -> None:
    folder = directory / repository
    folder.mkdir()
    (folder / "manifest.py").write_text(content, encoding="utf-8")


def test_the_example_repository_loads():
    loader = ForecastLoader(REPO_ROOT / "examples" / "__forecasts__")
    models = loader.discover()
    assert loader.failures == []
    assert set(models) == {"QTE_EXAMPLE_INSIDE_BAR"}
    assert models["QTE_EXAMPLE_INSIDE_BAR"].default_timeframes == ("H4",)


def test_the_example_configuration_runs_the_example_model():
    models = ForecastLoader(REPO_ROOT / "examples" / "__forecasts__").discover()
    (planned,) = load_forecast_plan(REPO_ROOT / "config" / "forecast.example.toml", models, FEEDS)
    assert planned.series == (ForecastSeries("XAUUSD", "M15"),)


def test_one_broken_repository_does_not_stop_the_others(tmp_path):
    mount(tmp_path, "broken", "raise RuntimeError('no such file')")
    mount(tmp_path, "no_hook", "")
    mount(tmp_path, "bad_model", MANIFEST.replace("{published}", "{'BAD': object, 'GOOD': Model}"))
    mount(tmp_path, "_boilerplate", MANIFEST.replace("{published}", "{'TEMPLATE': Model}"))
    loader = ForecastLoader(tmp_path)
    assert set(loader.discover()) == {"GOOD"}
    assert len(loader.failures) == 3
    assert any("no such file" in failure for failure in loader.failures)
    assert not any(name.startswith("__forecasts__.broken") for name in sys.modules)


def test_two_repositories_cannot_publish_one_name(tmp_path):
    mount(tmp_path, "first", MANIFEST.replace("{published}", "{'FVG': Model}"))
    mount(tmp_path, "second", MANIFEST.replace("{published}", "{'fvg': Model}"))
    loader = ForecastLoader(tmp_path)
    assert list(loader.discover()) == ["FVG"]
    assert "already published" in loader.failures[0]


def test_a_missing_directory_loads_nothing(tmp_path):
    assert ForecastLoader(tmp_path / "absent").discover() == {}


# ── Configuration ─────────────────────────────────────────────────────────


def test_without_a_file_every_model_runs_where_its_candles_are_fed(tmp_path):
    planned = load_forecast_plan(
        tmp_path / "absent.toml", published(FVG=WeeklyGap, CLOSES=EveryClose), FEEDS
    )
    assert {entry.model_name: entry.series for entry in planned} == {
        "FVG": (ForecastSeries("XAUUSD", "H1"),),
        "CLOSES": (ForecastSeries("XAUUSD", "M15"), ForecastSeries("US500", "M15")),
    }


def test_a_file_runs_only_what_it_lists_with_its_overrides(tmp_path):
    config_file = write_plan(
        tmp_path,
        """
        [models.FVG]
        symbols = ["xauusd"]
        time = "06:00"
        [models.FVG.params]
        min_gap_atr = 0.5
        """,
    )
    (planned,) = load_forecast_plan(config_file, published(FVG=WeeklyGap, CLOSES=EveryClose), FEEDS)
    assert planned.model_name == "FVG"
    assert planned.params == {"min_gap_atr": 0.5}
    assert planned.schedule.describe().startswith("weekly, MON 06:00 UTC")


def test_a_disabled_model_is_left_out_even_when_it_is_not_mounted(tmp_path):
    config_file = write_plan(tmp_path, "[models.GONE]\nenabled = false\n")
    assert load_forecast_plan(config_file, {}, FEEDS) == ()


@pytest.mark.parametrize(
    ("content", "reason"),
    [
        ("[models.FVGG]", "no such model.*FVG"),
        ('[models.FVG]\ntimeframes = ["M15"]', "does not support M15"),
        ('[models.FVG]\nsymbols = ["US500"]', "US500 H1"),
        ('[models.FVG]\nsymbols = "XAUUSD"', "must be a list"),
        ("[models.FVG]\nsymbols = []", "empty"),
        ('[models.FVG]\nenabled = "no"', "true or false"),
        ('[models.FVG]\nsymbol = ["XAUUSD"]', "unknown key"),
        ("[models.FVG.params]\ngap = 1", "unknown parameter"),
        ('[FVG]\nsymbols = ["XAUUSD"]', "unknown table"),
    ],
)
def test_a_configuration_that_cannot_run_is_refused_at_start(tmp_path, content, reason):
    config_file = write_plan(tmp_path, content)
    with pytest.raises(ValueError, match=reason):
        load_forecast_plan(config_file, published(FVG=WeeklyGap), FEEDS)


def test_a_configured_model_that_failed_to_load_says_why(tmp_path):
    config_file = write_plan(tmp_path, "[models.FVG]")
    with pytest.raises(ValueError, match="ImportError: lightgbm"):
        load_forecast_plan(
            config_file, {}, FEEDS, load_failures=["fvg/manifest.py: ImportError: lightgbm"]
        )


def test_a_timeframe_no_symbol_is_fed_is_refused_without_a_file(tmp_path):
    with pytest.raises(ValueError, match="does not carry: H1"):
        load_forecast_plan(tmp_path / "absent.toml", published(FVG=WeeklyGap), FEEDS[1:])
