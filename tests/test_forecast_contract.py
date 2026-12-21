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


DAILY_UTC = {"trigger": "daily", "time": "00:00"}


@pytest.mark.parametrize("hours", [0, 1, 23])
def test_a_daily_close_belongs_to_the_last_midnight(hours):
    schedule = ForecastSchedule.parse(DAILY_UTC)
    tuesday = MONDAY + timedelta(days=1)
    assert schedule.occurrence(tuesday + timedelta(hours=hours)) == tuesday
    assert schedule.valid_until(tuesday, "H1") == tuesday + timedelta(days=1)


def test_a_daily_moment_later_in_the_day_belongs_to_yesterday_until_then():
    schedule = ForecastSchedule.parse({**DAILY_UTC, "time": "06:00"})
    assert schedule.occurrence(MONDAY + timedelta(hours=5)) == MONDAY - timedelta(hours=18)
    assert schedule.occurrence(MONDAY + timedelta(hours=6)) == MONDAY + timedelta(hours=6)
    assert schedule.describe().startswith("daily, 06:00 UTC")


def test_the_first_close_after_a_weekend_sends_nothing_for_the_sunday():
    schedule = ForecastSchedule.parse(DAILY_UTC)
    for hours_before_monday in (1, 2):
        closed_at = MONDAY - timedelta(hours=hours_before_monday)
        sunday = schedule.occurrence(closed_at)
        assert sunday == MONDAY - timedelta(days=1)
        assert not schedule.is_due(sunday, "H1", now=closed_at)
    assert schedule.is_due(MONDAY, "H1", now=MONDAY + timedelta(hours=12))


def test_a_candle_close_run_is_stale_once_the_next_bar_has_closed():
    schedule = ForecastSchedule.parse({"trigger": "candle_close"})
    assert schedule.is_due(MONDAY, "M15", now=MONDAY + timedelta(minutes=14, seconds=59))
    assert not schedule.is_due(MONDAY, "M15", now=MONDAY + timedelta(minutes=15))
    assert not schedule.is_due(MONDAY, "M15", now=MONDAY + timedelta(minutes=16))
    assert schedule.valid_until(MONDAY, "M15") == MONDAY + timedelta(minutes=15)


@pytest.mark.parametrize("declaration", [{}, DAILY_UTC, WEEKLY_UTC])
def test_an_occurrence_cannot_run_ahead_of_clock_tolerance(declaration):
    schedule = ForecastSchedule.parse(declaration)
    assert schedule.is_due(MONDAY, "H1", now=MONDAY - timedelta(seconds=5))
    assert not schedule.is_due(MONDAY, "H1", now=MONDAY - timedelta(seconds=6))


@pytest.mark.parametrize(
    "declared",
    [
        {"trigger": "hourly"},
        {"trigger": "candle_close", "weekday": "MON"},
        {"trigger": "daily", "weekday": "MON"},
        {"trigger": "daily", "grace_hours": 24},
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
    assert planned.describe_schedule().startswith("weekly, MON 06:00 UTC")


H1_DAILY_H4_WEEKLY = (
    {"timeframes": ["H1"], "trigger": "daily", "time": "00:00"},
    {"timeframes": ["H4"], "trigger": "weekly", "weekday": "MON", "time": "00:00"},
)
H4_FEEDS = [SymbolFeed(symbol="XAUUSD", market="fx", timeframes=("M15", "H1", "H4"))]


class TwoSchedules(WeeklyGap):
    timeframes = ("H1", "H4")
    schedule = H1_DAILY_H4_WEEKLY


SCHEDULES_IN_THE_FILE = """
[[models.FVG.schedules]]
timeframes = ["H1"]
trigger = "daily"
[[models.FVG.schedules]]
timeframes = ["H4"]
trigger = "weekly"
"""


@pytest.mark.parametrize("content", ["[models.FVG]", SCHEDULES_IN_THE_FILE])
def test_each_timeframe_may_have_its_own_schedule(tmp_path, content):
    declared = TwoSchedules if content == "[models.FVG]" else type("Plain", (TwoSchedules,), {})
    if declared is not TwoSchedules:
        declared.schedule = {"trigger": "candle_close"}
    (planned,) = load_forecast_plan(
        write_plan(tmp_path, content), published(FVG=declared), H4_FEEDS
    )
    assert planned.timeframes == ["H1", "H4"]
    assert {label: entry.trigger for label, entry in planned.schedules.items()} == {
        "H1": "daily",
        "H4": "weekly",
    }
    assert planned.describe_schedule() == (
        "H1: daily, 00:00 UTC, first close from then; "
        "H4: weekly, MON 00:00 UTC, first close from then"
    )


def test_one_schedule_may_be_for_every_timeframe_the_others_leave(tmp_path):
    content = """
    [[models.FVG.schedules]]
    trigger = "candle_close"
    [[models.FVG.schedules]]
    timeframes = ["H4"]
    trigger = "weekly"
    """
    (planned,) = load_forecast_plan(
        write_plan(tmp_path, content), published(FVG=TwoSchedules), H4_FEEDS
    )
    assert [planned.schedules[label].trigger for label in ("H1", "H4")] == [
        "candle_close",
        "weekly",
    ]


@pytest.mark.parametrize(
    ("content", "reason"),
    [
        ('[models.FVG]\ntime = "06:00"', "has 2 schedules"),
        ('[models.FVG]\ntime = "06:00"\n' + SCHEDULES_IN_THE_FILE[1:], "not beside them"),
        ('[models.FVG]\ntimeframes = ["H1"]\n' + SCHEDULES_IN_THE_FILE[1:], "not in timeframes"),
        (SCHEDULES_IN_THE_FILE.replace("H4", "H1"), "more than one schedule"),
        (SCHEDULES_IN_THE_FILE.replace("H4", "M15"), "does not support M15"),
        (SCHEDULES_IN_THE_FILE.replace('timeframes = ["H4"]', "timeframes = []"), "list of names"),
        ("[models.FVG]\nschedules = []", "list of tables"),
    ],
)
def test_schedules_that_contradict_each_other_are_refused(tmp_path, content, reason):
    with pytest.raises(ValueError, match=reason):
        load_forecast_plan(write_plan(tmp_path, content), published(FVG=TwoSchedules), H4_FEEDS)


def test_a_timeframe_the_file_names_and_nothing_feeds_is_refused(tmp_path):
    config_file = write_plan(tmp_path, SCHEDULES_IN_THE_FILE)
    with pytest.raises(ValueError, match="does not carry: H4"):
        load_forecast_plan(config_file, published(FVG=TwoSchedules), FEEDS)
    # By its own defaults the model runs where it can.
    (planned,) = load_forecast_plan(tmp_path / "absent.toml", published(FVG=TwoSchedules), FEEDS)
    assert planned.timeframes == ["H1"] and set(planned.schedules) == {"H1"}


def test_a_disabled_model_is_left_out_even_when_it_is_not_mounted(tmp_path):
    config_file = write_plan(tmp_path, "[models.GONE]\nenabled = false\n")
    assert load_forecast_plan(config_file, {}, FEEDS) == ()


@pytest.mark.parametrize(
    "selection",
    [
        'symbols = [" eurusd ", "US500", "eurusd"]',
        "[symbols]\neurusd = true\nXAUUSD = false\nUS500 = true",
    ],
)
def test_explicit_symbols_control_every_schedule_independently_of_the_feed(tmp_path, selection):
    config_file = write_plan(
        tmp_path, selection + '\n[models.FVG]\n[models.CLOSES]\nsymbols = ["xauusd", "us500"]'
    )
    models = published(FVG=TwoSchedules, CLOSES=EveryClose)
    for providers in (FEEDS, [], H4_FEEDS):
        weekly, closes = load_forecast_plan(config_file, models, providers)
        assert weekly.series == (
            ForecastSeries("EURUSD", "H1"),
            ForecastSeries("US500", "H1"),
            ForecastSeries("EURUSD", "H4"),
            ForecastSeries("US500", "H4"),
        )
        assert closes.series == (ForecastSeries("US500", "M15"),)
        assert weekly.schedules["H4"].trigger == "weekly"
        assert weekly.explicit_symbols and closes.explicit_symbols


@pytest.mark.parametrize("selection", ["symbols = []", "[symbols]\nXAUUSD = false"])
def test_an_empty_selection_never_falls_back_to_the_provider(tmp_path, selection):
    config_file = write_plan(tmp_path, selection + '\n[models.FVG]\nsymbols = ["XAUUSD"]')
    (planned,) = load_forecast_plan(config_file, published(FVG=WeeklyGap), FEEDS)
    assert planned.series == () and planned.explicit_symbols
    assert planned.timeframes == ["H1"]


@pytest.mark.parametrize(
    "selection",
    [
        'symbols = "XAUUSD"',
        "symbols = [false]",
        'symbols = ["  "]',
        'symbols = ["ALL"]',
        'symbols = ["a b"]',
        'symbols = ["*"]',
        'symbols = ["ABC.>"]',
        'symbols = ["ABC:123"]',
        'symbols = ["A=B"]',
        'symbols = ["ABC..X"]',
        '[symbols]\nXAUUSD = "false"',
        "[symbols]\nxauusd = false\nXAUUSD = true",
    ],
)
def test_malformed_forecast_symbols_fail_before_subscribing(tmp_path, selection):
    config_file = write_plan(tmp_path, selection + "\n[models.FVG]")
    with pytest.raises(ValueError, match="forecast.toml"):
        load_forecast_plan(config_file, published(FVG=WeeklyGap), FEEDS)


def test_a_model_subset_must_also_contain_literal_symbols(tmp_path):
    config_file = write_plan(tmp_path, 'symbols = ["XAUUSD"]\n[models.FVG]\nsymbols = ["*"]')
    with pytest.raises(ValueError, match="invalid forecast symbol"):
        load_forecast_plan(config_file, published(FVG=WeeklyGap), FEEDS)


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
