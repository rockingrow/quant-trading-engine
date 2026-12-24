"""The strength scorecard, and the guide that explains every number on the page.

Two promises: a ratio is the one its name claims, checked against results worked
out by hand, and no figure reaches the page without an entry that says what it
means and which way is good.
"""

from __future__ import annotations

import json
import math
import re
from datetime import UTC, datetime, timedelta
from importlib import resources

import pytest

from qte_backtest.visualize import build_view, render_html
from qte_backtest.visualize.guide import BALANCE, CONTEXT, GUIDE, HIGHER, LOWER
from qte_backtest.visualize.strength import SCORECARD, Yardstick

START = datetime(2026, 1, 1, tzinfo=UTC)
SCRIPT = (resources.files("qte_backtest.visualize.assets") / "dashboard.js").read_text(
    encoding="utf-8"
)


def _report(results: list[float], *, equity: float = 1000.0, spacing: int = 1, **metrics) -> dict:
    """One trade per *spacing* days, risking 10 each, so R is the result over 10."""
    trades = []
    for number, result in enumerate(results, start=1):
        closed = START + timedelta(days=number * spacing)
        trades.append(
            {
                "index": number,
                "direction": "LONG",
                "opened_at": (closed - timedelta(hours=2)).isoformat(),
                "closed_at": closed.isoformat(),
                "bars_held": 8,
                "quantity": 1.0,
                "net_pnl": result,
                "r_multiple": result / 10.0,
                "exit_reason": "TP" if result > 0 else "SL",
            }
        )
    return {
        "schema_version": "1.0",
        "run": {"strategy": "S", "symbol": "X", "timeframe": "M15", "starting_equity": equity},
        "costs": {"contract_size": 1.0},
        "metrics": {"trades": len(trades), **metrics},
        "trades": trades,
    }


def _scores(report: dict) -> dict[str, float | None]:
    return {record["key"]: record["value"] for record in build_view(report)["strength"]["rows"]}


# ── The ratios ────────────────────────────────────────────────────────


def test_the_edge_figures_match_a_hand_worked_run():
    # 40 wins of 20 and 60 losses of 10: payoff 2, breakeven win rate 1/3.
    scores = _scores(_report([20.0, 20.0, -10.0, -10.0, -10.0] * 20, total_cost=50.0))
    assert scores["expectancy_r"] == pytest.approx(0.2)
    assert scores["profit_factor"] == pytest.approx(800 / 600, abs=1e-4)
    assert scores["payoff"] == pytest.approx(2.0)
    assert scores["win_rate_margin"] == pytest.approx(40 - 100 / 3, abs=1e-4)
    assert scores["kelly"] == pytest.approx(10.0)
    assert scores["cost_headroom"] == pytest.approx(5.0)
    spread = math.sqrt(100 / 99 * (0.4 * 4 + 0.6 * 1 - 0.04))
    assert scores["sqn"] == pytest.approx(10 * 0.2 / spread, abs=1e-4)


def test_sqn_stops_growing_with_the_sample_at_one_hundred_trades():
    hundred = _scores(_report([20.0, -10.0] * 50))["sqn"]
    thousand = _scores(_report([20.0, -10.0] * 500))["sqn"]
    assert thousand == pytest.approx(hundred, rel=0.01)


def test_daily_sharpe_does_not_depend_on_whether_flat_days_are_traded():
    # The same yearly pace of results, so spacing must only change the density.
    scores = _scores(_report([20.0, -10.0] * 40, spacing=2))
    per_day = [20.0, 0.0, -10.0, 0.0] * 40
    average = sum(per_day) / len(per_day)
    spread = math.sqrt(sum((amount - average) ** 2 for amount in per_day) / (len(per_day) - 1))
    assert scores["sharpe"] == pytest.approx(average / spread * math.sqrt(365), rel=0.02)
    assert scores["sortino"] > scores["sharpe"]


def test_time_under_water_runs_until_the_peak_is_reached_again():
    # Peak on day 1, lower until day 30, new peak on day 31: 30 days.
    results = [50.0, -30.0, *[1.0] * 28, 10.0, *[1.0] * 9]
    rendered = build_view(_report(results))
    assert rendered["growth"]["underwater_days"] == pytest.approx(30.0, abs=1.01)


def test_a_short_run_keeps_its_drawdown_but_not_its_annualised_ratios():
    rendered = build_view(_report([50.0, -30.0, 5.0, 5.0]))
    assert rendered["growth"]["underwater_days"] == pytest.approx(3.0)
    assert _scores(_report([50.0, -30.0, 5.0, 5.0]))["ulcer"] > 0
    assert rendered["periodical"]["sharpe_daily"] is None


def test_a_steady_loser_does_not_score_as_a_straight_winner():
    scores = _scores(_report([-5.0, -4.0] * 20))
    assert scores["linearity"] < -0.9
    assert scores["psr"] < 5
    assert scores["without_best"] is None
    assert scores["late_edge"] is None


def test_removing_the_best_trades_exposes_a_result_that_rests_on_one():
    scores = _scores(_report([500.0, *[-10.0, 9.0] * 15]))
    assert scores["without_best"] < 0


def test_the_second_half_is_measured_against_the_first():
    scores = _scores(_report([*[20.0, -10.0] * 20, *[15.0, -10.0] * 20]))
    assert scores["late_edge"] == pytest.approx(50.0)


@pytest.mark.parametrize("results", [[], [12.0], [5.0, 5.0, 5.0], [0.0] * 12, [-10.0] * 12])
def test_degenerate_runs_render_and_leave_undefined_figures_empty(results):
    report = _report(results)
    page_html = render_html(report)
    assert "NaN" not in page_html.split('<script id="view"')[1].split("</script>")[0]
    scores = _scores(report)
    assert scores["sharpe"] is None
    assert scores["linearity"] is None or results[0] != 0.0
    assert build_view(report)["strength"]["available"] is bool(results)


def test_a_run_without_capital_has_no_percentages_to_report():
    rendered = build_view(_report([20.0, -10.0] * 20, equity=0.0))
    assert rendered["strength"]["bootstrap"] == {"available": False}
    assert rendered["monthly"]["unit"] == "currency"


# ── The verdicts ──────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("yardstick", "amount", "expected"),
    [
        (Yardstick(1.5, 1.2), 1.5, "strong"),
        (Yardstick(1.5, 1.2), 1.2, "fair"),
        (Yardstick(1.5, 1.2), 1.19, "weak"),
        (Yardstick(20, 35, False), 20, "strong"),
        (Yardstick(20, 35, False), 35, "fair"),
        (Yardstick(20, 35, False), 35.1, "weak"),
        (Yardstick(-1.2, -1.5), -1.0, "strong"),
        (Yardstick(-1.2, -1.5), -1.6, "weak"),
        (Yardstick(1, 0), None, None),
    ],
)
def test_a_verdict_includes_its_own_threshold(yardstick, amount, expected):
    assert yardstick.verdict(amount) == expected


# ── The bootstrap ─────────────────────────────────────────────────────


def test_the_bootstrap_is_repeatable_and_ordered():
    report = _report([20.0, -10.0, -10.0, 30.0] * 15)
    first_draw, second_draw = (build_view(report)["strength"]["bootstrap"] for _ in range(2))
    assert first_draw == second_draw
    assert first_draw["drawdown_median"] <= first_draw["drawdown_p95"]
    assert first_draw["final_p5"] <= first_draw["final_median"]
    assert first_draw["fan"][0]["x"] == 0 and first_draw["fan"][-1]["x"] == 60
    assert first_draw["fan"][-1]["actual"] == pytest.approx(450.0)
    assert all(
        fan_point["low"] <= fan_point["middle"] <= fan_point["high"]
        for fan_point in first_draw["fan"]
    )


def test_the_bootstrap_sees_ruin_when_the_size_is_too_large():
    report = _report([300.0, -250.0] * 20)
    assert build_view(report)["strength"]["bootstrap"]["halving_chance"] > 50


# ── Fixes to the older panels ─────────────────────────────────────────


def test_the_headline_drawdown_is_a_share_of_the_peak_it_fell_from():
    # 1100 down to 1000 is 9.09%, however much is earned afterwards.
    report = _report([100.0, -100.0, 5000.0], max_drawdown=100.0)
    assert build_view(report)["headline"][1]["sub"] == "-9.09%"
    report["metrics"]["max_drawdown_pct"] = 9.5
    assert build_view(report)["headline"][1]["sub"] == "-9.50%"


def test_a_direction_with_only_losers_has_no_largest_profit():
    by_metric = {
        record["metric"]: record["all"]
        for record in build_view(_report([-5.0, -8.0]))["details"]["rows"]
    }
    assert by_metric["Largest profit"] is None
    assert by_metric["Largest loss"] == -8.0


def test_the_monthly_grid_adds_up_and_leaves_idle_months_empty():
    report = _report([20.0, -10.0, 30.0], spacing=40)
    monthly = build_view(report)["monthly"]
    (only_year,) = monthly["years"]
    assert only_year["months"][0] is None
    assert [only_year["months"][month_index] for month_index in (1, 2, 4)] == [2.0, -1.0, 3.0]
    assert only_year["total"] == pytest.approx(4.0)
    assert monthly["winning_pct"] == pytest.approx(66.67)


def test_weekdays_and_hours_read_in_calendar_order():
    groups = build_view(_report([1.0] * 7))["breakdown"]["groups"]
    assert [record["name"] for record in groups["By weekday"]][:2] == ["Monday", "Tuesday"]
    assert [record["name"] for record in groups["By entry hour"]] == ["22:00"]


# ── Nothing on the page goes unexplained ──────────────────────────────


def _terms(section: str) -> set[str]:
    return {guide_entry[0] for guide_entry in GUIDE[section]}


def test_every_scorecard_row_is_explained():
    assert {row_label for _, _, row_label, _, _ in SCORECARD} == _terms("scorecard")


def test_every_headline_and_details_figure_is_explained():
    rendered = build_view(_report([10.0, -5.0]))
    assert {headline_stat["label"] for headline_stat in rendered["headline"]} == _terms("headline")
    assert {record["metric"] for record in rendered["details"]["rows"]} == _terms("details")


@pytest.mark.parametrize(
    ("function", "section"),
    [
        ("robustnessTab", "robustness"),
        ("breakdownTab", "breakdown"),
        ("periodicalTab", "periodical"),
        ("monthlyTab", "monthly"),
        ("benchmarkTab", "benchmarking"),
        ("growthTab", "growth"),
        ("distributionTab", "distribution"),
        ("streaksTab", "streaks"),
    ],
)
def test_every_figure_a_tab_leads_with_is_explained(function, section):
    tab_source = SCRIPT.split(f"function {function}(")[1].split("\nfunction ")[0]
    figures = tab_source.split("kpis([")[1].split("])")[0]
    labels = set(re.findall(r'^\s*\["([^"]+)",', figures, flags=re.MULTILINE))
    assert labels, f"no figures found in {function}"
    assert labels <= _terms(section)


def test_every_section_and_tab_draws_a_guide_that_exists():
    drawn_guides = set(re.findall(r'guide: "(\w+)"', SCRIPT)) | set(
        re.findall(r'withGuide\(.*"(\w+)"\)', SCRIPT)
    )
    assert drawn_guides == set(GUIDE)
    tab_keys = re.findall(r'\{ label: "[^"]+", (\w+): [^\n]*render: \(body\)', SCRIPT)
    assert len(tab_keys) == 10 and set(tab_keys) == {"guide"}


def test_every_guide_entry_says_which_way_is_good():
    for section, entries in GUIDE.items():
        assert len({guide_entry[0] for guide_entry in entries}) == len(entries), section
        for metric_term, meaning, better, when_high, when_low in entries:
            assert better in {HIGHER, LOWER, BALANCE, CONTEXT}, metric_term
            assert all((metric_term, meaning, when_high, when_low)), metric_term


def test_the_guide_travels_with_the_page():
    page_html = render_html(_report([10.0, -5.0]))
    payload = page_html.split('<script id="view" type="application/json">')[1].split("</script>")[0]
    assert set(json.loads(payload)["guide"]) == set(GUIDE)
