"""How strong a strategy is, and how much of that strength could be luck.

The tester panels say what happened. This module answers the two questions that
follow: was the result worth its risk (Sharpe, Sortino, Calmar, Ulcer, recovery
factor), and would it survive being run again (SQN, probabilistic Sharpe, the
second half against the first, a bootstrap of the trades).

Everything is computed from the closed trades of the report, so a JSON written
by an older engine gains the panel when it is re-rendered. Three trade-offs:

* **Returns are P&L over the starting capital, never compounded**, because the
  replay sizes every trade on that fixed capital.
* **Daily ratios count every calendar day, flat ones included, and annualise by
  365.** Adding flat days shrinks the mean and the deviation together, so the
  same rule serves a market that closes at the weekend and one that does not.
* **Verdicts are rules of thumb.** Each row carries its yardstick, so a reader
  can disagree with the threshold instead of guessing at it. None of them can
  see how many parameter sets were tried before this one was kept.

Values arrive as plain sequences rather than ``Trade`` objects, which keeps the
import one-way: ``view`` uses this module and not the reverse.
"""

from __future__ import annotations

import math
import statistics
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

import numpy as np

#: Resamples drawn for the bootstrap, and the ceiling on simulated trades that
#: lowers it on a very long run so rendering a page stays a matter of a second.
BOOTSTRAP_RUNS = 1000
BOOTSTRAP_CELLS = 5_000_000
#: Fixed, so rendering one report twice gives one answer.
BOOTSTRAP_SEED = 20_260_101
#: Fewer trades than this resample into the same handful of values.
BOOTSTRAP_MIN_TRADES = 10
#: Points kept on the fan chart.
FAN_POINTS = 200
#: Shortest history a daily ratio is annualised from.
MIN_DAILY_SPAN = 30
#: Van Tharp's cap: past 100 trades SQN would grow with the sample alone.
SQN_TRADE_CAP = 100


@dataclass(frozen=True, slots=True)
class Yardstick:
    """The two thresholds a value is judged against, and which way is better."""

    strong_from: float
    fair_from: float
    higher_is_better: bool = True

    def verdict(self, amount: float | None) -> str | None:
        if amount is None:
            return None
        direction = 1.0 if self.higher_is_better else -1.0
        if direction * amount >= direction * self.strong_from:
            return "strong"
        return "fair" if direction * amount >= direction * self.fair_from else "weak"

    def describe(self, suffix: str) -> str:
        better_sign, worse_sign = ("≥", "<") if self.higher_is_better else ("≤", ">")
        strong_text = f"strong {better_sign} {self.strong_from:g}{suffix}"
        return f"{strong_text} · weak {worse_sign} {self.fair_from:g}{suffix}"


#: What a threshold is printed with, by the format of its row.
UNITS = {"percent": "%", "points": " pts", "times": "×", "r": "R"}


#: Every scorecard row: key, group, label, format and yardstick. ``None`` means
#: the number is context and has no good or bad side of its own.
SCORECARD: tuple[tuple[str, str, str, str, Yardstick | None], ...] = (
    ("expectancy_r", "Edge", "Expectancy (R per trade)", "r", Yardstick(0.2, 0.05)),
    ("profit_factor", "Edge", "Profit factor", "ratio", Yardstick(1.5, 1.2)),
    ("payoff", "Edge", "Payoff ratio", "ratio", None),
    ("win_rate_margin", "Edge", "Win rate above breakeven", "points", Yardstick(5.0, 1.0)),
    ("cost_headroom", "Edge", "Cost headroom", "times", Yardstick(3.0, 1.5)),
    ("cagr", "Return for risk", "Annualised return (CAGR)", "percent", None),
    ("sharpe", "Return for risk", "Sharpe ratio (daily)", "ratio", Yardstick(1.0, 0.5)),
    ("sortino", "Return for risk", "Sortino ratio (daily)", "ratio", Yardstick(2.0, 1.0)),
    ("calmar", "Return for risk", "Calmar ratio", "ratio", Yardstick(1.0, 0.5)),
    ("recovery", "Return for risk", "Recovery factor", "ratio", Yardstick(3.0, 1.0)),
    ("gain_to_pain", "Return for risk", "Gain-to-pain (monthly)", "ratio", Yardstick(1.0, 0.5)),
    ("max_drawdown_pct", "Risk", "Max drawdown", "percent", Yardstick(20.0, 35.0, False)),
    ("ulcer", "Risk", "Ulcer index", "ratio", Yardstick(5.0, 10.0, False)),
    (
        "underwater_share",
        "Risk",
        "Longest time under water",
        "percent",
        Yardstick(25.0, 50.0, False),
    ),
    ("tail_loss_r", "Risk", "Expected shortfall 5%", "r", Yardstick(-1.2, -1.5)),
    ("tail_ratio", "Risk", "Tail ratio", "ratio", Yardstick(1.5, 1.0)),
    ("kelly", "Risk", "Kelly fraction", "percent", None),
    ("trade_count", "Reliability", "Sample size", "count", Yardstick(100.0, 30.0)),
    ("sqn", "Reliability", "System quality number (SQN)", "ratio", Yardstick(2.5, 1.6)),
    ("psr", "Reliability", "Probabilistic Sharpe", "percent", Yardstick(95.0, 90.0)),
    ("linearity", "Reliability", "Equity linearity", "ratio", Yardstick(0.9, 0.75)),
    (
        "without_best",
        "Reliability",
        "Profit without the best 5% of trades",
        "percent",
        Yardstick(50.0, 1.0),
    ),
    ("late_edge", "Reliability", "Second-half expectancy", "percent", Yardstick(70.0, 30.0)),
    ("winning_months", "Reliability", "Profitable months", "percent", Yardstick(60.0, 50.0)),
)


def build_strength(
    *,
    results_net: Sequence[float],
    r_values: Sequence[float],
    moments: Sequence[datetime | None],
    opened: datetime | None,
    equity: float,
    cagr: float | None,
    max_drawdown_pct: float | None,
    monthly_net: Sequence[float],
    total_cost: float | None,
) -> dict[str, Any]:
    """The scorecard, the rolling edge and the bootstrap.

    *pnls* and *moments* are in the order the P&L was realised, one entry per
    trade; *r_values* is in the same order without the trades that had no stop.
    """
    daily_figures = _daily_ratios(results_net, moments, opened, equity)
    values: dict[str, float | None] = {
        **_edge(results_net, r_values, total_cost),
        "cagr": cagr,
        "sharpe": daily_figures["sharpe"],
        "sortino": daily_figures["sortino"],
        "calmar": _ratio(cagr, max_drawdown_pct),
        "recovery": _ratio(sum(results_net), _drawdown_amount(results_net))
        if results_net
        else None,
        "gain_to_pain": _ratio(
            sum(monthly_net), abs(sum(amount for amount in monthly_net if amount < 0))
        ),
        "max_drawdown_pct": max_drawdown_pct if results_net else None,
        "ulcer": daily_figures["ulcer"],
        "underwater_share": daily_figures["underwater_share"],
        **_reliability(results_net, r_values),
        "winning_months": (
            100.0 * sum(1 for amount in monthly_net if amount > 0) / len(monthly_net)
            if monthly_net
            else None
        ),
    }
    score_rows = [
        {
            "key": row_key,
            "group": row_group,
            "label": row_label,
            "kind": row_format,
            "value": _rounded(values[row_key]),
            "verdict": yardstick.verdict(values[row_key]) if yardstick else None,
            "yardstick": yardstick.describe(UNITS.get(row_format, ""))
            if yardstick
            else "context, no verdict",
        }
        for row_key, row_group, row_label, row_format, yardstick in SCORECARD
    ]
    return {
        "available": bool(results_net),
        "rows": score_rows,
        "counts": {
            verdict: sum(1 for score_row in score_rows if score_row["verdict"] == verdict)
            for verdict in ("strong", "fair", "weak")
        },
        "small_sample": len(results_net) < 30,
        "underwater_days": daily_figures["underwater_days"],
        "rolling": _rolling(r_values),
        "bootstrap": _bootstrap(results_net, equity),
    }


# ── Edge ──────────────────────────────────────────────────────────────


def _edge(
    results_net: Sequence[float], r_values: Sequence[float], total_cost: float | None
) -> dict[str, float | None]:
    winners = [amount for amount in results_net if amount > 0]
    losers = [abs(amount) for amount in results_net if amount < 0]
    payoff = statistics.fmean(winners) / statistics.fmean(losers) if winners and losers else None
    margin = kelly_share = None
    if payoff is not None:
        # Over the decided trades: a breakeven trade neither wins nor loses, and
        # counting it as a loss would put the breakeven point where it is not.
        win_share = len(winners) / (len(winners) + len(losers))
        margin = 100.0 * (win_share - 1.0 / (1.0 + payoff))
        kelly_share = 100.0 * (win_share - (1.0 - win_share) / payoff)
    return {
        "expectancy_r": statistics.fmean(r_values) if r_values else None,
        "profit_factor": _ratio(sum(winners), sum(losers)),
        "payoff": payoff,
        "win_rate_margin": margin,
        "kelly": kelly_share,
        # How many times the costs could be charged before nothing is left.
        "cost_headroom": _ratio(sum(results_net) + total_cost, total_cost) if total_cost else None,
    }


# ── Reliability ───────────────────────────────────────────────────────


def _reliability(
    results_net: Sequence[float], r_values: Sequence[float]
) -> dict[str, float | None]:
    ordered = sorted(results_net)
    net_pnl = sum(results_net)
    best_count = math.ceil(0.05 * len(ordered))
    return {
        "trade_count": float(len(results_net)),
        "sqn": _system_quality(r_values),
        "psr": _probabilistic_sharpe(
            r_values if len(r_values) == len(results_net) else results_net
        ),
        "linearity": _linearity(results_net),
        "without_best": (
            100.0 * sum(ordered[: len(ordered) - best_count]) / net_pnl if net_pnl > 0 else None
        ),
        "late_edge": _late_edge(r_values),
        "tail_loss_r": _shortfall(r_values),
        "tail_ratio": _tail_ratio(results_net),
    }


def _system_quality(r_values: Sequence[float]) -> float | None:
    spread = _deviation(r_values)
    if spread is None:
        return None
    return math.sqrt(min(len(r_values), SQN_TRADE_CAP)) * statistics.fmean(r_values) / spread


def _probabilistic_sharpe(results: Sequence[float]) -> float | None:
    """Chance, in percent, that the true per-trade Sharpe is above zero.

    Bailey and Lopez de Prado's correction: fat tails and a negative skew widen
    the error of a Sharpe ratio, so the same ratio proves less with them.
    """
    spread = _deviation(results)
    if spread is None or len(results) < BOOTSTRAP_MIN_TRADES:
        return None
    average = statistics.fmean(results)
    population = statistics.pstdev(results)
    skewness = statistics.fmean([((amount - average) / population) ** 3 for amount in results])
    kurtosis = statistics.fmean([((amount - average) / population) ** 4 for amount in results])
    sharpe = average / spread
    variance = 1.0 - skewness * sharpe + (kurtosis - 1.0) / 4.0 * sharpe**2
    if variance <= 0:
        return None
    z_score = sharpe * math.sqrt(len(results) - 1) / math.sqrt(variance)
    return 100.0 * statistics.NormalDist().cdf(z_score)


def _linearity(results_net: Sequence[float]) -> float | None:
    """R² of the equity curve against a straight line, signed by its slope.

    Signed because a steady loser is as straight as a steady winner.
    """
    if len(results_net) < 3:
        return None
    balance = np.cumsum([0.0, *results_net]).tolist()
    try:
        fitted = statistics.correlation(range(len(balance)), balance)
    except statistics.StatisticsError:
        return None
    return math.copysign(fitted**2, fitted)


def _late_edge(r_values: Sequence[float]) -> float | None:
    """Expectancy of the later half as a percentage of the earlier half's."""
    middle_band = len(r_values) // 2
    if middle_band < BOOTSTRAP_MIN_TRADES:
        return None
    early_mean = statistics.fmean(r_values[:middle_band])
    if early_mean <= 0:
        return None
    return 100.0 * statistics.fmean(r_values[middle_band:]) / early_mean


def _shortfall(r_values: Sequence[float]) -> float | None:
    """Mean of the worst 5% of trades, at least one of them."""
    if not r_values:
        return None
    return statistics.fmean(sorted(r_values)[: math.ceil(0.05 * len(r_values))])


def _tail_ratio(results_net: Sequence[float]) -> float | None:
    if len(results_net) < 20:
        return None
    lower_tail, upper_tail = np.percentile(results_net, [5, 95])
    return float(upper_tail / -lower_tail) if lower_tail < 0 else None


# ── Risk over time ────────────────────────────────────────────────────


def _daily_ratios(
    results_net: Sequence[float],
    moments: Sequence[datetime | None],
    opened: datetime | None,
    equity: float,
) -> dict[str, float | None]:
    """Sharpe, Sortino, Ulcer and time under water from a daily balance."""
    undefined: dict[str, float | None] = dict.fromkeys(
        ("sharpe", "sortino", "ulcer", "underwater_share", "underwater_days")
    )
    if (
        not results_net
        or opened is None
        or equity <= 0
        or any(moment is None for moment in moments)
    ):
        return undefined

    by_date: dict[Any, float] = {}
    for moment, amount in zip(moments, results_net, strict=True):
        by_date[moment.date()] = by_date.get(moment.date(), 0.0) + amount
    first_date, last_date = opened.date(), max(by_date)
    day_count = (last_date - first_date).days + 1

    returns: list[float] = []
    drawdowns: list[float] = []
    balance = highest = equity
    for offset in range(day_count):
        change = by_date.get(first_date + timedelta(days=offset), 0.0)
        returns.append(change / equity)
        balance += change
        highest = max(highest, balance)
        drawdowns.append(100.0 * (highest - balance) / highest)

    average = statistics.fmean(returns)
    spread = _deviation(returns)
    downside = math.sqrt(statistics.fmean([min(amount, 0.0) ** 2 for amount in returns]))
    underwater = _longest_underwater(results_net, moments, opened, equity)
    span_days = max((moments[-1] - opened).total_seconds() / 86400.0, 1.0)
    # Only the annualised ratios need a history; a fall is a fall on day three.
    annualise = math.sqrt(365.0) if day_count >= MIN_DAILY_SPAN else None
    return {
        "sharpe": average / spread * annualise if annualise and spread else None,
        "sortino": average / downside * annualise if annualise and downside else None,
        "ulcer": math.sqrt(statistics.fmean([amount**2 for amount in drawdowns])),
        "underwater_days": round(underwater, 1),
        "underwater_share": 100.0 * underwater / span_days,
    }


def _longest_underwater(
    results_net: Sequence[float],
    moments: Sequence[datetime | None],
    opened: datetime,
    equity: float,
) -> float:
    """Days of the longest stretch from an equity peak to the next new peak.

    A stretch still open at the last trade counts up to it.
    """
    balance = highest = equity
    peak_at = opened
    longest = 0.0
    underwater_now = False
    for amount, moment in zip(results_net, moments, strict=True):
        balance += amount
        underwater_now = underwater_now or balance < highest
        if underwater_now:
            longest = max(longest, (moment - peak_at).total_seconds() / 86400.0)
        if balance >= highest:
            highest, peak_at, underwater_now = balance, moment, False
    return longest


def _drawdown_amount(results_net: Sequence[float]) -> float:
    balance = highest = deepest = 0.0
    for amount in results_net:
        balance += amount
        highest = max(highest, balance)
        deepest = max(deepest, highest - balance)
    return deepest


# ── Rolling edge and bootstrap ────────────────────────────────────────


def _rolling(r_values: Sequence[float]) -> dict[str, Any]:
    """Expectancy over a moving window of trades: is the edge fading?"""
    window = min(50, max(BOOTSTRAP_MIN_TRADES, len(r_values) // 5))
    if len(r_values) < 2 * window:
        return {"available": False, "window": window, "points": []}
    running = np.cumsum([0.0, *r_values])
    window_means = (running[window:] - running[:-window]) / window
    return {
        "available": True,
        "window": window,
        "points": [
            {"x": position + window, "value": round(float(amount), 4)}
            for position, amount in enumerate(window_means)
        ],
    }


def _bootstrap(results_net: Sequence[float], equity: float) -> dict[str, Any]:
    """Re-run the account on trades drawn at random from this run's own.

    Drawing with replacement keeps the distribution of results and discards
    their order, so it prices luck in the sequence and in which trades turned
    up. It cannot price clustering: losses that arrive together because one
    regime caused them are spread out, which makes the tail optimistic.
    """
    if len(results_net) < BOOTSTRAP_MIN_TRADES or equity <= 0:
        return {"available": False}
    run_count = max(100, min(BOOTSTRAP_RUNS, BOOTSTRAP_CELLS // len(results_net)))
    generator = np.random.default_rng(BOOTSTRAP_SEED)
    drawn_results = generator.choice(
        np.asarray(results_net, dtype=float), size=(run_count, len(results_net))
    )
    balances = np.concatenate(
        [np.full((run_count, 1), equity), equity + np.cumsum(drawn_results, axis=1)], axis=1
    )
    running_peaks = np.maximum.accumulate(balances, axis=1)
    drawdowns = (100.0 * (running_peaks - balances) / running_peaks).max(axis=1)
    final_pnl = balances[:, -1] - equity
    lowest = balances.min(axis=1)

    actual = np.cumsum([0.0, *results_net])
    kept_steps = np.unique(
        np.linspace(0, len(results_net), min(FAN_POINTS, len(results_net) + 1)).astype(int)
    )
    lower_band, middle_band, upper_band = np.percentile(
        balances[:, kept_steps] - equity, [5, 50, 95], axis=0
    )
    return {
        "available": True,
        "runs": run_count,
        "drawdown_median": _rounded(float(np.percentile(drawdowns, 50))),
        "drawdown_p95": _rounded(float(np.percentile(drawdowns, 95))),
        "final_p5": _rounded(float(np.percentile(final_pnl, 5))),
        "final_median": _rounded(float(np.percentile(final_pnl, 50))),
        "loss_chance": _rounded(100.0 * float((final_pnl <= 0).mean())),
        "halving_chance": _rounded(100.0 * float((lowest <= equity / 2.0).mean())),
        "fan": [
            {
                "x": int(kept_steps[position]),
                "low": round(float(lower_band[position]), 4),
                "middle": round(float(middle_band[position]), 4),
                "high": round(float(upper_band[position]), 4),
                "actual": round(float(actual[kept_steps[position]]), 4),
            }
            for position in range(len(kept_steps))
        ],
    }


# ── Small helpers ─────────────────────────────────────────────────────


def _deviation(values: Sequence[float]) -> float | None:
    """Sample standard deviation, or ``None`` where a ratio over it is noise."""
    if len(values) < 2:
        return None
    spread = statistics.stdev(values)
    return spread if spread > 1e-12 else None


def _ratio(numerator: float | None, denominator: float | None) -> float | None:
    return numerator / denominator if numerator is not None and denominator else None


def _rounded(amount: float | None) -> float | None:
    return None if amount is None or not math.isfinite(amount) else round(amount, 4)
