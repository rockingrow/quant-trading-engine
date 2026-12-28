"""High-level backtest orchestration used by both the CLI and the API."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

from qte_backtest.costs import CostProfiles, resolve_costs
from qte_backtest.data_store import load_history
from qte_backtest.db import BacktestRepository
from qte_backtest.doc_reference import record_report
from qte_backtest.execution import CostModel
from qte_backtest.replay import BacktestEngine
from qte_backtest.report import BacktestReport, build_report
from qte_shared.config import settings
from qte_shared.logging_setup import get_logger
from qte_shared.strategies.mapping import SymbolMapping
from qte_shared.strategies.plugin_loader import StrategyLoader
from qte_shared.strategies.signal_factory import BracketPolicy
from qte_shared.strategies.sizing import PositionSizer
from qte_shared.strategies.strategy_settings import resolve_weekend_flat

log = get_logger(__name__)


@dataclass(slots=True)
class BacktestRequest:
    strategy: str
    symbol: str
    timeframe: str
    #: The parquet to replay, named outright. See
    #: :func:`qte_backtest.data_store.load_history` for why it is not derived.
    history_file: Path
    start: datetime | None = None
    end: datetime | None = None
    params: dict[str, Any] = field(default_factory=dict)
    #: Fill costs, ``None`` for "not stated" — which is what lets the cost
    #: profile for this symbol win over the account-wide fallback. A number
    #: here is the operator overriding both, for this run only. See
    #: :mod:`qte_backtest.costs` for the whole order of precedence.
    spread: float | None = None
    slippage: float | None = None
    commission_per_unit: float | None = None
    #: Which account type to price this run at — a profile in
    #: :attr:`~qte_shared.config.AccountSettings.costs_file`. ``None`` takes
    #: the file's ``default_profile``, then ``QTE_ACCOUNT__COST_PROFILE``.
    cost_profile: str | None = None
    #: The profile file itself, when a caller wants one other than the
    #: configured ``QTE_ACCOUNT__COSTS_FILE``.
    costs_file: Path | None = None
    contract_size: float = field(default_factory=lambda: settings.account.contract_size)
    #: Fallback size for an entry the risk sizer could not size (no stop).
    quantity: float = 1.0
    starting_equity: float = field(default_factory=lambda: settings.account.capital)
    #: Percent of ``starting_equity`` risked per entry. ``None`` takes it from
    #: the mapping table's entry for this pair, then from
    #: ``QTE_ACCOUNT__RISK_PERCENT``.
    risk_percent: float | None = None
    #: Trade every entry at this risk level (1-5) instead of the pair's default,
    #: as a worker does whose owner picked it.
    risk_level: int | None = None
    persist: bool = False
    #: Where to write the machine-readable report. ``None`` skips writing it;
    #: the report object is built either way, because the diagnostics are worth
    #: having in the return value even when nothing lands on disk.
    report_dir: Path | None = None
    report_formats: tuple[str, ...] = ("json", "md", "html")
    report_include_signals: bool = True
    #: Point the strategy's concept document in the mounted strategy
    #: repository at the report this run writes — the auto-generated block at
    #: the bottom of ``docs/concepts/<strategy>.md``. Off when no report is
    #: written, since there would be nothing to point at. See
    #: :mod:`qte_backtest.doc_reference`.
    update_strategy_document: bool = True


async def run_backtest(
    request: BacktestRequest,
    *,
    strategies_dir: Path | None = None,
) -> BacktestReport:
    """Load the strategy and its history, replay it, and diagnose the outcome.

    Returns the :class:`~qte_backtest.report.BacktestReport` rather than the raw
    result: the diagnostics are the part a caller acts on, and building them is
    cheap enough that making it optional would only invite skipping it.
    """
    loader = StrategyLoader(strategies_dir or settings.engine.strategies_dir)
    # The mapping table is what pairs a strategy with a symbol *and* states the
    # risk it runs at there. Reading it here is what makes a backtest size its
    # trades the way the runner will — without it, `--param risk_percent=…` on
    # the command line would be the only way to reproduce production, and
    # forgetting it would silently measure a different book.
    params = {**_mapped_params(request), **request.params}
    # `find` rather than `load_one`: the replay needs the settings the mounted
    # repository declared beside the class — the weekend window the live runner
    # would enforce — or it would measure a strategy trading a Friday evening
    # the runner closes it out of.
    discovered = loader.find(request.strategy)
    # The pair's `use_weekend_flat`, if the mapping or `--param` set one, decides
    # whether that window is enforced — resolved exactly as the runner resolves it.
    weekend_flat = resolve_weekend_flat(discovered.settings.weekend_flat, params)
    strategy = discovered.instantiate(params)

    frame = load_history(
        request.history_file,
        request.symbol,
        request.timeframe,
        request.start,
        request.end,
    )
    log.info(
        "Replaying %s on %s %s — %d bars from %s",
        strategy.name,
        request.symbol,
        request.timeframe,
        len(frame),
        request.history_file,
    )

    # What this symbol costs to trade, from the operator's cost profile rather
    # than from one account-wide number — the flags still win, for a run that
    # deliberately prices something else. See :mod:`qte_backtest.costs`.
    costs = resolve_costs(
        request.symbol,
        profiles=CostProfiles.load(request.costs_file or settings.account.costs_file),
        profile=request.cost_profile or settings.account.cost_profile,
        flags={
            "spread": request.spread,
            "slippage": request.slippage,
            "commission_per_unit": request.commission_per_unit,
        },
    )

    engine = BacktestEngine(
        strategy,
        symbol=request.symbol,
        timeframe=request.timeframe,
        costs=CostModel(
            spread=costs.spread,
            slippage=costs.slippage,
            commission_per_unit=costs.commission_per_unit,
            contract_size=request.contract_size,
        ),
        starting_equity=request.starting_equity,
        bracket=BracketPolicy(),
        default_quantity=request.quantity,
        sizer=PositionSizer.from_settings(params, risk_percent=request.risk_percent).replace(
            capital=request.starting_equity, contract_size=request.contract_size
        ),
        weekend_flat=weekend_flat,
        risk_level=request.risk_level,
    )
    result = engine.run(frame)
    report = build_report(result, cost_origin=costs.origin)

    critical = report.severity_counts()["critical"]
    if critical:
        log.warning(
            "%s finished with %d critical finding(s) — treat its metrics as unproven: %s",
            result.strategy,
            critical,
            ", ".join(f.code for f in report.findings if f.severity == "critical"),
        )

    if request.report_dir is not None:
        written = report.write(
            request.report_dir,
            formats=request.report_formats,
            include_signals=request.report_include_signals,
        )
        if request.update_strategy_document:
            record_report(report, written)

    if request.persist and settings.postgres.enabled:
        run_id = await BacktestRepository().record_backtest(
            strategy=result.strategy,
            symbol=result.symbol,
            timeframe=result.timeframe,
            period_start=result.metrics.period_start,
            period_end=result.metrics.period_end,
            params=result.params,
            metrics={
                **result.metrics.to_dict(),
                # Null for the pair's own bracket; else this run traded another one.
                "risk_level": result.risk_level,
                "diagnostics": [finding.to_dict() for finding in report.findings],
            },
            trades=result.trades_as_rows(),
        )
        log.info("Backtest persisted run_id=%s", run_id)

    return report


def _mapped_params(request: BacktestRequest) -> dict[str, Any]:
    """This pair's parameters from ``config/strategies_mapping.toml``, if any.

    The strategy's ``[strategies.<name>]`` defaults, with this pair's
    ``[symbols.<symbol>.params.<name>]`` overrides merged on top — the same two
    layers the runner applies, so a backtest measures the book that is actually
    configured. A missing table is normal — a fresh clone has none — and an
    unmapped pair is normal too: backtesting a symbol before deciding to trade
    it is the usual order of events. Both mean "no overrides", not an error.
    """
    mapping = SymbolMapping.load(settings.engine.mapping_file)
    if not mapping:
        return {}
    mapped = {
        **mapping.defaults_for(request.strategy),
        **mapping.params_for(request.symbol, request.strategy),
    }
    if mapped:
        log.info(
            "Applying %s overrides from %s for %s/%s",
            ", ".join(sorted(mapped)),
            mapping.source,
            request.symbol,
            request.strategy,
        )
    return mapped
