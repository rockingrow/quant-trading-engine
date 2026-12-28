"""``qte-backtest`` CLI — download history, replay a strategy over it, draw the report."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from datetime import UTC, date, datetime
from pathlib import Path

from qte_backtest.doc_reference import (
    BEGIN_MARKER,
    concept_documents,
    reference_from_report_file,
    update_concept_document,
)
from qte_backtest.downloader import DownloadRequest, HistoryDownloader
from qte_backtest.runner import BacktestRequest, run_backtest
from qte_backtest.visualize import render_html
from qte_shared.config import market_data_plan, provider_market_data_plan, settings
from qte_shared.interfaces.market_data import Capability
from qte_shared.logging_setup import configure_logging, get_logger
from qte_shared.market_data_plan import SymbolFeed
from qte_shared.providers import create_provider
from qte_shared.strategies.risk_levels import RISK_LEVELS

log = get_logger(__name__)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="qte-backtest", description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    download = subparsers.add_parser("download", help="Fetch provider history into parquet")
    download.add_argument(
        "--symbol",
        action="append",
        default=None,
        help="Repeatable; defaults to the symbols in the market-data plan",
    )
    download.add_argument(
        "--timeframe",
        action="append",
        default=None,
        help="Repeatable; defaults to the timeframes each planned symbol asks for",
    )
    download.add_argument("--start", type=_as_date, default=None, help="YYYY-MM-DD")
    download.add_argument("--end", type=_as_date, default=None, help="YYYY-MM-DD")
    download.add_argument(
        "--market",
        choices=["fx", "crypto"],
        default=None,
        help="Required for --symbol targets that are not in the market-data plan",
    )
    download.add_argument(
        "--provider",
        default=None,
        help="Whose history to fetch; required when QTE_MARKET_DATA__PROVIDER lists several",
    )
    download.add_argument(
        "--replace",
        action="store_true",
        help="Overwrite the parquet instead of merging into it (discards bars outside the range)",
    )

    run = subparsers.add_parser("run", help="Replay a strategy over stored history")
    run.add_argument("--strategy", required=True)
    run.add_argument("--symbol", required=True)
    run.add_argument("--timeframe", required=True)
    run.add_argument(
        "--file",
        dest="history_file",
        required=True,
        type=Path,
        help="The parquet to replay, e.g. data/parquet/tiingo/XAUUSD_M15.parquet",
    )
    run.add_argument("--start", type=_as_datetime, default=None)
    run.add_argument("--end", type=_as_datetime, default=None)
    run.add_argument(
        "--quantity",
        type=float,
        default=1.0,
        help="Fallback size for an entry the risk sizer cannot size (no stop)",
    )
    # These three default to None, not to QTE_ACCOUNT__*: a flag that carried
    # the account's number could not be told from one the operator typed, and
    # would outrank this symbol's cost profile without anyone asking it to.
    run.add_argument(
        "--spread",
        type=float,
        default=None,
        help="Full bid/ask distance in price units. Overrides the cost profile "
        "for this run (default: this symbol's profile, then QTE_ACCOUNT__SPREAD)",
    )
    run.add_argument(
        "--slippage",
        type=float,
        default=None,
        help="Added on top of half the spread, each side (default: this symbol's "
        "profile, then QTE_ACCOUNT__SLIPPAGE)",
    )
    run.add_argument(
        "--commission",
        type=float,
        default=None,
        help="Per unit, charged each side (default: this symbol's profile, then "
        "QTE_ACCOUNT__COMMISSION_PER_UNIT)",
    )
    run.add_argument(
        "--cost-profile",
        default=None,
        metavar="NAME",
        help="Which account type to price the fills at — a profile in "
        "config/costs.toml, e.g. exness_standard or exness_zero "
        "(default: that file's default_profile, then QTE_ACCOUNT__COST_PROFILE)",
    )
    run.add_argument("--contract-size", type=float, default=settings.account.contract_size)
    run.add_argument(
        "--equity",
        type=float,
        default=settings.account.capital,
        help="Starting capital, and what entries are risk-sized against "
        "(default: QTE_ACCOUNT__CAPITAL)",
    )
    run.add_argument(
        "--risk-percent",
        type=float,
        default=None,
        help="Percent of --equity risked per entry. Defaults to this pair's "
        "risk_percent in config/strategies_mapping.toml, then QTE_ACCOUNT__RISK_PERCENT",
    )
    run.add_argument(
        "--risk-level",
        type=int,
        choices=RISK_LEVELS,
        default=None,
        help="Trade every entry at this risk level instead of the pair's default: "
        "another stop, targets and size, as a worker with that level does. An entry "
        "too small for the level at --equity counts as rejected. The strategy sees "
        "the level's fills, where live it sees the default's",
    )
    run.add_argument("--persist", action="store_true", help="Write the run into Postgres")
    run.add_argument(
        "--report",
        nargs="?",
        const="",
        default=None,
        metavar="DIR",
        help="Write the machine-readable report (default dir: QTE_ENGINE__REPORTS_DIR)",
    )
    run.add_argument(
        "--report-format",
        default="json,md,html",
        help="Comma-separated: json, md, html (default: json,md,html)",
    )
    run.add_argument(
        "--no-report-signals",
        action="store_true",
        help="Omit the emitted broker payloads from the JSON report",
    )
    run.add_argument(
        "--chart",
        action="store_true",
        help=(
            "Also write the interactive HTML dashboard — already in the default "
            "--report-format; adds html back to an explicit list that left it out"
        ),
    )
    run.add_argument(
        "--no-doc-reference",
        action="store_true",
        help=(
            "Leave the auto-generated 'Latest artefacts' block at the bottom of "
            "docs/concepts/<strategy>.md alone; by default a reporting run "
            "rewrites it to point at the report it just wrote"
        ),
    )
    run.add_argument(
        "--param",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="Repeatable strategy parameter override",
    )
    reference = subparsers.add_parser(
        "doc-reference",
        help="Refresh the auto-generated artefact block in the strategy concept documents",
    )
    reference.add_argument(
        "--strategy",
        default=None,
        help="Only this alias (default: every mounted strategy that has a document)",
    )
    reference.add_argument(
        "--report",
        type=Path,
        default=None,
        metavar="JSON",
        help=(
            "Fill the block from a report written earlier; without it the block "
            "is only created, saying no replay has been recorded yet"
        ),
    )

    chart = subparsers.add_parser(
        "chart", help="Render a report JSON into an interactive HTML dashboard"
    )
    chart.add_argument("report", type=Path, help="A *.json report written by `run --report`")
    chart.add_argument(
        "--out",
        type=Path,
        default=None,
        metavar="FILE",
        help="Where to write the page (default: the report's name with .html)",
    )
    chart.add_argument("--title", default=None, help="Override the page heading")
    return parser


async def _download(args: argparse.Namespace) -> None:
    provider = create_provider(_download_provider(args), capability=Capability.HISTORY)
    downloader = HistoryDownloader(provider=provider)
    for symbol, timeframe, market in _download_targets(args):
        await downloader.download(
            DownloadRequest(
                symbol=symbol,
                timeframe=timeframe,
                start=args.start,
                end=args.end,
                market=market,
            ),
            replace=args.replace,
        )


def _download_provider(args: argparse.Namespace) -> str:
    """``--provider``, or the only configured provider when it is omitted."""
    requested = (getattr(args, "provider", None) or "").strip().lower()
    if requested:
        return requested
    providers = settings.market_data.providers
    if len(providers) > 1:
        raise SystemExit(
            f"qte-backtest download: QTE_MARKET_DATA__PROVIDER lists {len(providers)} "
            f"providers ({', '.join(providers)}); pass --provider to pick one"
        )
    return providers[0]


def _planned_feeds(plan, provider_name: str, *, configured: bool) -> list[SymbolFeed]:
    """The plan's subscriptions that *provider_name* feeds.

    A configured provider's are resolved like ingestion's, overrides included,
    and filtered to its own symbols. A provider named on the command line but
    not configured has only its own plan file, taken as written.
    """
    if not configured:
        return list(plan.feeds)
    subscriptions = settings.engine.resolve_subscriptions(
        plan, settings.market_stream.market_overrides
    )
    return [feed for feed in subscriptions if feed.provider in ("", provider_name)]


def _download_targets(args: argparse.Namespace) -> list[tuple[str, str, str]]:
    """Which (symbol, timeframe, market) triples to fetch.

    With no flags this is the market-data plan itself, pair for pair: fetching
    the cross product of every symbol with every timeframe would ask the vendor
    for bars nothing subscribes to, and on a rate-limited plan those requests
    come out of the ones that matter. A flag drops back to the cross product,
    because then the operator has said exactly what they want.

    The plan carries each symbol's market; a target off the plan has none, so
    ``--market`` is required rather than guessed. With several providers the
    plan is the downloading provider's own: another vendor's symbols are not
    this one's to fetch.
    """
    provider_name = _download_provider(args)
    configured = provider_name in settings.market_data.providers
    plan = market_data_plan() if configured else provider_market_data_plan(provider_name)
    if not args.symbol and not args.timeframe and plan:
        return [
            (feed.symbol, timeframe, args.market or feed.market)
            for feed in _planned_feeds(plan, provider_name, configured=configured)
            for timeframe in feed.timeframes
        ]
    if args.market is None:
        raise SystemExit(
            "qte-backtest download: --market fx|crypto is required for --symbol targets "
            "that are not in the market-data plan"
        )
    return [
        (symbol, timeframe, args.market)
        for symbol in (args.symbol or settings.engine.symbols)
        for timeframe in (args.timeframe or settings.engine.timeframes)
    ]


async def _run(args: argparse.Namespace) -> None:
    report_dir = None
    if args.report is not None:
        report_dir = Path(args.report) if args.report else settings.engine.reports_dir

    report = await run_backtest(
        BacktestRequest(
            strategy=args.strategy,
            symbol=args.symbol,
            timeframe=args.timeframe,
            history_file=args.history_file,
            start=args.start,
            end=args.end,
            params=_parse_params(args.param),
            spread=args.spread,
            slippage=args.slippage,
            commission_per_unit=args.commission,
            cost_profile=args.cost_profile,
            contract_size=args.contract_size,
            quantity=args.quantity,
            starting_equity=args.equity,
            risk_percent=args.risk_percent,
            risk_level=args.risk_level,
            persist=args.persist,
            report_dir=report_dir,
            report_formats=_report_formats(args),
            report_include_signals=not args.no_report_signals,
            update_strategy_document=not args.no_doc_reference,
        )
    )
    print()
    print(report.result.report())
    print()
    _print_findings(report)


def _report_formats(args: argparse.Namespace) -> tuple[str, ...]:
    formats = [fmt.strip() for fmt in args.report_format.split(",") if fmt.strip()]
    if args.chart and "html" not in formats:
        formats.append("html")
    return tuple(formats)


def _doc_reference(args: argparse.Namespace) -> None:
    """Create or refresh the machine-owned block in the concept documents.

    A reporting replay does this by itself. This command exists for the two
    cases a replay does not cover: seeding the block into a document that has
    never had one, and pointing a document at a report that was written before
    the block existed.
    """
    documents = concept_documents()
    if not documents:
        raise SystemExit(
            f"No concept document found under {settings.engine.strategies_dir}"
            "/*/docs/concepts/. Is the strategy repository mounted?"
        )

    if args.report is not None:
        try:
            reference = reference_from_report_file(args.report)
        except ValueError as refusal:
            raise SystemExit(str(refusal)) from None
        if args.strategy and args.strategy != reference.strategy:
            raise SystemExit(f"{args.report} reports {reference.strategy}, not {args.strategy}")
        written = update_concept_document(reference.strategy, reference, documents=documents)
        if written is None:
            raise SystemExit(f"No concept document found for {reference.strategy}")
        print(f"Updated {written} → {reference.strategy}")
        return

    targets = [args.strategy] if args.strategy else sorted(documents)
    for alias in targets:
        if alias not in documents:
            raise SystemExit(f"No concept document found for {alias}")
        # Seeding only: a block that already names a replay is left as it is,
        # or this command would throw away what the last run recorded.
        if BEGIN_MARKER in documents[alias].read_text(encoding="utf-8"):
            print(f"Kept    {documents[alias]} → {alias}")
            continue
        written = update_concept_document(alias, None, documents=documents)
        if written is not None:
            print(f"Seeded  {written} → {alias}")


def _chart(args: argparse.Namespace) -> None:
    """Draw a report that already exists, without re-running anything.

    The replay is the expensive part and the JSON is the artefact, so rendering
    is a separate command rather than a flag you have to have remembered: a run
    from last month can be drawn today, and a report someone sent you can be
    drawn without its parquet history, its strategy, or this engine's config.
    """
    report = json.loads(args.report.read_text(encoding="utf-8"))
    if "trades" not in report or "metrics" not in report:
        raise SystemExit(
            f"{args.report} does not look like a qte-backtest report "
            "(no 'trades'/'metrics' block). Pass the JSON written by `run --report`."
        )
    destination = args.out or args.report.with_suffix(".html")
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(render_html(report, title=args.title), encoding="utf-8")
    size = destination.stat().st_size / 1024
    print(f"Wrote {destination} ({size:,.0f} KB) — open it in a browser")


def _print_findings(report) -> None:
    """Surface the diagnostics on the terminal, not only in the file.

    A report nobody opens is a report nobody acts on, and the critical findings
    are exactly the ones that decide whether the numbers just printed mean
    anything.
    """
    if not report.findings:
        print("Diagnostics       no findings")
        print()
        return

    counts = report.severity_counts()
    summary = ", ".join(f"{count} {name}" for name, count in counts.items() if count)
    print(f"Diagnostics       {summary}")
    for finding in report.findings:
        print(f"  [{finding.severity.upper():<8}] {finding.code}: {finding.title}")
        print(f"             → {finding.suggestion}")
    print()


def _parse_params(pairs: list[str]) -> dict[str, object]:
    """Parse ``--param key=value`` with light type coercion."""
    params: dict[str, object] = {}
    for pair in pairs:
        key, _, raw = pair.partition("=")
        if not key or not _:
            raise SystemExit(f"--param expects KEY=VALUE, got {pair!r}")
        params[key.strip()] = _coerce(raw.strip())
    return params


def _coerce(raw: str) -> object:
    lowered = raw.lower()
    if lowered in ("true", "false"):
        return lowered == "true"
    if lowered in ("none", "null", ""):
        return None
    try:
        return int(raw)
    except ValueError:
        pass
    try:
        return float(raw)
    except ValueError:
        return raw


def _as_date(raw: str) -> date:
    return datetime.strptime(raw, "%Y-%m-%d").date()


def _as_datetime(raw: str) -> datetime:
    return datetime.strptime(raw, "%Y-%m-%d").replace(tzinfo=UTC)


def _widen_console() -> None:
    """Let the report's box drawing survive a legacy console code page.

    Windows terminals still default to cp1252, which has no ``─`` and no ``→``.
    The replay itself is fine; it is the final ``print`` that raises, so a run
    that took ten minutes dies at the last line with its numbers already
    computed and nowhere to go. Replacement characters are a far better outcome
    than that, and on a UTF-8 console nothing changes.
    """
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")


def main() -> None:
    _widen_console()
    configure_logging()
    args = build_parser().parse_args()
    if args.command == "download":
        asyncio.run(_download(args))
    elif args.command == "run":
        asyncio.run(_run(args))
    elif args.command == "doc-reference":
        _doc_reference(args)
    else:
        _chart(args)


if __name__ == "__main__":
    main()
