"""``qte-control`` — the operator's switch for a running engine.

This is what is left of the control plane after the HTTP gateway was removed,
and it is smaller for a reason: the only control that genuinely needed to reach
a *running* process is shadow mode — plus ``owner``, for the claim a service
that is no longer running can leave behind. Everything else the API used to serve —
listing strategies, reading the audit trail, running a backtest — is either a
CLI command already or a SQL query, and neither of those needs a web service
kept alive to answer it.

``status`` changes nothing: it asks every link the engine depends on and
prints one line each — see :mod:`qte_strategy_engine.connectivity`.

``demo-signal`` changes nothing a trade depends on either: it drives a mounted
strategy over synthetic data until it enters, builds the payload through the
live factory and publishes it on the broker's demo subject, which reaches the
broker's Telegram notification and no worker — see
:mod:`qte_strategy_engine.demo_signal`.

``demo-chart`` fakes one position over synthetic bars and sends its entry and
exit charts: a PNG pair in ``data/chart_png/``, a DEMO card with the chart
replied and then replaced in QTE's chats, and the same cycle on the broker's
demo and chart subjects — see :mod:`qte_strategy_engine.demo_chart`.

The execution namespace selects paper or live at startup. Shadow mode pauses
live delivery without converting broker positions into simulated ones. Its
control message travels on the namespace-qualified NATS control subject.

The flag is written to Redis first and broadcast second. A runner that starts
*after* the broadcast reads Redis on boot, so it comes up in the mode you last
chose rather than whatever the environment file says.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import NoReturn

from nats.errors import NoRespondersError
from nats.errors import TimeoutError as NatsTimeoutError

from qte_shared.bus import NatsBus, Subjects, is_control_failure
from qte_shared.cache import RedisState
from qte_shared.config import settings
from qte_shared.db import EventRepository
from qte_shared.logging_setup import configure_logging, get_logger
from qte_strategy_engine import connectivity
from qte_strategy_engine.demo_chart import (
    EXIT_ACTIONS,
    SCENARIO_IN_CACHE,
    SCENARIO_OUT_OF_CACHE,
    render_report,
    run_demo_chart,
)
from qte_strategy_engine.demo_signal import run_demo

log = get_logger(__name__)


@dataclass(frozen=True, slots=True)
class ServiceClaim:
    """One service's ownership claim, as the ``owner`` command talks about it.

    ``service`` is the first part of the Redis key, which is also the name the
    refusing service prints; ``control_subject`` is where a ping would reach a
    process that still holds the claim.
    """

    service: str
    control_subject: Callable[[Subjects], str]
    cleared_event: str
    clear_command: str


SERVICE_CLAIMS: dict[str, ServiceClaim] = {
    "runner": ServiceClaim(
        service="runner",
        control_subject=lambda subjects: subjects.engine_control(),
        cleared_event="runner_owner_cleared",
        clear_command="make owner-clear YES=1",
    ),
    "ingestion": ServiceClaim(
        service="data-ingestion",
        control_subject=lambda subjects: subjects.ingestion_control(),
        cleared_event="ingestion_owner_cleared",
        clear_command="make owner-clear SERVICE=ingestion YES=1",
    ),
}


def claims_for(selection: str) -> list[ServiceClaim]:
    """The claims one ``--service`` value names; ``all`` is every one of them.

    ``status`` and ``check`` default to all of them deliberately. A deploy asks
    this before it rebuilds any container, and a check that read only the
    runner's key would pass while a stale ingestion claim refused every
    `data-ingestion` start.
    """
    if selection == "all":
        return list(SERVICE_CLAIMS.values())
    return [SERVICE_CLAIMS[selection]]


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="qte-control", description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    shadow = subparsers.add_parser(
        "shadow", help="Pause or resume delivery of signals to the broker"
    )
    shadow.add_argument(
        "state",
        choices=["on", "off", "status"],
        help="on = signals are built and audited but NOT sent; off = live; status = read it",
    )
    shadow.add_argument(
        "--yes",
        action="store_true",
        help="Skip the confirmation prompt when going live",
    )

    subparsers.add_parser("ping", help="Ask the running runners to identify themselves")
    subparsers.add_parser(
        "status",
        help="Check every link the engine depends on: Redis, Postgres, NATS, the runner, "
        "ingestion, the MT5 ingester and the broker",
    )

    owner = subparsers.add_parser(
        "owner", help="Inspect or clear a service ownership claim left by an unclean exit"
    )
    owner.add_argument(
        "operation",
        choices=["status", "check", "clear"],
        help="status = show who holds the claim; check = exit 1 when a claim is held that "
        "no process answers for; clear = remove a stale claim",
    )
    owner.add_argument(
        "--service",
        choices=[*SERVICE_CLAIMS, "all"],
        default="all",
        help="Which claim: the strategy runner's, ingestion's, or every one of them "
        "(the default). clear takes one service at a time",
    )
    owner.add_argument(
        "--yes",
        action="store_true",
        help="Skip the confirmation prompt when clearing",
    )

    demo = subparsers.add_parser(
        "demo-signal",
        help="Fire one open cycle per mounted strategy at the broker's demo subject "
        "(Telegram only — no worker ever sees it)",
    )
    demo.add_argument(
        "--strategy",
        help="Only this strategy; without it every mounted strategy is fired in turn",
    )
    demo.add_argument(
        "--symbol",
        help="Only this symbol; without it each strategy uses the first symbol it is mapped to",
    )

    chart = subparsers.add_parser(
        "demo-chart",
        help="Fake one position with synthetic bars and send its entry and exit charts "
        "(PNG, QTE's Telegram chats, the broker's demo + chart subjects)",
    )
    chart.add_argument("--symbol", default="XAUUSD", help="Symbol drawn (default XAUUSD)")
    chart.add_argument("--timeframe", default="M15", help="Timeframe drawn (default M15)")
    chart.add_argument("--side", choices=["LONG", "SHORT"], default="LONG")
    chart.add_argument(
        "--exit",
        dest="exit_action",
        choices=list(EXIT_ACTIONS),
        default="TP2",
        help="How the fake position closes (default TP2)",
    )
    chart.add_argument(
        "--scenario",
        choices=[SCENARIO_IN_CACHE, SCENARIO_OUT_OF_CACHE],
        default=SCENARIO_IN_CACHE,
        help="out-of-cache draws the exit as if the entry bar had left Redis",
    )
    chart.add_argument("--no-png", action="store_true", help="Do not write data/chart_png/")
    chart.add_argument("--no-telegram", action="store_true", help="Skip QTE's own chats")
    chart.add_argument("--no-broker", action="store_true", help="Skip the broker")
    chart.add_argument(
        "--pause", type=float, default=3.0, help="Seconds between the entry and the close"
    )
    return parser


async def _set_shadow_mode(enabled: bool) -> None:
    state_scope = settings.state_scope
    if not enabled and state_scope.is_paper:
        raise SystemExit(
            "Paper state cannot send broker orders; select QTE_STATE__MODE=live and restart"
        )
    if not enabled and settings.broker.force_shadow_mode:
        raise SystemExit("ALGO_BROKER__FORCE_SHADOW_MODE forbids disabling shadow mode")
    state = RedisState()
    try:
        await state.connect()
        await state.set_flag("shadow_mode", enabled)
    except Exception as exc:  # noqa: BLE001 - the CLI reports the failure to the operator
        # Refusing here is deliberate. If the flag cannot be stored, a runner
        # restarting later would silently come back in the *old* mode — and for
        # "off" that means going live again on its own. Better to fail loudly
        # and change nothing.
        _die(f"Could not reach Redis at {settings.redis.url} — nothing was changed.", exc)
    finally:
        await state.close()

    bus = NatsBus(name="qte-control")
    broadcast = False
    try:
        await bus.connect()
        await bus.publish(
            Subjects().engine_control(),
            {"action": "set_shadow_mode", "enabled": enabled},
        )
        broadcast = True
    except Exception as exc:  # noqa: BLE001 - the CLI reports the failure to the operator
        # The Redis write already happened, so the next runner to start will
        # honour it. Saying so is the difference between "not applied" and
        # "applied, but not to the process running right now".
        log.error("Stored the flag but could NOT broadcast it — NATS unreachable: %s", exc)
    finally:
        await bus.close()

    await EventRepository().record_event(
        service="qte-control",
        event="shadow_mode_changed",
        level="WARNING",
        payload={"enabled": enabled, "broadcast": broadcast},
    )

    print(f"State namespace: {state_scope.namespace}")
    if enabled and not state_scope.is_paper:
        print("Live delivery PAUSED; no paper positions are created in this namespace.")
    elif enabled:
        print("Shadow mode ON — signals are built and audited but will NOT reach the broker.")
    else:
        print("Shadow mode OFF — signals are going LIVE to the broker.")
    if not broadcast:
        print(
            "WARNING: NATS was unreachable. Runners refresh the stored flag before their "
            "next delivery and on periodic synchronization; use ping to check the running mode."
        )


async def _show_shadow_mode() -> None:
    state = RedisState()
    try:
        await state.connect()
        stored = await state.get_flag("shadow_mode", None)
    except Exception as exc:  # noqa: BLE001 - the CLI reports the failure to the operator
        _die(f"Could not reach Redis at {settings.redis.url}.", exc)
    finally:
        await state.close()

    if stored is not None and not isinstance(stored, bool):
        raise SystemExit("Persisted shadow_mode is invalid; runners refuse delivery")
    state_scope = settings.state_scope
    print(f"State namespace: {state_scope.namespace}")
    if state_scope.is_paper:
        print("Shadow mode is ON (paper), enforced by QTE_STATE__MODE.")
    elif settings.broker.force_shadow_mode:
        print("Live delivery is PAUSED, forced by ALGO_BROKER__FORCE_SHADOW_MODE.")
    elif stored is None:
        print(
            f"No stored flag; runners fall back to ALGO_BROKER__SHADOW_MODE="
            f"{settings.broker.shadow_mode}."
        )
    else:
        print(f"Live delivery is {'PAUSED' if stored else 'ENABLED'}.")


async def _ping() -> None:
    bus = NatsBus(name="qte-control")
    try:
        await bus.connect()
    except Exception as exc:  # noqa: BLE001 - the CLI reports the failure to the operator
        _die(f"Could not reach NATS at {settings.nats.url}.", exc)
    try:
        reply = await bus.request(Subjects().engine_control(), {"action": "ping"}, timeout=2.0)
        print(json.dumps(reply, indent=2))
        if is_control_failure(reply):
            raise SystemExit(1)
    except Exception as exc:
        print(f"No runner answered within 2s: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc
    finally:
        await bus.close()


class _Unverifiable(Exception):
    """A dependency was unreachable, so nothing about a claim could be ruled out.

    Raised rather than exited on, because what it means belongs to the caller:
    clearing a claim has to refuse, while the deploy pre-flight has no stale
    claim to report and must not block the deploy that brings the dependency
    back up.
    """


def _die_unverifiable(unverifiable: _Unverifiable) -> NoReturn:
    """Fail the way every other unreachable dependency here does."""
    _die(f"{unverifiable} — nothing was changed.", unverifiable.__cause__ or unverifiable)


async def _read_claim_holder(claim: ServiceClaim, redis_state: RedisState) -> str | None:
    try:
        await redis_state.connect()
        return await redis_state.service_owner(claim.service)
    except Exception as exc:
        raise _Unverifiable(f"Could not reach Redis at {settings.redis.url}") from exc


async def _show_claim_owner(claims: Sequence[ServiceClaim]) -> None:
    redis_state = RedisState()
    try:
        held = [(claim, await _read_claim_holder(claim, redis_state)) for claim in claims]
    except _Unverifiable as unverifiable:
        _die_unverifiable(unverifiable)
    finally:
        await redis_state.close()
    print(f"State namespace: {settings.state_scope.namespace}")
    for claim, holder in held:
        holder_shown = holder if holder is not None else f"none — no {claim.service} claim"
        print(f"Ownership key:   {redis_state.key(claim.service, 'owner')}")
        print(f"Holder:          {holder_shown}")


async def _answering_service(claim: ServiceClaim) -> dict | None:
    """The process that answers *claim*'s ping, or ``None`` when none does.

    An unreachable NATS is not "nothing is running": nothing can be verified
    through a bus that is down, so that case refuses instead of returning
    ``None``.
    """
    control_bus = NatsBus(name="qte-control")
    try:
        await control_bus.connect()
    except Exception as exc:
        raise _Unverifiable(
            f"Could not reach NATS at {settings.nats.url}, so no {claim.service} could be ruled out"
        ) from exc
    try:
        return await control_bus.request(
            claim.control_subject(Subjects()), {"action": "ping"}, timeout=2.0
        )
    except (NoRespondersError, NatsTimeoutError):
        return None
    except Exception as exc:
        # Anything else is a broken request, not an absent process.
        raise _Unverifiable(
            f"The {claim.service} ping failed, so no {claim.service} could be ruled out"
        ) from exc
    finally:
        await control_bus.close()


async def _check_claim_owner(claims: Sequence[ServiceClaim]) -> int:
    """Report a claim that nothing answers for, before a deploy rebuilds one.

    A deploy that rebuilds a service's image recreates its container, and the
    container instance token an automatic reclaim needs does not survive that.
    So a claim an unclean exit left behind refuses every new container, and the
    refusal surfaces as a crash loop minutes after the build began. Checking
    first turns that into one message naming the remedy — for every claim the
    stack takes, because a deploy rebuilds more than the runner.

    A claim whose process answers is the normal state mid-deploy: the container
    about to be replaced still owns the namespace. An unreachable dependency
    reports nothing and does not block — the deploy is what brings it back up.
    """
    namespace = settings.state_scope.namespace
    stale_claims = 0
    for claim in claims:
        redis_state = RedisState()
        try:
            holder = await _read_claim_holder(claim, redis_state)
        except _Unverifiable as unverifiable:
            print(f"{claim.service} ownership not checked: {unverifiable}")
            continue
        finally:
            await redis_state.close()
        if holder is None:
            continue
        try:
            answered = await _answering_service(claim)
        except _Unverifiable as unverifiable:
            print(f"{claim.service} ownership not checked: {unverifiable}")
            continue
        if answered is not None:
            continue
        print(
            f"The {claim.service} ownership claim for {namespace} is held by {holder}, and "
            f"no {claim.service} answers for it.\nThe next {claim.service} container will "
            "be refused until it is cleared. Confirm no process of it for this namespace is "
            f"left on any host, then:\n    {claim.clear_command}",
            file=sys.stderr,
        )
        stale_claims += 1
    return 1 if stale_claims else 0


async def _clear_claim_owner(claim: ServiceClaim, *, assume_yes: bool) -> None:
    """Remove a stale claim, and only a stale one.

    The claim never expires on purpose: a paused process that outlived a lease
    would resume beside its replacement. So this refuses while anything answers
    for the claim, asks before it deletes, and deletes only the holder it
    showed. One service at a time, because the operator confirms one key.
    """
    namespace = settings.state_scope.namespace
    redis_state = RedisState()
    try:
        holder = await _read_claim_holder(claim, redis_state)
        print(f"State namespace: {namespace}")
        print(f"Ownership key:   {redis_state.key(claim.service, 'owner')}")
        if holder is None:
            print(f"No {claim.service} claim is held; nothing to clear.")
            return
        print(f"Holder:          {holder}")

        answered = await _answering_service(claim)
        if answered is not None:
            print(json.dumps(answered, indent=2), file=sys.stderr)
            raise SystemExit(
                f"A {claim.service} answered the ping, so the claim is not stale. Stop it "
                "first; nothing was changed."
            )

        if not assume_yes:
            print(
                f"No {claim.service} answered the ping. A paused or hung process does not "
                "answer either: confirm yourself that no process of it for this namespace "
                "is left on any host before continuing."
            )
            # Off the event loop: the Redis connection opened above stays
            # serviced while the operator reads the warning.
            answer = await asyncio.to_thread(
                input, f"Type the namespace ({namespace}) to clear its claim: "
            )
            if answer.strip() != namespace:
                print("Aborted; the claim is unchanged.")
                raise SystemExit(1)

        try:
            cleared = await redis_state.release_service(claim.service, holder)
        except Exception as exc:  # noqa: BLE001 - the CLI reports the failure to the operator
            _die(f"Could not reach Redis at {settings.redis.url}.", exc)
        if not cleared:
            raise SystemExit(
                f"The claim changed while this command ran — another {claim.service} took "
                "it. Nothing was removed."
            )
    except _Unverifiable as unverifiable:
        _die_unverifiable(unverifiable)
    finally:
        await redis_state.close()

    await EventRepository().record_event(
        service="qte-control",
        event=claim.cleared_event,
        level="WARNING",
        payload={"holder": holder},
    )
    print(f"Cleared. The next {claim.service} to start will claim the namespace.")


async def _run_demo_signal(strategy: str | None, symbol: str | None) -> int:
    """``demo-signal``, with its failures reported the way the rest of the CLI does.

    The drill is what an operator reaches for when they suspect the broker link
    is down, so an unreachable broker NATS is its *likeliest* outcome — and it
    must read as one line naming the address, not as a nats-py traceback.
    ``ValueError`` is the other expected one: a mistyped ``--strategy``, a pair
    whose ``warmup`` cannot be honoured, a payload the factory refused.
    """
    try:
        return await run_demo(strategy, symbol)
    except ValueError as exc:
        raise SystemExit(str(exc)) from None
    except Exception as exc:  # noqa: BLE001 - the CLI reports the failure to the operator
        _die(f"Could not fire the demo signal at {settings.broker_nats_url}.", exc)


async def _run_demo_chart(args: argparse.Namespace) -> int:
    """``demo-chart``: print what reached where; non-zero only if nothing did."""
    try:
        result = await run_demo_chart(
            symbol=args.symbol,
            timeframe=args.timeframe,
            side=args.side,
            exit_action=args.exit_action,
            scenario=args.scenario,
            export=not args.no_png,
            telegram=not args.no_telegram,
            broker=not args.no_broker,
            pause_seconds=args.pause,
        )
    except ValueError as exc:
        raise SystemExit(str(exc)) from None
    print(render_report(result))
    delivered = result.png_paths or result.telegram_messages or result.broker_subjects
    return 0 if delivered else 1


async def _show_status() -> int:
    """Print one line per link; the return value is the process exit code."""
    reports = await connectivity.collect_reports()
    print(f"State namespace: {settings.state_scope.namespace}")
    print(connectivity.render_reports(reports))
    return connectivity.exit_code(reports)


def _die(message: str, exc: BaseException) -> NoReturn:
    """Fail the way a CLI should: one line of what went wrong, no traceback.

    An operator reaching for the kill switch needs to know which dependency is
    down, not which line of redis-py raised.
    """
    print(f"{message}\n  ({type(exc).__name__}: {exc})", file=sys.stderr)
    raise SystemExit(2)


def main() -> None:
    configure_logging()
    args = build_parser().parse_args()

    if args.command == "ping":
        asyncio.run(_ping())
        return

    if args.command == "status":
        raise SystemExit(asyncio.run(_show_status()))

    if args.command == "demo-signal":
        raise SystemExit(asyncio.run(_run_demo_signal(args.strategy, args.symbol)))

    if args.command == "demo-chart":
        raise SystemExit(asyncio.run(_run_demo_chart(args)))

    if args.command == "owner":
        claims = claims_for(args.service)
        if args.operation == "status":
            asyncio.run(_show_claim_owner(claims))
        elif args.operation == "check":
            raise SystemExit(asyncio.run(_check_claim_owner(claims)))
        elif len(claims) != 1:
            # One key, one typed confirmation: clearing every claim at once is
            # not something to arrive at by leaving an argument out.
            raise SystemExit(
                "owner clear takes one service: pass --service runner or --service ingestion."
            )
        else:
            asyncio.run(_clear_claim_owner(claims[0], assume_yes=args.yes))
        return

    if args.state == "status":
        asyncio.run(_show_shadow_mode())
        return

    enabled = args.state == "on"
    if not enabled and not args.yes:
        # Turning shadow mode off puts real orders on a real account. A typo
        # should not be enough to do that.
        answer = input("This sends live orders to the broker. Type 'live' to confirm: ")
        if answer.strip().lower() != "live":
            print("Aborted; shadow mode unchanged.")
            raise SystemExit(1)

    asyncio.run(_set_shadow_mode(enabled))


if __name__ == "__main__":
    main()
