"""Entry point for the ``qte-forecast`` container, and ``qte-forecast --check``."""

from __future__ import annotations

import argparse
import asyncio
import signal
from contextlib import ExitStack

from qte_forecast.service import (
    SERVICE_NAME,
    ForecastService,
    configured_feeds,
    load_planned_models,
)
from qte_forecast.settings import forecast_settings
from qte_shared.logging_setup import configure_logging, get_logger

log = get_logger(__name__)


async def main() -> None:
    configure_logging(service=SERVICE_NAME)
    service = ForecastService()
    event_loop = asyncio.get_running_loop()

    def request_stop(signal_number, stack_frame):
        event_loop.call_soon_threadsafe(service.request_stop)

    with ExitStack() as cleanup:
        for signal_name in (signal.SIGTERM, signal.SIGINT):
            try:
                event_loop.add_signal_handler(signal_name, service.request_stop)
            except NotImplementedError:
                # Windows event loops rely on Python's main-thread signal handlers.
                previous = signal.signal(signal_name, request_stop)
                cleanup.callback(signal.signal, signal_name, previous)
            else:
                cleanup.callback(event_loop.remove_signal_handler, signal_name)
        await service.run_forever()


def check() -> int:
    """Print what would run, opening no connection. Non-zero when something would not.

    A repository that does not load is a failure here even when the rest would
    run: the service carries on without it, and this is where that shows. What
    the mount record left out because it failed its audit is listed too, but it
    is not a failure: the mount already said so, and the rest runs as intended.
    """
    try:
        feeds = configured_feeds(forecast_settings.config_file)
        planned, failures, skipped = load_planned_models(forecast_settings, feeds)
    except ValueError as error:
        print(f"The forecast service would not start: {error}")
        return 1
    for entry in planned:
        print(
            f"{entry.model_name}: {', '.join(entry.timeframes)} "
            f"on {', '.join(entry.symbols) or 'no enabled symbols'}; "
            f"{entry.describe_schedule()}; params {entry.params}"
        )
        unlisted = entry.outside_feed(feeds)
        if unlisted:
            print(f"  Needs closed candles outside the local feed: {', '.join(unlisted)}")
    for failure in failures:
        print(f"Not loaded: {failure}")
    for entry in skipped:
        print(f"Left out: {entry}")
    if not planned:
        print(f"No forecast model to run in {forecast_settings.forecasts_dir}")
    return 1 if failures or not planned else 0


def run() -> None:
    parser = argparse.ArgumentParser(prog="qte-forecast", description="Run the forecast models.")
    parser.add_argument(
        "--check", action="store_true", help="load models and configuration, print them and exit"
    )
    if parser.parse_args().check:
        raise SystemExit(check())
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("Interrupted")


if __name__ == "__main__":
    run()
