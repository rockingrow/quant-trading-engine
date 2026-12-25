"""Executable spec for the one pagination pattern every bot listing goes through.

Pinned here: no page is taller than a phone screen, whatever the list holds; no
entry is lost or repeated between pages; a page that carries a list over says
what the list is; and a page button turns the page without running anything.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from qte_bot import presenters
from qte_bot.mounts import MountedForecastRepository, MountedRepository
from qte_bot.pagination import (
    IPHONE_14_PRO,
    BoxSection,
    PageStore,
    Paginator,
    Screen,
    TableSection,
    TextSection,
    page_keyboard,
)
from qte_shared.entry_gate import EntryGate
from qte_shared.forecasts import ForecastResult, ForecastState, ForecastTrigger
from qte_shared.forecasts.broadcast import ForecastBroadcast
from qte_shared.market_data_plan import MarketDataPlan, SymbolFeed
from qte_shared.models import BrokerSignal, PositionBlock, SignalAction
from qte_shared.strategies.mapping import Pairing, SymbolMapping
from qte_strategy_engine.db import ClosedCycle
from qte_strategy_engine.demo_signal import SYNTHETIC, DemoDelivery, DemoSignal

NAMESPACE = "prod.live.mt5"
#: As long as the names a real mount publishes: each one wraps on a phone.
STRATEGIES = [f"MT5_SILVER_STOCH_RSI_SHORT_M15_V{position:03d}" for position in range(120)]
SYMBOLS = [f"SYM{position:03d}" for position in range(120)]


def height_of(page_text: str) -> int:
    """Lines a page takes, counted the way the phone wraps each kind of text."""
    line_total, inside = 0, False
    for text_line in page_text.split("\n"):
        opens_block, closes = "<pre>" in text_line, "</pre>" in text_line
        if inside or opens_block:
            line_total += IPHONE_14_PRO.mono_height(text_line)
        else:
            line_total += IPHONE_14_PRO.prose_height(text_line) or 1
        inside = (inside or opens_block) and not closes
    return line_total


def demo_delivery(
    strategy_name: str,
    *,
    delivery_error: str = "",
    strategy_error: str = "",
    source: str = SYNTHETIC,
) -> DemoDelivery:
    signal = BrokerSignal(
        strategy=strategy_name,
        symbol="XAUUSD",
        timeframe="M15",
        position=PositionBlock(action=SignalAction.LONG, price=2400.0, quantity=0.41, sl=2388.0),
    )
    demo_signal = DemoSignal(
        pair=None,  # type: ignore[arg-type]  # the presenter reads the payload only
        signal=signal,
        source=source,
        strategy_error=strategy_error,
    )
    return DemoDelivery(
        demo=demo_signal, subject=f"SIGNALS_DEMO.{strategy_name}", error=delivery_error
    )


def every_long_listing() -> dict[str, Paginator]:
    """Every reply that grows with the book, each fed far more than a screen."""
    pairings = list(zip(SYMBOLS, STRATEGIES, strict=True))
    status = {
        "namespace": NAMESPACE,
        "gate": {"symbols": SYMBOLS, "strategies": STRATEGIES},
        "strategies": [
            {"symbol": symbol, "strategy": strategy_name} for symbol, strategy_name in pairings
        ],
    }
    positions = [
        {
            "symbol": symbol,
            "strategy": strategy_name,
            "timeframe": "M15",
            "signal_uxid": "9F2C4B7E18A3D605",
        }
        for symbol, strategy_name in pairings
    ]
    closed = [
        {"symbol": symbol, "strategy": strategy_name, "signal_uxid": "A"}
        for symbol, strategy_name in pairings
    ]
    refused = [
        {"symbol": symbol, "strategy": strategy_name, "reason": "x" * 900}
        for symbol, strategy_name in pairings
    ]
    series = [{"symbol": symbol, "timeframe": "M15", "bars": 500} for symbol in SYMBOLS]
    mapping = SymbolMapping(
        pairings=tuple(
            Pairing(symbol=symbol, strategy=strategy_name) for symbol, strategy_name in pairings
        ),
        strategy_defaults={strategy_name: {"risk_percent": 1.0} for strategy_name in STRATEGIES},
        source=Path("config/strategies_mapping.toml"),
    )
    provider_plan = MarketDataPlan(
        feeds=tuple(
            SymbolFeed(symbol=symbol, market="fx", timeframes=("M15",)) for symbol in SYMBOLS
        ),
        options={f"option_{position:03d}": position for position in range(40)},
        source=Path("config/data_providers/mt5.toml"),
    )
    repository = MountedRepository(
        name="real-strategies",
        strategies=dict.fromkeys(STRATEGIES, True),
        recorded=True,
    )
    return {
        "usage": presenters.usage("flat", SYMBOLS + STRATEGIES, runner_answered=False),
        "runner": presenters.runner_status(status),
        "redis": presenters.redis_windows(series, NAMESPACE, "mt5"),
        "positions": presenters.open_positions(positions, NAMESPACE),
        "flat": presenters.flat_result({"closed": closed, "refused": refused}, {}),
        "gate": presenters.gate_result(
            {"strategies": STRATEGIES}, blocking=True, announced=False, namespace=NAMESPACE
        ),
        "warmup": presenters.warmup_result({"warmed": series}, NAMESPACE),
        "flush": presenters.flush_result({"flushed": series}, NAMESPACE),
        "mapping": presenters.strategy_mapping(mapping, NAMESPACE),
        "provider": presenters.data_providers({"mt5": provider_plan}, NAMESPACE),
        "strategies": presenters.strategy_bundles([repository], NAMESPACE),
        "broadcast": presenters.forecast_broadcast_status(
            ForecastBroadcast(models=STRATEGIES, channels=SYMBOLS), NAMESPACE
        ),
        "broadcast models": presenters.broadcast_models(
            ForecastBroadcast(models=STRATEGIES[:4]), STRATEGIES, NAMESPACE
        ),
        "broadcast channels": presenters.broadcast_channels(
            ForecastBroadcast(channels=[f"-100{index:010d}" for index in range(40)]), NAMESPACE
        ),
        "models": presenters.forecast_bundles(
            [
                MountedForecastRepository(
                    name="real-forecasts",
                    models=dict.fromkeys(STRATEGIES, True),
                    recorded=True,
                )
            ],
            NAMESPACE,
        ),
        "entries": presenters.entry_menu(
            STRATEGIES,
            EntryGate(strategies=set(STRATEGIES[:4]), weekend=True),
            NAMESPACE,
            runner_answered=False,
        ),
        "forecast models": presenters.forecast_model_menu(
            [
                {"name": name, "symbols": SYMBOLS, "schedule": "weekly, MON 00:00 UTC"}
                for name in STRATEGIES
            ],
            NAMESPACE,
        ),
        "forecast symbols": presenters.forecast_symbol_menu(
            [
                {
                    "name": "FVG",
                    "symbols": SYMBOLS,
                    "supported_timeframes": ["H1"],
                    "parameters": [
                        {"name": symbol, "type": "float", "description": "x" * 300}
                        for symbol in SYMBOLS
                    ],
                }
            ],
            NAMESPACE,
            every_model=False,
        ),
        "forecast": presenters.forecast_results(
            "FVG",
            [
                ForecastResult(
                    model="FVG",
                    symbol=symbol,
                    timeframe="H1",
                    trigger=ForecastTrigger.REQUEST,
                    state=ForecastState.READY,
                    lines=[{"label": "Gap", "detail": "x" * 400}] * 3,
                    params=dict.fromkeys(SYMBOLS, 1),
                )
                for symbol in SYMBOLS
            ],
            [f"· {symbol}: no answer in time" for symbol in SYMBOLS],
            NAMESPACE,
        ),
        "demo": presenters.demo_result(
            [
                demo_delivery(strategy_name, delivery_error="x" * 900, strategy_error="y\n" * 400)
                for strategy_name in STRATEGIES
            ],
            [f"{strategy_name}: no sizing" for strategy_name in STRATEGIES],
            NAMESPACE,
            "every mounted strategy",
        ),
    }


# ── One screen each ───────────────────────────────────────────────────────


@pytest.mark.parametrize("command", sorted(every_long_listing()))
def test_every_listing_is_cut_into_pages_that_fit_the_screen(command):
    listing = every_long_listing()[command]
    assert len(listing.page_texts) > 1
    for number in range(len(listing.page_texts)):
        page_text = listing.render_page(number)
        assert height_of(page_text) <= IPHONE_14_PRO.line_budget, page_text
        assert len(page_text) < 4096
        assert page_text.count("<pre>") == page_text.count("</pre>")


def test_one_database_page_of_closed_cycles_is_one_screen():
    """The widest row the table can draw, as many as ``/closed`` asks for."""
    widest_cycle = ClosedCycle(
        signal_uxid="9F2C4B7E18A3D605",
        strategy=STRATEGIES[0],
        symbol="X" * 20,
        timeframe="M15XX",
        opened_at=None,
        closed_at=None,
        closed_by="TRAILING",
        entry_price=1.0,
        exit_price=1.0,
        quantity=1.0,
        actions=2,
    )
    listing = presenters.closed_cycles(
        [widest_cycle] * presenters.CLOSED_PER_PAGE,
        NAMESPACE,
        number=98,
        page_count=99,
        closed_total=790,
    )
    assert len(listing.page_texts) == 1
    assert height_of(listing.page_texts[0]) <= IPHONE_14_PRO.line_budget


def test_a_page_is_filled_before_the_next_is_started():
    listing = Paginator("Head", [TextSection([f"row {position}" for position in range(100)])])
    # The headline and the line held back for the page mark leave 24 rows.
    assert height_of(listing.render_page(0)) == IPHONE_14_PRO.line_budget


def test_nothing_is_lost_or_repeated_between_pages():
    options = SYMBOLS + STRATEGIES
    joined = "\n".join(presenters.usage("flat", options).page_texts)
    for option in options:
        assert joined.count(f"/flat {option}<") == 1


def test_an_entry_taller_than_the_screen_is_cut_rather_than_overflowing():
    listing = Paginator("Head", [TextSection(["<b>" + "word " * 2000 + "</b>"])])
    [page_text] = listing.page_texts
    assert height_of(page_text) <= IPHONE_14_PRO.line_budget
    assert "<b>" not in page_text and "…" in page_text


@pytest.mark.parametrize("command", ["entries", "forecast models", "forecast symbols"])
def test_every_choice_of_a_menu_is_on_exactly_one_page(command):
    menu = every_long_listing()[command]
    offered = [
        button.callback_data
        for number in range(len(menu.page_texts))
        for row in menu.choice_rows(number)
        for button in row
    ]
    expected = SYMBOLS if command == "forecast symbols" else STRATEGIES
    for name in expected:
        ending = f":{presenters.name_token(name)}"
        matching = {entry for entry in offered if entry.endswith(ending)}
        assert len(matching) == 1
    assert all(len(entry.encode()) <= 64 for entry in offered)


def test_a_menu_keeps_its_choices_and_its_page_buttons_together():
    page_store = PageStore()
    first = page_store.publish(every_long_listing()["forecast models"])
    rows = first["reply_markup"].inline_keyboard
    assert rows[0][0].text == "All models"
    assert rows[-1][0].text == "Next ▶"
    second = page_store.turn(rows[-1][0].callback_data)
    assert second["reply_markup"].inline_keyboard[0][0].text == "All models"
    assert second["reply_markup"].inline_keyboard[1] != rows[1]


# ── What a carried-over list says it is ───────────────────────────────────


def test_a_section_that_carries_over_repeats_its_heading():
    entries = [f"row {position}" for position in range(60)]
    page_texts = Paginator("Head", [TextSection(entries, heading="<b>Names</b>")]).page_texts
    assert page_texts[0].startswith("Head\n<b>Names</b>\nrow 0")
    assert all("<b>Names</b> (cont.)" in page_text for page_text in page_texts[1:])


def test_a_table_that_carries_over_repeats_its_header():
    symbol_table = TableSection(("Symbol",), [(symbol,) for symbol in SYMBOLS])
    page_texts = Paginator("Head", [symbol_table]).page_texts
    assert len(page_texts) > 1
    assert all("Symbol" in page_text for page_text in page_texts)


def test_a_box_that_carries_over_repeats_its_title():
    tall_box = BoxSection("[repository]", [f"line {position}" for position in range(60)])
    page_texts = Paginator("Head", [tall_box]).page_texts
    assert len(page_texts) > 1
    assert all("<pre>[repository]\n" in page_text for page_text in page_texts)


def test_a_long_heading_leaves_room_for_the_word_that_it_continues():
    entries = [f"row {position}" for position in range(60)]
    heading = "x" * (IPHONE_14_PRO.prose_columns - 5)
    listing = Paginator("Head", [TextSection(entries, heading=heading)])
    for number in range(len(listing.page_texts)):
        assert height_of(listing.render_page(number)) <= IPHONE_14_PRO.line_budget


# ── What must not wait behind a Next button ───────────────────────────────


def test_a_refused_flat_leads_and_is_counted_on_every_page():
    closed = [
        {"symbol": "US30", "strategy": strategy_name, "signal_uxid": "A"}
        for strategy_name in STRATEGIES
    ]
    refused = [{"symbol": "XAUUSD", "strategy": "STUCK", "reason": "shadow mode"}]
    page_texts = presenters.flat_result({"closed": closed, "refused": refused}, {}).page_texts
    assert "STUCK: shadow mode" in page_texts[0]
    assert all("1 NOT closed" in page_text for page_text in page_texts)


def test_a_strategy_that_raised_last_is_still_on_the_first_page():
    deliveries = [
        demo_delivery(strategy_name, source="uptrend") for strategy_name in STRATEGIES[:-1]
    ]
    deliveries.append(demo_delivery("RAISES_V1", strategy_error="KeyError", source="uptrend"))
    page_texts = presenters.demo_result(deliveries, [], NAMESPACE, "all").page_texts
    assert "RAISES_V1 raised" in page_texts[0]
    assert all("1 problem(s)" in page_text for page_text in page_texts)


def test_a_failed_warmup_leads_and_is_counted_on_every_page():
    warmed = [{"symbol": symbol, "timeframe": "M15", "bars": 500} for symbol in SYMBOLS]
    warmed.append({"symbol": "BROKEN", "timeframe": "M15", "error": "timed out"})
    page_texts = presenters.warmup_result({"warmed": warmed}, NAMESPACE).page_texts
    assert "BROKEN M15: timed out" in page_texts[0]
    assert all("1 series failed" in page_text for page_text in page_texts)


def test_every_provider_page_names_its_provider():
    provider_plan = MarketDataPlan(
        feeds=tuple(
            SymbolFeed(symbol=symbol, market="fx", timeframes=("M15",)) for symbol in SYMBOLS
        ),
        source=Path("config/data_providers/mt5.toml"),
    )
    listing = presenters.data_providers({"mt5": provider_plan, "tiingo": provider_plan}, NAMESPACE)
    assert len(listing.page_texts) > 2
    provider_labels = [
        provider_label
        for provider in ("mt5", "tiingo")
        for provider_label in (f"<b>{provider}</b>", f"<b>Symbols</b> · {provider}")
    ]
    for page_text in listing.page_texts:
        assert any(provider_label in page_text for provider_label in provider_labels), page_text


def test_a_pasted_block_is_echoed_on_one_line():
    refusal = f"<code>{presenters.problem(chr(10).join('a' * 80))}</code> is not a symbol."
    listing = presenters.usage("flat", SYMBOLS, refusal=refusal)
    for number in range(len(listing.page_texts)):
        assert height_of(listing.render_page(number)) <= IPHONE_14_PRO.line_budget


def test_a_database_page_is_sent_whole_even_on_a_smaller_screen():
    cycles = [
        ClosedCycle(
            signal_uxid="9F2C4B7E18A3D605",
            strategy=STRATEGIES[0],
            symbol=symbol,
            timeframe="M15",
            opened_at=None,
            closed_at=None,
            closed_by="TP1",
            entry_price=1.0,
            exit_price=1.0,
            quantity=1.0,
            actions=2,
        )
        for symbol in SYMBOLS[: presenters.CLOSED_PER_PAGE]
    ]
    listing = presenters.closed_cycles(cycles, NAMESPACE, number=0, page_count=2, closed_total=16)
    listing.screen = Screen(line_budget=12, prose_columns=38, mono_columns=34)
    whole_text = listing.render_whole()
    assert all(closed_cycle.symbol in whole_text for closed_cycle in cycles)


def test_a_short_reply_is_one_page_with_no_mark():
    listing = Paginator("Head", [TextSection(["only"])], footer="Foot")
    assert listing.render_page(0) == "Head\nonly\nFoot"


# ── Turning pages ─────────────────────────────────────────────────────────


def buttons(rendered: dict) -> list[str]:
    markup = rendered["reply_markup"]
    return [button.callback_data for button in markup.inline_keyboard[0]] if markup else []


def long_listing() -> Paginator:
    return Paginator("Head", [TextSection([f"row {position}" for position in range(60)])])


def test_the_first_page_offers_next_only_and_the_last_offers_prev_only():
    page_store = PageStore()
    first_page = page_store.publish(long_listing())
    [forward] = buttons(first_page)
    assert first_page["text"].endswith("Page 1/3")

    middle = page_store.turn(forward)
    backward, forward = buttons(middle)
    last_page = page_store.turn(forward)
    assert last_page["text"].endswith("Page 3/3") and "row 59" in last_page["text"]
    assert len(buttons(last_page)) == 1
    assert page_store.turn(backward)["text"] == first_page["text"]


def test_a_page_button_fits_the_callback_budget():
    rendered = PageStore().publish(long_listing())
    assert all(len(callback_data_text.encode()) <= 64 for callback_data_text in buttons(rendered))


def test_one_page_needs_no_buttons_at_all():
    assert PageStore().publish(Paginator("Head"))["reply_markup"] is None
    assert page_keyboard(0, 1, str) is None


def test_a_forgotten_or_unreadable_button_turns_nothing():
    page_store = PageStore(capacity=1)
    [old_button] = buttons(page_store.publish(long_listing()))
    [new_button] = buttons(page_store.publish(long_listing()))
    assert page_store.turn(old_button) is None
    assert page_store.turn(new_button) is not None
    for malformed in ("pg", "pg:x", "pg:x:y", "flat:ok:a"):
        assert page_store.turn(malformed) is None
