"""Executable spec for the one pagination pattern every bot listing goes through.

Pinned here: no page is taller than a phone screen, whatever the list holds; no
entry is lost or repeated between pages; a page that carries a list over says
what the list is; and a page button turns the page without running anything.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from qte_bot import presenters
from qte_bot.mounts import MountedRepository
from qte_bot.pagination import (
    IPHONE_14_PRO,
    BoxSection,
    PageStore,
    Paginator,
    TableSection,
    TextSection,
    page_keyboard,
)
from qte_shared.market_data_plan import MarketDataPlan, SymbolFeed
from qte_shared.strategies.mapping import Pairing, SymbolMapping
from qte_strategy_engine.db import ClosedCycle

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
