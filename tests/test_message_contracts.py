"""QTE's samples of its messages are the ones its peers keep and test against.

``algo-trading-broker`` and ``algo-trading-ingester`` hold the same files. Each
side checks its own models against them, so a field renamed in one repository
fails a test there instead of vanishing on the wire: the broker drops a key it
does not know without a word. ``test_broker_examples.py`` pins the numbers and
``test_mt5_provider.py`` the bars; this pins the field lists and the copies.

The copies live in other repositories, so comparing them needs their location:
``ALGO_TRADING_BROKER_DIR`` and ``ALGO_TRADING_INGESTER_DIR``. Without them those
tests skip, because a checkout next door may be on any branch.
"""

from __future__ import annotations

import json
import os
from datetime import datetime
from pathlib import Path

import pytest

from qte_shared.config import REPO_ROOT
from qte_shared.models import BrokerSignal, PositionBlock, Scaling
from qte_shared.providers.mt5.protocol import decode_bar_closed
from qte_strategy_engine.chart_notify import (
    ChartDelivery,
    ChartExit,
    ChartRedraw,
    broker_chart_envelope,
)

WEBHOOKS = REPO_ROOT / "examples" / "algo-trading-broker"
BROKER_NATS = WEBHOOKS / "nats"
INGESTER_NATS = REPO_ROOT / "examples" / "nats"

#: QTE accepts a replayed warm-up bar; the ingester sends none and has no sample.
ONLY_IN_QTE = {"bar.closed.mt5.warmup.json"}


def _load(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def test_the_samples_show_every_field_qte_sends():
    """A field added to the model has to be added to a sample the broker tests."""
    documents = [_load(path) for path in sorted(WEBHOOKS.glob("*.json"))]
    positions = [document["position"] for document in documents]
    scalings = [position["scaling"] for position in positions if position.get("scaling")]
    assert set().union(*documents) == set(BrokerSignal.model_fields)
    assert set().union(*positions) == set(PositionBlock.model_fields)
    assert set().union(*scalings) == set(Scaling.model_fields)


def test_the_drill_sample_is_a_whole_envelope():
    document = _load(BROKER_NATS / "signals_demo.envelope.json")
    envelope = BrokerSignal(**document["payload"]).to_envelope()
    assert set(envelope) == set(document) == {"payload"}
    assert set(envelope["payload"]) == set(document["payload"])


@pytest.mark.parametrize("sample_name", ["chart_entry", "chart_exit"])
def test_the_chart_sample_has_the_fields_qte_publishes(sample_name):
    document = _load(BROKER_NATS / f"{sample_name}.json")
    chart_exit = None
    if document["kind"] == "exit":
        chart_exit = ChartExit(
            action=document["action"],
            price=document["exit_price"],
            exit_time=datetime.fromisoformat(document["exit_at"]),
        )
    delivery = ChartDelivery(
        strategy=document["strategy"],
        symbol=document["symbol"],
        timeframe=document["timeframe"],
        signal_uxid=document["signal_uxid"],
        kind=document["kind"],
        action=document["action"],
        image_png=b"png",
        caption=document["caption"],
        created_at=datetime.fromisoformat(document["created_at"]),
        exit_at=chart_exit,
    )
    envelope = broker_chart_envelope(delivery)
    assert {**envelope, "image_png": document["image_png"]} == document


def test_the_redraw_sample_is_a_request_qte_accepts():
    document = _load(BROKER_NATS / "chart_redraw.json")
    assert set(ChartRedraw(**document).model_dump()) == set(document)


@pytest.mark.parametrize("sample_name", ["bar.closed.mt5.json", "bar.closed.binance.json"])
def test_a_live_bar_from_the_ingester_is_not_a_warmup(sample_name):
    assert decode_bar_closed((INGESTER_NATS / sample_name).read_bytes()).warmup is None


# ── The copies in the other repositories ─────────────────────────────────


def _peer(variable: str) -> Path:
    location = os.environ.get(variable)
    if not location:
        pytest.skip(f"{variable} is not set")
    return Path(location)


def _different(ours: Path, theirs: Path, file_names: set[str]) -> list[str]:
    """Names whose two copies are not the same text, or exist on one side only."""

    def content(folder: Path, file_name: str) -> str | None:
        path = folder / file_name
        return path.read_text(encoding="utf-8") if path.is_file() else None

    return sorted(
        file_name
        for file_name in file_names
        if content(ours, file_name) != content(theirs, file_name)
    )


def _names(folder: Path, pattern: str = "*.json") -> set[str]:
    return {path.name for path in folder.glob(pattern)}


def test_the_broker_keeps_the_same_samples():
    theirs = _peer("ALGO_TRADING_BROKER_DIR") / "examples"
    webhooks = _names(WEBHOOKS) | _names(theirs / "webhook")
    assert _different(WEBHOOKS, theirs / "webhook", webhooks) == []
    published = _names(BROKER_NATS) | _names(theirs / "nats", "chart_*.json")
    assert _different(BROKER_NATS, theirs / "nats", published) == []


def test_the_ingester_keeps_the_same_samples():
    theirs = _peer("ALGO_TRADING_INGESTER_DIR") / "examples" / "nats"
    shared = (_names(INGESTER_NATS) - ONLY_IN_QTE) | _names(theirs)
    assert _different(INGESTER_NATS, theirs, shared) == []
