"""NATS is reached from other machines, so every connection has to carry a token.

The bus used to treat the token as optional: a blank one simply produced an
anonymous connection, which was harmless while the port only existed inside the
compose network. Now the MT5 ingester dials it from another machine — over the
tailnet or a published port — so an empty token is a misconfiguration to refuse
rather than a default to accept. These tests pin
the refusal and the pass-through, because both are one `if` away from silently
regressing.
"""

from __future__ import annotations

import pytest

from qte_shared.bus import NatsBus
from qte_shared.bus import nats_bus as nats_module
from qte_shared.config import NatsSettings, settings


class RecordingClient:
    """Stands in for a connected ``nats.aio.client.Client``."""

    is_connected = True


async def test_connecting_without_a_token_is_refused_before_dialling(monkeypatch):
    async def refuse_to_be_called(**keywords):  # pragma: no cover - must not run
        raise AssertionError("connect() dialled NATS without a token")

    monkeypatch.setattr(nats_module.nats, "connect", refuse_to_be_called)
    bus = NatsBus(url="nats://engine-node:4222", token="")

    with pytest.raises(RuntimeError, match="QTE_NATS__TOKEN"):
        await bus.connect()


async def test_the_token_reaches_the_client_options(monkeypatch):
    captured: dict[str, object] = {}

    async def capture(**keywords):
        captured.update(keywords)
        return RecordingClient()

    monkeypatch.setattr(nats_module.nats, "connect", capture)
    bus = NatsBus(url="nats://engine-node:4222", token="tailnet-secret")

    await bus.connect()

    assert captured["token"] == "tailnet-secret"
    assert "inbox_prefix" not in captured
    assert captured["servers"] == ["nats://engine-node:4222"]


@pytest.fixture
def named_login(monkeypatch):
    """QTE's bus on one login per role; returns the options of the last dial."""
    captured: dict[str, object] = {}

    async def capture(**keywords):
        captured.clear()
        captured.update(keywords)
        return RecordingClient()

    monkeypatch.setattr(nats_module.nats, "connect", capture)
    monkeypatch.setattr(settings.nats, "user", "qte")
    monkeypatch.setattr(settings.nats, "token", "qte-password")
    return captured


async def test_qtes_own_bus_logs_in_with_its_name_and_password(named_login):
    await NatsBus(url="nats://engine-node:4222").connect()

    assert (named_login["user"], named_login["password"]) == ("qte", "qte-password")
    assert "token" not in named_login
    assert named_login["inbox_prefix"] == "_INBOX_qte"
    assert named_login["servers"] == ["nats://engine-node:4222"]


async def test_a_token_for_another_server_is_never_sent_under_qtes_name(named_login):
    await NatsBus(url="nats://broker-node:4222", token="broker-token").connect()

    assert named_login["token"] == "broker-token"
    assert "user" not in named_login


async def test_the_broker_never_gets_the_password_of_qtes_login(named_login, monkeypatch):
    monkeypatch.setattr(settings.broker, "nats_token", "")
    bus = NatsBus(url="nats://broker-node:4222", token=settings.broker_nats_token)

    with pytest.raises(RuntimeError, match="ALGO_BROKER__NATS_TOKEN"):
        await bus.connect()
    assert named_login == {}


def test_the_broker_login_never_borrows_qtes_shared_token(monkeypatch):
    monkeypatch.setattr(settings.nats, "user", "")
    monkeypatch.setattr(settings.nats, "token", "shared")
    monkeypatch.setattr(settings.broker, "nats_user", "engine")
    monkeypatch.setattr(settings.broker, "nats_token", "")
    assert settings.broker_nats_token == ""


def test_the_broker_still_shares_qtes_token_without_a_login(monkeypatch):
    monkeypatch.setattr(settings.nats, "user", "")
    monkeypatch.setattr(settings.nats, "token", "shared")
    monkeypatch.setattr(settings.broker, "nats_user", "")
    monkeypatch.setattr(settings.broker, "nats_token", "")
    assert settings.broker_nats_token == "shared"


def test_the_default_url_is_the_host_side_published_port():
    assert NatsSettings(_env_file=None).url == "nats://localhost:4222"


async def test_a_login_name_turns_the_token_into_its_password(monkeypatch):
    captured: dict[str, object] = {}

    async def capture(**keywords):
        captured.update(keywords)
        return RecordingClient()

    monkeypatch.setattr(nats_module.nats, "connect", capture)
    bus = NatsBus(url="nats://broker-node:4222", token="engine-secret", user="engine")

    await bus.connect()

    assert (captured["user"], captured["password"]) == ("engine", "engine-secret")
    assert "token" not in captured
    # The only inbox the broker's NATS lets this login listen on.
    assert captured["inbox_prefix"] == "_INBOX_engine"
    # The URL is logged, so it never carries the login.
    assert captured["servers"] == ["nats://broker-node:4222"]
