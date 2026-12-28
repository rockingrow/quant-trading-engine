"""A NATS client that closed for good is replaced, with everything it was serving.

nats-py reconnects after a dropped socket and gives up for good on most ``-ERR``
lines. The runner's broker connection then failed every signal as "not
connected", and the forecast service and the bot went deaf, until somebody
restarted them. The server here is a fake one on localhost that speaks just
enough of the protocol to send those lines, take subscriptions and acknowledge a
JetStream publish.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging

import pytest
from ingestion_support import bare_ingestion_service

from qte_shared.bus import NatsBus, connection_keeper, nats_bus
from qte_shared.config import settings

INFO_LINE = (
    b'INFO {"server_id":"fake","version":"2.10.0","proto":1,"max_payload":1048576,'
    b'"headers":true}\r\n'
)
CLOSING_ERRORS = [
    "Authorization Violation",
    "Maximum Connections Exceeded",
    "Maximum Payload Violation",
]


class FakeNatsServer:
    """One listener; every accepted connection is a :class:`Peer`."""

    def __init__(self) -> None:
        self.peers: list[Peer] = []
        #: How many of the next logins are refused during the handshake.
        self.refusals = 0
        self.url = ""
        #: Connections whose client has not hung up.
        self.open_peers = 0
        self._listener: asyncio.Server | None = None

    async def start(self) -> None:
        self._listener = await asyncio.start_server(self._accept, "127.0.0.1", 0)
        self.url = f"nats://127.0.0.1:{self._listener.sockets[0].getsockname()[1]}"

    async def stop(self) -> None:
        self._listener.close()
        for peer in self.peers:
            peer.writer.close()

    async def _accept(self, reader, writer) -> None:
        peer = Peer(self, reader, writer)
        self.peers.append(peer)
        self.open_peers += 1
        try:
            with contextlib.suppress(ConnectionError, asyncio.IncompleteReadError):
                await peer.serve()
        finally:
            self.open_peers -= 1


class Peer:
    def __init__(self, server: FakeNatsServer, reader, writer) -> None:
        self.server = server
        self.reader = reader
        self.writer = writer
        self.subscriptions: dict[str, tuple[str, str]] = {}
        self.published: list[str] = []

    async def serve(self) -> None:
        self.writer.write(INFO_LINE)
        while line := await self.reader.readline():
            verb, *fields = line.decode().split()
            if verb == "CONNECT" and self.server.refusals:
                self.server.refusals -= 1
                self.refuse("Authorization Violation")
                self.writer.close()
                return
            if verb == "PING":
                self.writer.write(b"PONG\r\n")
            elif verb == "SUB":
                queue = fields[1] if len(fields) == 3 else ""
                self.subscriptions[fields[-1]] = (fields[0], queue)
            elif verb in ("PUB", "HPUB"):
                await self.reader.readexactly(int(fields[-1]) + 2)
                self.published.append(fields[0])
                if fields[0].startswith("SIGNALS."):
                    acknowledgement = json.dumps({"stream": "SIGNALS", "seq": 1}).encode()
                    self.deliver(fields[1], acknowledgement)

    def refuse(self, error: str) -> None:
        self.writer.write(f"-ERR '{error}'\r\n".encode())

    def deliver(self, subject: str, payload: bytes) -> None:
        for identifier, (pattern, _) in self.subscriptions.items():
            prefix = pattern.removesuffix("*")
            if subject == pattern or (prefix != pattern and subject.startswith(prefix)):
                frame = f"MSG {subject} {identifier} {len(payload)}\r\n".encode()
                self.writer.write(frame + payload + b"\r\n")

    def subjects(self) -> set[tuple[str, str]]:
        return {entry for entry in self.subscriptions.values() if not entry[0].startswith("_INBOX")}


@pytest.fixture
async def server():
    fake = FakeNatsServer()
    await fake.start()
    yield fake
    await fake.stop()


@pytest.fixture(autouse=True)
def without_the_waiting(monkeypatch):
    monkeypatch.setattr(connection_keeper, "FIRST_DELAY_SECONDS", 0.01)
    monkeypatch.setattr(connection_keeper, "LONGEST_DELAY_SECONDS", 0.05)
    monkeypatch.setattr(connection_keeper, "CHECK_SECONDS", 0.05)
    monkeypatch.setattr(settings.nats, "connect_timeout", 0.5)
    monkeypatch.setattr(settings.nats, "reconnect_time_wait", 0.02)


async def until(condition) -> None:
    async with asyncio.timeout(5):
        while not condition():
            await asyncio.sleep(0.01)


@contextlib.asynccontextmanager
async def connected_bus(server, **options):
    bus = NatsBus(url=server.url, token="secret", name="probe", **options)
    await bus.connect()
    try:
        yield bus
    finally:
        await bus.close()


async def ignore(message) -> None:
    return None


@pytest.mark.parametrize("error", CLOSING_ERRORS)
async def test_a_client_closed_for_good_is_replaced_with_its_subscriptions(server, caplog, error):
    received: list[bytes] = []
    hooks_run: list[int] = []

    async def remember(message) -> None:
        received.append(message.data)

    async def note_reconnect() -> None:
        hooks_run.append(len(server.peers))

    async with connected_bus(server, recover=True) as bus:
        await bus.subscribe("QTE.candle.closed.XAUUSD.M15", remember, queue="qte-runners")
        await bus.subscribe("QTE.engine.control", remember)
        bus.on_reconnect(note_reconnect)
        await bus.publish_jetstream("SIGNALS.PROBE", {"side": "long"}, timeout=1)
        abandoned = bus.nc

        server.peers[0].refuse(error)
        await until(lambda: hooks_run)

        assert abandoned.is_closed and bus.nc is not abandoned and bus.is_connected
        assert server.peers[1].subjects() == {
            ("QTE.candle.closed.XAUUSD.M15", "qte-runners"),
            ("QTE.engine.control", ""),
        }
        server.peers[1].deliver("QTE.engine.control", b"ping")
        await until(lambda: received)
        assert received == [b"ping"]
        # On the new client's JetStream context, not the one that died with the old.
        await bus.publish_jetstream("SIGNALS.PROBE", {"side": "flat"}, timeout=1)
        assert server.peers[1].published[-1] == "SIGNALS.PROBE"
        assert hooks_run == [2], "once per replacement"

    reported = [entry for entry in caplog.records if "closed the connection for good" in entry.msg]
    assert [entry.levelno for entry in reported] == [logging.ERROR]
    # nats-py words the authorization one its own way, so the first word is compared.
    assert error.split()[0].lower() in reported[0].getMessage().lower(), "the operator is told why"


async def test_a_second_closure_is_recovered_too(server):
    async with connected_bus(server, recover=True) as bus:
        await bus.subscribe("QTE.engine.control", ignore)
        for expected_peers in (2, 3):
            server.peers[-1].refuse("Authorization Violation")
            await until(
                lambda wanted=expected_peers: (
                    len(server.peers) == wanted and server.peers[-1].subjects()
                )
            )
        await until(lambda: bus.is_connected)
        assert server.peers[-1].subjects() == {("QTE.engine.control", "")}


async def test_a_login_that_stays_refused_is_tried_until_it_is_accepted(server, caplog):
    async with connected_bus(server, recover=True) as bus:
        await bus.subscribe("QTE.engine.control", ignore)
        server.refusals = 4
        caplog.set_level(logging.WARNING)
        server.peers[0].refuse("Authorization Violation")
        await until(lambda: server.refusals == 0 and bus.is_connected)
        await until(lambda: server.peers[-1].subjects())

    errors = [entry for entry in caplog.records if entry.levelno >= logging.ERROR]
    assert len(errors) == 1, "one outage is one page, not one per attempt"


async def test_an_outage_that_goes_on_is_reported_again(server, caplog, monkeypatch):
    monkeypatch.setattr(connection_keeper, "REMINDER_SECONDS", 0.0)
    monkeypatch.setattr(settings.nats, "connect_timeout", 0.05)
    async with connected_bus(server, recover=True):
        server.refusals = 1000
        server.peers[0].refuse("Authorization Violation")
        await until(
            lambda: any(
                "still not connected" in entry.msg and entry.levelno == logging.ERROR
                for entry in caplog.records
            )
        )


async def test_a_refused_login_is_not_reported_as_silence(server, monkeypatch):
    monkeypatch.setattr(settings.nats, "connect_timeout", 0.1)
    server.refusals = 1000
    with pytest.raises(ConnectionError, match="did not accept.*[Aa]uthorization"):
        await NatsBus(url=server.url, token="wrong").connect()


async def test_a_server_that_says_nothing_is_reported_as_silence(server, monkeypatch):
    monkeypatch.setattr(settings.nats, "connect_timeout", 0.1)
    monkeypatch.setitem(globals(), "INFO_LINE", b"")
    with pytest.raises(ConnectionError, match="did not answer"):
        await NatsBus(url=server.url, token="secret").connect()


@pytest.fixture
def silent_server(server, monkeypatch):
    """Accepts the connection and never speaks."""
    monkeypatch.setitem(globals(), "INFO_LINE", b"")
    return server


async def test_a_dial_that_timed_out_leaves_no_socket_open(silent_server, monkeypatch, caplog):
    monkeypatch.setattr(settings.nats, "connect_timeout", 0.1)
    bus = NatsBus(url=silent_server.url, token="secret")
    for _ in range(3):
        with pytest.raises(ConnectionError):
            await bus.connect()
    await until(lambda: len(silent_server.peers) >= 3 and silent_server.open_peers == 0)
    assert "disconnected" not in caplog.text, "it never was connected"


async def test_a_dial_that_was_cancelled_leaves_no_socket_open(silent_server, monkeypatch):
    monkeypatch.setattr(settings.nats, "connect_timeout", 3.0)
    dialling = asyncio.create_task(NatsBus(url=silent_server.url, token="secret").connect())
    await until(lambda: silent_server.open_peers == 1)
    dialling.cancel()
    with pytest.raises(asyncio.CancelledError):
        await dialling
    await until(lambda: silent_server.open_peers == 0)


async def test_a_client_that_drops_as_soon_as_it_connected_is_kept(server, monkeypatch):
    genuine_connect = nats_bus.NATSClient.connect

    async def connect_and_drop(client, **options) -> None:
        await genuine_connect(client, **options)
        server.peers[-1].writer.close()
        await until(lambda: not client.is_connected)

    monkeypatch.setattr(nats_bus.NATSClient, "connect", connect_and_drop)
    bus = NatsBus(url=server.url, token="secret")
    await bus.connect()
    assert not bus.nc.is_closed
    await until(lambda: bus.is_connected)
    await bus.close()


async def test_a_close_that_cancels_itself_does_not_end_the_recovery(server, monkeypatch):
    """nats-py was seen to do this when ``close`` interrupts its own reconnecting."""
    async with connected_bus(server, recover=True) as bus:
        genuine_close = nats_bus.NATSClient.close
        closed = []

        async def cancelled_close(client) -> None:
            await genuine_close(client)
            closed.append(client)
            raise asyncio.CancelledError

        monkeypatch.setattr(settings.nats, "connect_timeout", 0.05)
        monkeypatch.setattr(nats_bus.NATSClient, "close", cancelled_close)
        server.refusals = 1000
        server.peers[0].refuse("Authorization Violation")
        await until(lambda: len(closed) >= 2)
        monkeypatch.setattr(nats_bus.NATSClient, "close", genuine_close)
        monkeypatch.setattr(settings.nats, "connect_timeout", 0.5)
        server.refusals = 0
        await until(lambda: bus.is_connected)


def error_levels(caplog, wanted: str) -> list[int]:
    return [entry.levelno for entry in caplog.records if wanted in entry.getMessage()]


async def test_a_long_drop_reports_an_error_once(server, caplog):
    caplog.set_level(logging.WARNING)
    async with connected_bus(server, recover=True) as bus:
        for _ in range(2):
            caplog.clear()
            server.refusals = 6
            server.peers[-1].writer.close()
            await until(lambda: server.refusals == 0 and bus.is_connected)
            levels = error_levels(caplog, "Authorization")
            assert levels[0] == logging.ERROR, "each outage is reported anew"
            assert set(levels[1:]) == {logging.WARNING}


async def test_an_error_that_lasts_is_repeated_as_a_reminder(caplog, monkeypatch):
    bus = NatsBus(url="nats://nowhere:4222", token="secret")
    for _ in range(2):
        await bus._on_error(TimeoutError())
    monkeypatch.setattr(connection_keeper, "REMINDER_SECONDS", 0.0)
    await bus._on_error(TimeoutError())
    assert error_levels(caplog, "TimeoutError") == [logging.ERROR, logging.WARNING, logging.ERROR]


async def test_an_error_on_a_live_connection_is_always_an_error(server, caplog):
    async with connected_bus(server) as bus:
        for _ in range(2):
            await bus._on_error(ValueError("slow consumer"))
    assert error_levels(caplog, "slow consumer") == [logging.ERROR, logging.ERROR]


async def test_a_login_refused_during_an_ordinary_reconnect_is_survived(server):
    received: list[bytes] = []

    async def remember(message) -> None:
        received.append(message.data)

    async with connected_bus(server, recover=True) as bus:
        await bus.subscribe("QTE.engine.control", remember)
        server.refusals = 3
        server.peers[0].writer.close()
        await until(lambda: server.refusals == 0 and bus.is_connected)
        await until(lambda: server.peers[-1].subjects())
        server.peers[-1].deliver("QTE.engine.control", b"ping")
        await until(lambda: received)
    assert received == [b"ping"]


async def test_an_unconfirmed_replacement_is_not_counted_as_a_recovery(server, monkeypatch):
    """A client that cannot restore its subscriptions would be a deaf one."""
    async with connected_bus(server, recover=True) as bus:
        await bus.subscribe("QTE.engine.control", ignore)
        genuine_dial = bus._dial
        dialled = []

        async def dial_once_broken():
            client = await genuine_dial()
            dialled.append(client)
            if len(dialled) == 1:

                async def refuse_to_confirm(timeout):
                    raise TimeoutError

                client.flush = refuse_to_confirm
            return client

        monkeypatch.setattr(bus, "_dial", dial_once_broken)
        server.peers[0].refuse("Authorization Violation")
        await until(lambda: len(dialled) == 2 and bus.is_connected)
        assert dialled[0].is_closed
        assert bus.nc is dialled[1]


async def test_closing_while_the_connection_is_being_replaced_stops_the_attempts(server):
    bus = NatsBus(url=server.url, token="secret", recover=True)
    await bus.connect()
    server.refusals = 1000
    server.peers[0].refuse("Authorization Violation")
    await until(lambda: len(server.peers) > 1)
    await asyncio.wait_for(bus.close(), timeout=2)
    dials_at_close = len(server.peers)
    await asyncio.sleep(0.3)
    assert len(server.peers) == dials_at_close
    assert not bus.is_connected


async def test_a_deliberate_close_is_not_undone(server, caplog):
    async with connected_bus(server, recover=True):
        pass
    await asyncio.sleep(0.2)
    assert len(server.peers) == 1
    assert "for good" not in caplog.text


async def test_a_dropped_socket_is_left_to_the_client(server, caplog):
    async with connected_bus(server, recover=True) as bus:
        await bus.subscribe("QTE.engine.control", ignore)
        same_client = bus.nc
        server.peers[0].writer.close()
        await until(lambda: len(server.peers) == 2 and bus.is_connected)
        assert bus.nc is same_client
    assert "for good" not in caplog.text


async def test_without_recovery_the_owner_is_told_and_nothing_is_dialled(server):
    async with connected_bus(server) as bus:
        server.peers[0].refuse("Authorization Violation")
        await asyncio.wait_for(bus.wait_closed(), timeout=2)
        await asyncio.sleep(0.2)
        assert len(server.peers) == 1


def test_a_replacement_that_does_not_last_keeps_the_longer_delay(monkeypatch):
    monkeypatch.setattr(connection_keeper, "FIRST_DELAY_SECONDS", 1.0)
    monkeypatch.setattr(connection_keeper, "LONGEST_DELAY_SECONDS", 30.0)
    keeper = connection_keeper.ConnectionKeeper("probe", lambda: None, ignore)
    ceilings = []
    for attempts in (0, 1, 3, 5, 5000):
        keeper._attempts = attempts
        ceilings.append(max(keeper._delay() for _ in range(200)))
    assert [round(ceiling) for ceiling in ceilings[:3]] == [1, 2, 8]
    assert all(25 < ceiling <= 30 for ceiling in ceilings[3:])


async def test_every_long_running_service_asks_for_recovery(monkeypatch):
    from qte_bot.engine_client import EngineClient
    from qte_forecast.service import ForecastService
    from qte_shared.providers.mt5.history import IngesterHistorySource
    from qte_strategy_engine.broker_sink import BrokerSink
    from qte_strategy_engine.runner import StrategyRunner

    async def stay_offline(bus) -> None:
        return None

    monkeypatch.setattr(NatsBus, "connect", stay_offline)
    sink = BrokerSink(transport="nats")
    await sink.start()
    buses = {
        "runner": StrategyRunner(sink=sink).bus,
        "broker sink": sink._bus,
        "ingestion": bare_ingestion_service().bus,
        "ingester watch": IngesterHistorySource()._default_bus(),
        "forecast": ForecastService(planned=[], feeds=[]).bus,
        "bot": EngineClient()._bus,
    }
    assert [name for name, bus in buses.items() if bus._keeper is None] == []
