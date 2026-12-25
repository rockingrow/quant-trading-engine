"""One login per role on QTE's own NATS: the rights, and the script that applies them.

Nothing in this repository parses ``config/nats-roles.conf``: a subject changed
in Python and forgotten there fails only on a server, as a permission error in a
client's log. The rules are matched here the way NATS matches them. The start
script is cut out of ``docker-compose.yml`` and run with a stand-in for
``nats-server``, because what it refuses is the point of it.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import textwrap

import pytest

from qte_shared.bus import Subjects
from qte_shared.config import REPO_ROOT
from qte_shared.providers.mt5 import Mt5Settings

ROLES_FILE = REPO_ROOT / "config" / "nats-roles.conf"
NATIVE_FILE = REPO_ROOT / "config" / "nats.conf"

INGESTER_INBOX = "_INBOX_ingester.abc.1"
QTE_INBOX = "_INBOX_qte.abc.1"
BAR_SUBJECT = "INGESTER.bar.closed.mt5.XAUUSD.M15"


def _without_comments(path) -> str:
    return re.sub(r"(?m)#.*$", "", path.read_text(encoding="utf-8"))


def _allowed(direction: str) -> list[str]:
    """What the ``ingester`` login may do; the file has no ``deny`` rule."""
    _, found, login = _without_comments(ROLES_FILE).partition('user: "ingester"')
    assert found
    rule = re.search(rf"{direction}: \{{\s*allow: \[(.*?)\]\s*\}}", login, re.DOTALL)
    assert rule, f"no {direction} rule"
    return re.findall(r'"([^"]+)"', rule.group(1))


def _matches(pattern: str, subject: str) -> bool:
    wanted, given = pattern.split("."), subject.split(".")
    for position, token in enumerate(wanted):
        if token == ">":
            return len(given) > position
        if position >= len(given) or token not in ("*", given[position]):
            return False
    return len(wanted) == len(given)


def _may(direction: str, subject: str) -> bool:
    return any(_matches(pattern, subject) for pattern in _allowed(direction))


def test_the_ingester_can_do_its_job_on_the_subjects_qte_expects():
    provider = Mt5Settings(_env_file=None)

    assert _matches(provider.subject_filter, BAR_SUBJECT)
    assert _may("publish", BAR_SUBJECT)
    assert _may("publish", provider.online_subject)
    assert _may("publish", f"$JS.API.STREAM.INFO.{provider.stream}")
    assert _may("subscribe", provider.history_subject("XAUUSD", "M15"))
    assert _may("subscribe", INGESTER_INBOX)
    assert "allow_responses: true" in _without_comments(ROLES_FILE)


@pytest.mark.parametrize(
    "subject",
    [
        Subjects().engine_control(),
        Subjects().ingestion_control(),
        Subjects().forecast_control(),
        Subjects().signal_emitted(),
        Subjects().candle_closed("XAUUSD", "M15"),
        "SIGNALS.any_strategy",
        "INGESTER_RPC.history.mt5.XAUUSD.M15",
        "_INBOX.abc.1",
        QTE_INBOX,
        INGESTER_INBOX,
        # A stream's creator picks where it republishes, past every rule here.
        "$JS.API.STREAM.CREATE.INGESTER",
        "$JS.API.STREAM.UPDATE.INGESTER",
        "$JS.API.STREAM.DELETE.INGESTER",
        "$JS.API.STREAM.PURGE.INGESTER",
        "$JS.API.STREAM.DELETE.SIGNALS",
        "$JS.API.CONSUMER.CREATE.INGESTER",
        "$JS.ACK.INGESTER.consumer.1.1.1.1.0",
    ],
)
def test_the_ingester_may_not_publish(subject):
    assert not _may("publish", subject)


@pytest.mark.parametrize(
    "subject", ["_INBOX.abc.1", QTE_INBOX, BAR_SUBJECT, Subjects().engine_control()]
)
def test_the_ingester_may_not_listen_to_others(subject):
    assert not _may("subscribe", subject)


def test_the_ingester_cannot_send_itself_a_request():
    """``allow_responses`` opens the reply subject of whatever it receives."""
    for pattern in _allowed("subscribe"):
        assert not _may("publish", pattern.replace(">", "any.token"))


def test_the_file_holds_no_password_and_keeps_the_store():
    contents = ROLES_FILE.read_text(encoding="utf-8")
    assert re.findall(r"password:\s*(\S+)", contents) == [
        "$QTE_NATS__TOKEN",
        "$QTE_NATS__INGESTER_TOKEN",
    ]
    # Another store would leave the stream behind when the switch is flipped.
    stores = [
        re.search(r"jetstream \{.*?\}", _without_comments(path), re.DOTALL).group(0)
        for path in (ROLES_FILE, NATIVE_FILE)
    ]
    # Without `strict` a server before 2.12 lets a redirected acknowledgement purge.
    assert "strict: true" in stores[0]
    assert stores[0].replace("strict: true", "").split() == stores[1].split()


# ── The start script ──────────────────────────────────────────────────────


@pytest.fixture
def start_server(tmp_path):
    """Run the script; the stand-in prints its arguments and the passwords."""
    shell = shutil.which("sh")
    if shell is None:
        pytest.skip("no POSIX shell to run the start script with")
    compose = (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    block = re.search(r"\n  nats:\n.*?- \|\n(.*?)\n    volumes:", compose, re.DOTALL)
    assert block
    script = textwrap.dedent(block.group(1)).replace("$$", "$")
    # A function cannot be exec'ed, and the hand-over is not what is tested.
    script = re.sub(r"\bexec nats-server (.*)", r"stand_in \1; exit 0", script)
    logins_seen = '"$QTE_NATS__TOKEN $QTE_NATS__INGESTER_TOKEN"'
    script = f'stand_in() {{ echo "$@"; echo {logins_seen}; }}\n{script}'

    def start(user: str, token: str, ingester_token: str) -> subprocess.CompletedProcess:
        logins = {
            "QTE_NATS__USER": user,
            "QTE_NATS__TOKEN": token,
            "QTE_NATS__INGESTER_TOKEN": ingester_token,
        }
        return subprocess.run(
            [shell, "-c", script],
            env={**os.environ, **logins},
            capture_output=True,
            text=True,
            timeout=20,
        )

    return start


def test_a_blank_user_starts_the_shared_token_config_untouched(start_server):
    started = start_server("", "any $ token", "")
    assert started.stdout.splitlines() == ["-c /etc/nats/nats.conf", "any $ token "]


def test_the_passwords_are_quoted_so_an_all_digit_one_is_text(start_server):
    started = start_server("qte", "123456", "aZ09_.~+/=-")
    assert started.returncode == 0, started.stderr
    assert started.stdout.splitlines() == [
        "-c /etc/nats/nats-roles.conf",
        '"123456" "aZ09_.~+/=-"',
    ]


@pytest.mark.parametrize(
    ("user", "token", "ingester_token", "reason"),
    [
        ("engine", "first", "second", "must be blank or 'qte'"),
        ("qte", "", "second", "QTE_NATS__TOKEN is not set"),
        ("qte", "first", "", "QTE_NATS__INGESTER_TOKEN is not set"),
        ("qte", "same", "same", "must differ"),
        ("qte", 'with"quote', "second", "letters, digits"),
        ("qte", "first", "back\\slash", "letters, digits"),
        ("qte", "first", "$2a$hash", "letters, digits"),
        ("qte", "first", "two words", "letters, digits"),
        ("qte", "first", "two\nlines", "letters, digits"),
    ],
)
def test_the_server_does_not_start_on_an_unsafe_login(
    start_server, user, token, ingester_token, reason
):
    refused = start_server(user, token, ingester_token)
    assert refused.returncode == 1
    assert reason in refused.stderr
    assert refused.stdout == ""
