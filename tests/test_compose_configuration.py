"""Render Compose with synthetic configuration; no daemon or live services needed."""

import json
import os
import re
import shutil
import subprocess

import pytest
from sqlalchemy.engine import make_url

from qte_shared.config import REPO_ROOT, PostgresSettings

APPLICATIONS = ("data-ingestion", "strategy-runner", "db-migrate")

# NATS authenticates every connection, and the compose file declares the token
# as a required variable, so rendering at all needs one. Every case that is not
# about the token itself gets this placeholder.
TAILNET_TOKEN = "synthetic-tailnet-token"


@pytest.fixture(scope="module")
def docker_command():
    executable = shutil.which("docker")
    if executable is None:
        pytest.skip("Docker CLI is unavailable for Compose rendering")
    version = subprocess.run(
        [executable, "compose", "version"], capture_output=True, text=True, timeout=15
    )
    if version.returncode:
        pytest.skip("Docker Compose plugin is unavailable")
    return executable


@pytest.fixture
def render_compose(tmp_path, docker_command):
    def render_document(
        environment_values=None,
        *,
        overlay=None,
        profiles=(),
        services_only=False,
        expect_failure=False,
    ):
        settings_by_variable = {"QTE_NATS__TOKEN": TAILNET_TOKEN, **(environment_values or {})}
        environment_file = tmp_path / ".env"
        environment_file.write_text(
            "\n".join(
                f"{variable}='{setting}'" for variable, setting in settings_by_variable.items()
            )
            + "\n",
            encoding="utf-8",
        )
        process_environment = {
            variable: setting
            for variable, setting in os.environ.items()
            # The Makefile exports the Tailscale switch's outputs to every
            # recipe, `make test` included.
            if not variable.startswith(
                (
                    "QTE_",
                    "POSTGRES_",
                    "COMPOSE_",
                    "DOCKER_",
                    "TAILSCALE_",
                    "PRIVATE_BIND_ADDRESS",
                    "TAILNET_",
                )
            )
        }
        command = [
            docker_command,
            "compose",
            "--project-directory",
            str(tmp_path),
            "--env-file",
            str(environment_file),
            "-f",
            str(REPO_ROOT / "docker-compose.yml"),
        ]
        if overlay:
            command.extend(["-f", str(REPO_ROOT / overlay)])
        for profile in profiles:
            command.extend(["--profile", profile])
        command.extend(
            ["config", "--services"] if services_only else ["config", "--format", "json"]
        )
        completed = subprocess.run(
            command, env=process_environment, capture_output=True, text=True, timeout=20
        )
        if expect_failure:
            assert completed.returncode != 0, completed.stdout
            return completed.stderr
        assert completed.returncode == 0, completed.stderr
        return completed.stdout.splitlines() if services_only else json.loads(completed.stdout)

    return render_document


@pytest.mark.parametrize(
    "credentials",
    [
        {},
        {
            "POSTGRES_USER": "reader@desk",
            "POSTGRES_PASSWORD": 'synthetic@:/?#%$&" value',
            "POSTGRES_DB": "custom_audit",
            "QTE_POSTGRES__DSN": "postgresql+asyncpg://ignored:ignored@localhost/host_only",
        },
    ],
)
def test_application_and_migration_urls_match_postgres_credentials(
    render_compose, monkeypatch, credentials
):
    document = render_compose(credentials)
    database_environment = document["services"]["postgres-audit"]["environment"]
    for application in APPLICATIONS:
        application_environment = document["services"][application]["environment"]
        for variable, setting in application_environment.items():
            monkeypatch.setenv(variable, setting)
        database_url = make_url(PostgresSettings().dsn)
        assert database_url.username == database_environment["POSTGRES_USER"]
        assert database_url.password == database_environment["POSTGRES_PASSWORD"]
        assert database_url.database == database_environment["POSTGRES_DB"]
        assert database_url.host == "postgres-audit"
        assert database_url.port == 5432


def test_explicit_container_dsn_reaches_every_application(render_compose, monkeypatch):
    explicit_dsn = "postgresql+asyncpg://external:synthetic%40pass@database.example:6432/audit"
    document = render_compose({"QTE_CONTAINER_POSTGRES_DSN": explicit_dsn})
    for application in APPLICATIONS:
        for variable, setting in document["services"][application]["environment"].items():
            monkeypatch.setenv(variable, setting)
        assert PostgresSettings().dsn == explicit_dsn


# Every service that claims a Redis namespace and so has to outlive Docker's
# default kill timeout to release it. Ingestion was missing one and stranded
# its claim on a deploy, refusing every container that followed.
OWNERSHIP_CLAIMING_SERVICES = ("strategy-runner", "data-ingestion")


def makefile_list(variable):
    """The words the Makefile assigns to ``variable`` with ``:=``."""
    for line in (REPO_ROOT / "Makefile").read_text(encoding="utf-8").splitlines():
        if line.startswith(f"{variable} :="):
            return tuple(line.split(":=", 1)[1].split())
    raise AssertionError(f"Makefile does not define {variable}")


def grace_period_seconds(grace_period):
    """A compose ``stop_grace_period`` as whole seconds."""
    duration = re.fullmatch(r"(?:(\d+)m)?(?:(\d+)s)?", grace_period)
    assert duration is not None, grace_period
    return int(duration[1] or 0) * 60 + int(duration[2] or 0)


@pytest.mark.parametrize("service_name", OWNERSHIP_CLAIMING_SERVICES)
@pytest.mark.parametrize("overlay", [None, "docker-compose.prod.yml"])
def test_claim_holders_outlive_dockers_default_kill_timeout(render_compose, overlay, service_name):
    # Killed ten seconds into shutdown, neither service reaches the release of
    # its Redis ownership claim -- it comes last, after the tasks are cancelled,
    # the feeds or the sink are stopped and Telegram has been told -- so the
    # claim is stranded and the next container is refused.
    document = render_compose({"QTE_ENV": "dev"}, overlay=overlay)
    grace_period = document["services"][service_name]["stop_grace_period"]
    assert grace_period_seconds(grace_period) >= 60


def test_the_makefile_pre_stops_exactly_the_services_that_hold_a_claim(render_compose):
    # `make down` addresses the project by name, which cannot read
    # stop_grace_period out of the compose file, so it stops these by hand on
    # OWNER_STOP_TIMEOUT first. A service with a grace period but missing from
    # that list is killed at ten seconds anyway and the longer period in the
    # compose file is a promise nothing keeps.
    document = render_compose({"QTE_ENV": "dev"})
    with_grace_period = {
        service_name
        for service_name, definition in document["services"].items()
        if "stop_grace_period" in definition
    }
    assert with_grace_period == set(OWNERSHIP_CLAIMING_SERVICES)
    assert set(makefile_list("OWNER_CLAIM_SERVICES")) == with_grace_period
    # At least the longest grace period it stands in for, not one exact value:
    # `docker stop --timeout` shorter than the period the compose file promises
    # kills the release the period was widened to allow.
    stop_timeout = int(makefile_list("OWNER_STOP_TIMEOUT")[0])
    for service_name in with_grace_period:
        periods = document["services"][service_name]["stop_grace_period"]
        assert stop_timeout >= grace_period_seconds(periods), service_name


def test_runner_startup_prepares_only_the_chart_directory_for_png_exports():
    makefile = (REPO_ROOT / "Makefile").read_text(encoding="utf-8")
    for target in ("up", "start", "start-prod", "restart", "dev"):
        requirements = makefile.split(f"\n{target}:", 1)[1].split("##", 1)[0].split()
        assert "chart-directory" in requirements
    recipe = makefile.split("\nchart-directory:", 1)[1].split("\n\n", 1)[0]
    assert "$(CURDIR)/data/chart_png:/mount" in recipe
    assert "chown $(CONTAINER_UID)" in recipe
    assert "chown -R" not in recipe and "chmod -R" not in recipe


def test_startup_creates_the_models_directory_before_the_bot_mounts_it():
    # The bot mounts __forecasts__/ whether or not the forecast service runs, and
    # Docker would create a missing source as root: a later clone into it, or a
    # `make forecast-mount`, would be refused.
    makefile = (REPO_ROOT / "Makefile").read_text(encoding="utf-8")
    for target in ("up", "start", "start-prod", "restart", "dev"):
        requirements = makefile.split(f"\n{target}:", 1)[1].split("##", 1)[0].split()
        assert "forecast-directory" in requirements, target
    recipe = makefile.split("\nforecast-directory:", 1)[1].split("\n\n", 1)[0]
    assert "mkdir -p $(FORECASTS_DIR)" in recipe
    assert "docker" not in recipe


def test_the_ownership_pre_flight_starts_what_it_reads_the_claim_through():
    # The check reads the claim from Redis and pings NATS for a process that
    # answers for it. On the `make stop` -> `make start-prod` redeploy both are
    # down, so it reported "not checked" and the deploy walked into the crash
    # loop it exists to prevent.
    makefile = (REPO_ROOT / "Makefile").read_text(encoding="utf-8")
    preflight = makefile.split("\nowner-preflight:\n", 1)[1].split("\n\n", 1)[0]
    assert "redis-cache nats" in preflight
    assert "--wait" in preflight
    assert "qte-control owner check" in preflight
    # Started on the production file set, or the base file alone resolves
    # QTE_ENV to dev and the check reads a different namespace than the deploy.
    assert "$(PROD_COMPOSE_FILES)" in preflight


def test_default_startup_excludes_simulator_and_production_overlay_sets_mode(render_compose):
    services = render_compose({"QTE_ENV": "prod"}, services_only=True)
    assert "market-simulator" not in services
    assert "strategy-audit" not in services
    assert set(APPLICATIONS).issubset(services)
    document = render_compose({"QTE_ENV": "dev"}, overlay="docker-compose.prod.yml")
    for application in APPLICATIONS:
        assert document["services"][application]["environment"]["QTE_ENV"] == "prod"


def test_dev_profile_starts_simulator_in_dev_even_with_a_production_dotenv(render_compose):
    document = render_compose(
        {"QTE_ENV": "prod"}, overlay="docker-compose.dev.yml", profiles=("dev",)
    )
    for application in (*APPLICATIONS, "market-simulator"):
        assert document["services"][application]["environment"]["QTE_ENV"] == "dev"


def test_infrastructure_recovers_with_apps_and_migration_remains_one_shot(render_compose):
    document = render_compose()
    for service_name in ("redis-cache", "postgres-audit", "nats", *APPLICATIONS[:2]):
        assert document["services"][service_name]["restart"] == "unless-stopped"
    assert document["services"]["db-migrate"]["restart"] == "no"


def test_modes_and_providers_use_disjoint_volumes_even_with_a_project_override(render_compose):
    volumes_seen = set()
    for execution_mode, provider in (
        ("dev", "simulator"),
        ("dev", "tiingo"),
        ("shadow", "tiingo"),
        ("live", "tiingo"),
    ):
        environment = "dev" if execution_mode == "dev" else "prod"
        document = render_compose(
            {
                "QTE_ENV": environment,
                "QTE_STATE__MODE": execution_mode,
                "QTE_MARKET_DATA__PROVIDER": provider,
                "COMPOSE_PROJECT_NAME": "same-project",
            }
        )
        volume_names = {volume["name"] for volume in document["volumes"].values()}
        assert not volume_names & volumes_seen
        volumes_seen.update(volume_names)
        for application in APPLICATIONS:
            configuration = document["services"][application]["environment"]
            assert configuration["QTE_STATE__MODE"] == execution_mode
            assert configuration["QTE_MARKET_DATA__PROVIDER"] == provider


def test_several_providers_name_the_stack_by_their_key(render_compose):
    document = render_compose(
        {
            "QTE_ENV": "prod",
            "QTE_STATE__MODE": "shadow",
            "QTE_MARKET_DATA__PROVIDER": "mt5,binance",
            "QTE_STATE__PROVIDER_KEY": "binance-mt5",
        }
    )
    assert document["name"] == "qte-prod-shadow-binance-mt5"
    assert {volume["name"] for volume in document["volumes"].values()} == {
        f"qte-prod-shadow-binance-mt5-{store}" for store in ("redis", "postgres", "nats")
    }
    for application in APPLICATIONS:
        configuration = document["services"][application]["environment"]
        assert configuration["QTE_MARKET_DATA__PROVIDER"] == "mt5,binance"
        assert configuration["QTE_STATE__PROVIDER_KEY"] == "binance-mt5"


def test_dev_overlay_cannot_mount_a_production_live_volume(render_compose):
    document = render_compose(
        {"QTE_ENV": "prod", "QTE_STATE__MODE": "live"},
        overlay="docker-compose.dev.yml",
        profiles=("dev",),
    )
    assert document["name"] == "qte-dev-dev-tiingo"
    assert all(
        volume["name"].startswith("qte-dev-dev-tiingo-") for volume in document["volumes"].values()
    )
    assert all(
        document["services"][application]["environment"]["QTE_STATE__MODE"] == "dev"
        for application in (*APPLICATIONS, "market-simulator")
    )


def test_production_overlay_uses_its_forced_environment_in_volume_names(render_compose):
    document = render_compose(
        {"QTE_ENV": "dev", "QTE_STATE__MODE": "shadow"}, overlay="docker-compose.prod.yml"
    )
    assert document["name"] == "qte-prod-shadow-tiingo"
    assert all(
        volume["name"].startswith("qte-prod-shadow-tiingo-")
        for volume in document["volumes"].values()
    )


def test_nats_serves_the_tailnet_token_and_refuses_to_render_without_one(render_compose):
    """The server reads the same token the clients send, or the stack does not start.

    A bus that comes up unauthenticated is worse than one that fails: it is
    reachable by every device on the tailnet and nothing in the logs says so.
    Compose refuses to render instead. The applications dial the `nats` service
    directly, since a container cannot resolve the tailnet address .env carries.
    """
    document = render_compose()
    assert document["services"]["nats"]["environment"]["QTE_NATS__TOKEN"] == TAILNET_TOKEN
    for application in APPLICATIONS:
        assert (
            document["services"][application]["environment"]["QTE_NATS__URL"] == "nats://nats:4222"
        )

    refusal = render_compose({"QTE_NATS__TOKEN": ""}, expect_failure=True)
    assert "QTE_NATS__TOKEN" in refusal


def test_the_nats_logins_reach_the_server_and_are_off_by_default(render_compose):
    server = render_compose()["services"]["nats"]["environment"]
    assert (server["QTE_NATS__USER"], server["QTE_NATS__INGESTER_TOKEN"]) == ("", "")

    server = render_compose({"QTE_NATS__USER": "qte", "QTE_NATS__INGESTER_TOKEN": "second"})
    environment = server["services"]["nats"]["environment"]
    assert environment["QTE_NATS__USER"] == "qte"
    assert environment["QTE_NATS__INGESTER_TOKEN"] == "second"


# ── Tailscale ─────────────────────────────────────────────────────────────
#
# Three files describe one setup and nothing this repository runs validates
# them together: docker-compose.yml (the `tailscale` node and the relay), the
# Makefile (which turns TAILSCALE_ENABLED into the variables compose reads) and
# config/tailscale/serve.json (what the node exposes on the tailnet). A drift
# between them fails only on a server, as a NATS client that cannot connect.

PRIVATE_PORT_SERVICES = ("redis-cache", "postgres-audit", "nats")
# What the Makefile exports with TAILSCALE_ENABLED=true.
TAILSCALE_ON = {
    "PRIVATE_BIND_ADDRESS": "127.0.0.1",
    "TAILNET_BROKER_NATS_URL": "nats://broker-nats-relay:4222",
}


def makefile_assignment(variable):
    """The value the Makefile gives ``variable`` when Tailscale is on."""
    for line in (REPO_ROOT / "Makefile").read_text(encoding="utf-8").splitlines():
        if line.startswith(f"{variable} := $(if $(TAILSCALE_ACTIVE),"):
            return line.split(",")[1]
    raise AssertionError(f"Makefile does not set {variable} from TAILSCALE_ACTIVE")


def test_tailscale_off_keeps_the_stack_and_its_ports_as_before(render_compose):
    services = render_compose(services_only=True)
    assert "tailscale" not in services
    assert "broker-nats-relay" not in services

    document = render_compose()
    for service_name in PRIVATE_PORT_SERVICES:
        for mapping in document["services"][service_name]["ports"]:
            assert mapping["host_ip"] == "0.0.0.0", (service_name, mapping)
    runner_environment = document["services"]["strategy-runner"]["environment"]
    assert runner_environment["ALGO_BROKER__NATS_URL"] == "nats://host.docker.internal:4222"

    override = "nats://broker.example:2701"
    document = render_compose({"ALGO_CONTAINER_BROKER_NATS_URL": override})
    runner_environment = document["services"]["strategy-runner"]["environment"]
    assert runner_environment["ALGO_BROKER__NATS_URL"] == override


def test_tailscale_on_binds_private_ports_locally_and_sends_signals_over_the_relay(
    render_compose,
):
    document = render_compose(
        {**TAILSCALE_ON, "ALGO_CONTAINER_BROKER_NATS_URL": "nats://host.docker.internal:2701"},
        profiles=("tailscale",),
    )
    services = document["services"]
    for service_name in PRIVATE_PORT_SERVICES:
        for mapping in services[service_name]["ports"]:
            assert mapping["host_ip"] == "127.0.0.1", (service_name, mapping)
    # The relay wins over the host route: the broker's NATS is not on the host.
    for application in APPLICATIONS:
        assert (
            services[application]["environment"]["ALGO_BROKER__NATS_URL"]
            == TAILSCALE_ON["TAILNET_BROKER_NATS_URL"]
        )


def test_makefile_exports_what_compose_expects(render_compose):
    assert makefile_assignment("PRIVATE_BIND_ADDRESS") == TAILSCALE_ON["PRIVATE_BIND_ADDRESS"]
    relay_url = makefile_assignment("TAILNET_BROKER_NATS_URL")
    assert relay_url == TAILSCALE_ON["TAILNET_BROKER_NATS_URL"]

    services = render_compose(TAILSCALE_ON, profiles=("tailscale",))["services"]
    relay_host, relay_port = relay_url.removeprefix("nats://").split(":")
    listen, _ = services[relay_host]["command"]
    assert listen.startswith(f"TCP-LISTEN:{relay_port},")


def test_tailscale_node_logs_in_once_as_an_engine(render_compose):
    services = render_compose(
        {**TAILSCALE_ON, "TAILSCALE_HOSTNAME": "engine-node"}, profiles=("tailscale",)
    )["services"]
    node = services["tailscale"]
    environment = node["environment"]

    assert node["profiles"] == ["tailscale"]
    # Without TS_AUTH_ONCE a restart would log in again with a spent key.
    assert environment["TS_AUTH_ONCE"] == "true"
    assert environment["TS_HOSTNAME"] == "engine-node"
    # The broker's tailnet policy grants tag:engine its NATS port.
    assert environment["TS_EXTRA_ARGS"] == "--advertise-tags=tag:engine"
    serve_mount = next(volume for volume in node["volumes"] if volume["target"] == "/config")
    assert serve_mount["source"].replace("\\", "/").endswith("config/tailscale")
    assert environment["TS_SERVE_CONFIG"].startswith("/config/")


def test_relay_dials_the_broker_through_the_node_socks5_proxy(render_compose):
    services = render_compose(
        {**TAILSCALE_ON, "TAILSCALE_BROKER_HOSTNAME": "broker-node"}, profiles=("tailscale",)
    )["services"]
    relay = services["broker-nats-relay"]
    socks_port = services["tailscale"]["environment"]["TS_SOCKS5_SERVER"].rsplit(":", 1)[1]

    assert relay["profiles"] == ["tailscale"]
    _, connect = relay["command"]
    # The broker's own serve.json forwards its tailnet port 4222 to its NATS.
    assert connect == f"SOCKS5-CONNECT:tailscale:{socks_port}:broker-node:4222"
    # The proxy is for this stack's containers only, never the host's network.
    assert not services["tailscale"].get("ports")


def test_serve_forwards_reach_the_ports_the_services_listen_on(render_compose):
    services = render_compose(TAILSCALE_ON, profiles=("tailscale",))["services"]
    serve_config = json.loads(
        (REPO_ROOT / "config" / "tailscale" / "serve.json").read_text(encoding="utf-8")
    )
    forwards = serve_config["TCP"]

    # The MT5 ingester's only way in with Tailscale on.
    assert forwards["4222"]["TCPForward"] == "nats:4222"
    for tailnet_port, handler in forwards.items():
        service_name, port = handler["TCPForward"].rsplit(":", 1)
        assert service_name in services, f"tailnet port {tailnet_port} forwards to {service_name}"
        listening = {str(mapping["target"]) for mapping in services[service_name]["ports"]}
        assert port in listening, f"{service_name} does not listen on {port}"


def test_every_book_has_its_own_tailnet_identity(render_compose):
    document = render_compose(
        {"QTE_ENV": "prod", "QTE_STATE__MODE": "live", **TAILSCALE_ON},
        overlay="docker-compose.dev.yml",
        profiles=("dev", "tailscale"),
    )
    assert document["volumes"]["tailscale-data"]["name"] == "qte-dev-dev-tiingo-tailscale"

    document = render_compose(
        {"QTE_ENV": "dev", "QTE_STATE__MODE": "shadow", **TAILSCALE_ON},
        overlay="docker-compose.prod.yml",
        profiles=("tailscale",),
    )
    assert document["volumes"]["tailscale-data"]["name"] == "qte-prod-shadow-tiingo-tailscale"


def read_tailnet_policy():
    """config/tailscale/policy.hujson as plain JSON: ``//`` comments outside
    strings and trailing commas dropped."""
    text = (REPO_ROOT / "config" / "tailscale" / "policy.hujson").read_text(encoding="utf-8")
    characters: list[str] = []
    in_string = False
    position = 0
    while position < len(text):
        character = text[position]
        if in_string:
            characters.append(character)
            if character == "\\":
                characters.append(text[position + 1])
                position += 1
            elif character == '"':
                in_string = False
        elif character == '"':
            in_string = True
            characters.append(character)
        elif text.startswith("//", position):
            while position < len(text) and text[position] != "\n":
                position += 1
            continue
        else:
            characters.append(character)
        position += 1
    return json.loads(re.sub(r",(\s*[}\]])", r"\1", "".join(characters)))


def test_every_tag_the_policy_uses_is_owned():
    policy = read_tailnet_policy()
    used: set[str] = set()
    for grant in policy["grants"]:
        used.update(grant["src"] + grant["dst"])
    for case in policy["tests"]:
        used.add(case["src"])
        used.update(case.get("accept", []) + case.get("deny", []))
    tags = {":".join(entry.split(":")[:2]) for entry in used if entry.startswith("tag:")}

    assert tags <= set(policy["tagOwners"]), sorted(tags - set(policy["tagOwners"]))


def test_engine_node_advertises_an_owned_tag(render_compose):
    services = render_compose(TAILSCALE_ON, profiles=("tailscale",))["services"]
    extra_arguments = services["tailscale"]["environment"]["TS_EXTRA_ARGS"]
    advertised = re.search(r"--advertise-tags=(\S+)", extra_arguments).group(1).split(",")

    assert set(advertised) <= set(read_tailnet_policy()["tagOwners"])


def test_every_port_granted_to_the_engine_is_served():
    served_ports = set(
        json.loads((REPO_ROOT / "config" / "tailscale" / "serve.json").read_text())["TCP"]
    )
    for grant in read_tailnet_policy()["grants"]:
        if "tag:engine" not in grant["dst"]:
            continue
        for rule in grant["ip"]:
            if rule != "*":
                assert rule.split(":")[-1] in served_ports, f"{rule} is granted but not served"


def test_the_relay_port_is_granted_from_engine_to_broker(render_compose):
    services = render_compose(TAILSCALE_ON, profiles=("tailscale",))["services"]
    broker_port = services["broker-nats-relay"]["command"][1].rsplit(":", 1)[1]
    granted = [
        grant
        for grant in read_tailnet_policy()["grants"]
        if "tag:engine" in grant["src"]
        and "tag:broker" in grant["dst"]
        and f"tcp:{broker_port}" in grant["ip"]
    ]
    assert granted, f"no grant lets tag:engine reach tag:broker:{broker_port}"


# ── The forecast service ──────────────────────────────────────────────────

#: Secrets of `.env` the forecast container has no use for. It runs private
#: model code, so what it is never given it can never leak or misuse.
FORECAST_WITHHELD = {
    "ALGO_BROKER__TOKEN": "broker-secret",
    "ALGO_BROKER__NATS_TOKEN": "broker-nats-secret",
    "QTE_BOT__TELEGRAM_TOKEN": "bot-secret",
    "QTE_DATA_PROVIDER_API_KEY": "vendor-secret",
    "QTE_MT5__NATS_TOKEN": "ingester-secret",
    "QTE_NATS__INGESTER_TOKEN": "ingester-login-secret",
    "TAILSCALE_AUTHKEY": "tailnet-secret",
    # An address may carry a login, and no model has a reason to reach the broker.
    "ALGO_BROKER__NATS_URL": "nats://user:first-login@broker:4222",
    "ALGO_CONTAINER_BROKER_NATS_URL": "nats://user:second-login@broker:4222",
    "ALGO_BROKER__HTTP_URL": "http://user:third-login@broker:8080",
}


def test_the_forecast_service_is_off_until_its_profile_is_asked_for(render_compose):
    assert "qte-forecast" not in render_compose(services_only=True)
    assert "qte-forecast" in render_compose(profiles=("forecast",), services_only=True)


def test_the_forecast_container_is_given_no_credential_it_does_not_use(render_compose):
    document = render_compose(
        {**FORECAST_WITHHELD, "QTE_TELEGRAM__BOT_TOKEN": "telegram"}, profiles=("forecast",)
    )
    environment = document["services"]["qte-forecast"]["environment"]
    rendered = json.dumps(environment)
    for variable, secret in FORECAST_WITHHELD.items():
        assert environment[variable] == "", variable
        assert secret not in rendered
    # What it does use is still there.
    assert environment["QTE_NATS__TOKEN"] == TAILNET_TOKEN
    assert environment["QTE_TELEGRAM__BOT_TOKEN"] == "telegram"


def test_the_forecast_container_reaches_the_database_the_engine_uses(render_compose):
    """Forecasts are kept there; under any other name the login stays withheld."""
    document = render_compose(
        {
            "POSTGRES_PASSWORD": "postgres-secret",
            "QTE_CONTAINER_POSTGRES_DSN": "postgresql+asyncpg://u:p@db/audit",
        },
        profiles=("forecast",),
    )
    services = document["services"]
    environment = services["qte-forecast"]["environment"]
    runner = services["strategy-runner"]["environment"]
    for variable in ("QTE_POSTGRES__DSN", "QTE_POSTGRES__PASSWORD", "QTE_POSTGRES__HOSTNAME"):
        assert environment[variable] == runner[variable] != "", variable
    assert environment["POSTGRES_PASSWORD"] == ""
    assert environment["QTE_CONTAINER_POSTGRES_DSN"] == ""


def test_the_forecast_service_is_fenced_off_from_the_trading_stack(render_compose):
    services = render_compose(profiles=("forecast",))["services"]
    forecast = services["qte-forecast"]
    for service_name, definition in services.items():
        assert "qte-forecast" not in definition.get("depends_on", {}), service_name
    assert set(forecast["depends_on"]) == {
        "redis-cache",
        "nats",
        "postgres-audit",
        "db-migrate",
    }
    assert int(forecast["mem_limit"]) <= 512 * 1024 * 1024
    assert float(forecast["cpus"]) <= 1
    mounts = {volume["target"]: volume for volume in forecast["volumes"]}
    assert mounts["/app/__forecasts__"]["read_only"]
    assert "/app/__strategies__" not in mounts
    assert forecast["build"]["args"]["PLUGIN_REQUIREMENTS"] == "forecast-requirements.txt"


@pytest.mark.parametrize(
    ("overlay", "environment"),
    [("docker-compose.prod.yml", "prod"), ("docker-compose.dev.yml", "dev")],
)
def test_the_forecast_service_reads_the_namespace_the_overlay_trades(
    render_compose, overlay, environment
):
    """A different QTE_ENV is a different Redis prefix: it would find no candles."""
    services = render_compose({"QTE_ENV": "dev"}, overlay=overlay, profiles=("forecast",))[
        "services"
    ]
    expected = services["data-ingestion"]["environment"]
    for variable in ("QTE_ENV", "QTE_STATE__MODE"):
        assert services["qte-forecast"]["environment"][variable] == expected[variable]
    assert services["qte-forecast"]["environment"]["QTE_ENV"] == environment


def test_a_broken_model_repository_stops_only_a_stack_that_runs_forecasts():
    makefile = (REPO_ROOT / "Makefile").read_text(encoding="utf-8")
    assert "FORECAST_PREREQUISITES := $(if $(FORECAST_ACTIVE),forecast-requirements,)" in makefile
    for target in ("up", "start", "start-prod", "dev", "build", "build-prod", "restart"):
        requirements = makefile.split(f"\n{target}:", 1)[1].split("##", 1)[0].split()
        assert "$(FORECAST_PREREQUISITES)" in requirements, target
        assert "forecast-requirements" not in requirements, target


def test_restart_recreates_the_forecast_service_with_the_trading_ones():
    """A model deploy is `forecast-mount` then `restart`, as a strategy deploy is."""
    makefile = (REPO_ROOT / "Makefile").read_text(encoding="utf-8")
    assert "data-ingestion strategy-runner $(FORECAST_SERVICES))" in makefile
    restart = makefile.split("\nrestart:", 1)[1].split("\n\n", 1)[0]
    assert "up -d --build --no-deps --force-recreate" in restart
    assert "$(RESTART_SERVICES)" in restart
    # `forecast-restart` stays for a change that must not touch the runner.
    assert "\nforecast-restart:" in makefile


def test_the_forecast_targets_need_no_console_script():
    """A pulled checkout has the module at once, and the script only after a sync."""
    makefile = (REPO_ROOT / "Makefile").read_text(encoding="utf-8")
    assert "--no-sync qte-" not in makefile
    for target in ("forecast-mount", "forecast-check"):
        recipe = makefile.split(f"\n{target}:", 1)[1].split("\n\n", 1)[0]
        assert "$(forecast_check)" in recipe, target


def test_a_new_secret_in_env_example_must_be_withheld_or_claimed_by_the_forecast_service(
    render_compose,
):
    """env_file hands the container the whole `.env`, so blanking is opt-out."""
    template = (REPO_ROOT / ".env.example").read_text(encoding="utf-8")
    secrets = set(
        re.findall(
            r"^#?((?:QTE|ALGO|POSTGRES|TAILSCALE)\w*(?:TOKEN|KEY|PASSWORD|DSN)|ALGO\w*URL)=",
            template,
            re.M,
        )
    )
    used = {"QTE_NATS__TOKEN", "QTE_TELEGRAM__BOT_TOKEN", "QTE_TELEGRAM__LOG_BOT_TOKEN"}
    # Not a credential: the provider list, joined.
    used.add("QTE_STATE__PROVIDER_KEY")
    # The engine's own database, where the forecasts are kept.
    used |= {"QTE_POSTGRES__DSN", "QTE_POSTGRES__PASSWORD"}
    environment = render_compose(profiles=("forecast",))["services"]["qte-forecast"]["environment"]
    assert secrets - used
    for variable in secrets - used:
        assert environment.get(variable) == "", f"{variable} reaches the forecast container"


def test_only_the_bot_and_the_forecast_service_see_the_models_mount(render_compose):
    """`/models` reads build stamps off disk, so the bot mounts them, as files."""
    services = render_compose(profiles=("bot", "forecast"))["services"]

    def mounts(service_name):
        return {volume["target"]: volume for volume in services[service_name]["volumes"]}

    assert mounts("telegram-bot")["/app/__forecasts__"]["read_only"]
    assert mounts("qte-forecast")["/app/__forecasts__"]["read_only"]
    # What the bot already had is still there.
    for target in ("/app/__strategies__", "/app/config", "/app/logs"):
        assert target in mounts("telegram-bot"), target
    for service_name in ("strategy-runner", "data-ingestion"):
        assert "/app/__forecasts__" not in mounts(service_name), service_name


def test_private_models_stay_out_of_the_build_context():
    ignored = (REPO_ROOT / ".dockerignore").read_text(encoding="utf-8").splitlines()
    assert {"__strategies__", "__forecasts__"} <= set(ignored)
