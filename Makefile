.DEFAULT_GOAL := help

# Every recipe here is POSIX shell. Inside Git Bash, WSL or Linux, /bin/bash
# resolves and there is nothing to do. A native Windows make started from
# PowerShell or cmd resolves no POSIX path at all, so point it at the bash Git
# for Windows ships. It has to be the 8.3 form: a space in SHELL defeats make's
# "is this a Unix shell" check and it falls back to running recipes through cmd.
SHELL := /bin/bash
WINDOWS_BASH ?= C:/PROGRA~1/Git/bin/bash.exe
ifeq ($(OS),Windows_NT)
ifndef MSYSTEM
ifeq ($(wildcard $(WINDOWS_BASH)),)
$(error No shell at $(WINDOWS_BASH). Run make from Git Bash, or pass WINDOWS_BASH=<path to bash.exe, no spaces>)
endif
SHELL := $(WINDOWS_BASH)
# Simple recipe lines are launched directly, without the shell, so the coreutils
# Git ships (awk, sed, cp) have to be findable on PATH as well.
export PATH := $(dir $(WINDOWS_BASH))../usr/bin;$(PATH)
endif
endif

# QTE_MARKET_DATA__PROVIDER may list several providers (`mt5,binance`), and a
# comma is not valid in a compose project or volume name. Compose names them
# with this key instead: the providers lowercased, sorted and joined by `-`,
# exactly as `MarketDataSettings.provider_key` computes it, which checks the two
# agree. A shell export of the provider wins over .env, as it does for compose.
MARKET_DATA_PROVIDERS := $(or $(QTE_MARKET_DATA__PROVIDER),$(shell sed -n 's/^QTE_MARKET_DATA__PROVIDER=//p' .env 2>/dev/null | tail -n1 | tr -d "\"'\r "))
QTE_STATE__PROVIDER_KEY := $(shell printf '%s' '$(MARKET_DATA_PROVIDERS)' | tr ',' '\n' | tr -d ' ' | tr 'A-Z' 'a-z' | sed '/^$$/d' | sort -u | paste -sd- -)
export QTE_STATE__PROVIDER_KEY

# Tailscale is opt-in: .env sets TAILSCALE_ENABLED=true (default false), the
# same switch algo-trading-broker reads. It decides every half of the setup, so
# .env never has to spell them out:
#   - the `tailscale` and `broker-nats-relay` containers (docker-compose.yml,
#     profile `tailscale`) are started: the node joins the tailnet, forwards
#     NATS/Postgres onto it, and carries the runner's signals to the broker;
#   - the Redis, Postgres and NATS host ports are published on 127.0.0.1 only,
#     so another machine — the MT5 ingester — can reach them through the
#     tailnet and nothing else;
#   - the runner's container dials the broker through that relay.
# With it off, neither container is pulled, those ports bind every interface
# (0.0.0.0) and the runner dials the broker as before.
TAILSCALE_ENABLED := $(shell sed -n 's/^TAILSCALE_ENABLED=//p' .env 2>/dev/null | tail -n1 | sed 's/[[:space:]]*\#.*//' | tr -d '\r"' | tr -d "' " | tr '[:upper:]' '[:lower:]')
TAILSCALE_ACTIVE := $(if $(filter true 1 yes on,$(TAILSCALE_ENABLED)),1,)

# The Telegram bot is opt-in the same way: .env sets QTE_BOT__ENABLED=true
# (default false) and the `bot` profile follows. It is its own switch rather
# than "a token is set" so that an operator can keep the token in .env and
# still choose whether the container runs.
TELEGRAM_BOT_ENABLED := $(shell sed -n 's/^QTE_BOT__ENABLED=//p' .env 2>/dev/null | tail -n1 | sed 's/[[:space:]]*\#.*//' | tr -d '\r"' | tr -d "' " | tr '[:upper:]' '[:lower:]')
TELEGRAM_BOT_ACTIVE := $(if $(filter true 1 yes on,$(TELEGRAM_BOT_ENABLED)),1,)

# The forecast service is opt-in the same way: QTE_FORECAST__ENABLED=true in
# .env (default false) puts the `forecast` profile on the compose calls below.
FORECAST_ENABLED := $(shell sed -n 's/^QTE_FORECAST__ENABLED=//p' .env 2>/dev/null | tail -n1 | sed 's/[[:space:]]*\#.*//' | tr -d '\r"' | tr -d "' " | tr '[:upper:]' '[:lower:]')
FORECAST_ACTIVE := $(if $(filter true 1 yes on,$(FORECAST_ENABLED)),1,)

COMPOSE_PROFILE := $(if $(TAILSCALE_ACTIVE),--profile tailscale,)$(if $(TELEGRAM_BOT_ACTIVE), --profile bot,)$(if $(FORECAST_ACTIVE), --profile forecast,)
# Named explicitly where a target lists its services (`start-prod`): naming a
# service is what enables its profile there.
TAILSCALE_SERVICES := $(if $(TAILSCALE_ACTIVE),tailscale broker-nats-relay,)
TELEGRAM_BOT_SERVICES := $(if $(TELEGRAM_BOT_ACTIVE),telegram-bot,)
FORECAST_SERVICES := $(if $(FORECAST_ACTIVE),qte-forecast,)
# A prerequisite of the start targets only while the service is on, so a model
# repository that does not resolve can never stop a stack that does not run it.
FORECAST_PREREQUISITES := $(if $(FORECAST_ACTIVE),forecast-requirements,)

# Passed explicitly so the switch is authoritative over whatever the shell
# happens to export.
PRIVATE_BIND_ADDRESS := $(if $(TAILSCALE_ACTIVE),127.0.0.1,0.0.0.0)
export PRIVATE_BIND_ADDRESS
TAILNET_BROKER_NATS_URL := $(if $(TAILSCALE_ACTIVE),nats://broker-nats-relay:4222,)
export TAILNET_BROKER_NATS_URL

help: ## Show this help, grouped by section
	@awk 'BEGIN {FS = ":.*?## "} \
		/^##@ / {printf "\n\033[1m%s\033[0m\n", substr($$0, 5); next} \
		/^[a-zA-Z0-9_-]+([ ]+[a-zA-Z0-9_-]+)*:.*?## / \
		{split($$1, names, " "); printf "  \033[36m%-20s\033[0m %s\n", names[1], $$2}' \
		$(MAKEFILE_LIST)
	@echo

##@ Project

# --all-extras locally: one venv has to run every entry point, including
# `make backtest` (pyarrow) and `make simulator` (websockets). The images are
# the place where extras get selected, not the developer's machine.
install: ## Sync the environment (runtime deps only)
	uv sync --no-dev --all-extras

install-dev: ## Sync the environment with dev tooling
	uv sync --all-extras

lock: ## Refresh uv.lock
	uv lock

##@ Quality

lock-check: ## Fail if uv.lock is behind pyproject.toml
	uv lock --check

test: ## Run the test suite
	uv run pytest -q

lint: ## Ruff check
	uv run ruff check .

format: ## Ruff format + import sort
	uv run ruff format .
	uv run ruff check --fix .

check: lock-check lint test ## Lockfile, lint and test — what CI runs

##@ Strategies

# ── Strategy plugins ────────────────────────────────────────────────────
#
# __strategies__/ can hold more than one strategy repository, each its own
# checkout with its own lockfile. Their code is a mounted volume and needs no
# installing, but their *dependencies* do: the runner imports the strategies
# into its own process. STRATEGY names the subfolder to act on
# (__strategies__/<name>); leave it unset to sweep every checkout under
# __strategies__/ that has a pyproject.toml. strategy-mount installs each
# repo's deps, then audits it and records one verdict per strategy it
# publishes — not one for the repo — in STRATEGIES_MANIFEST, an auto-generated
# file that must exist before `make up`/`make start` will run, even if it lists
# nothing. `qte-strategy-mount --show` prints what it holds.
#
# strategy-requirements resolves the repos that still have a passing strategy
# *together*, and the engine's loader skips the strategies that failed: one
# whose deps never reached the image must not be imported and traded inside it.
# Each repo's own lockfile is deliberately not concatenated: they are locked
# independently, so a Dependabot bump of pandas in one leaves the others on the
# old pin and the image build fails on `pandas==a` against `pandas==b`. Instead
# the repos' declared dependencies are compiled in one pass, constrained by the
# engine's own uv.lock, so a package the engine already ships keeps the
# engine's version and the rest follow it. The image is Linux on 3.13, so that is
# the one platform resolved, whatever host runs the make.
#
# Audit runs *after* install, not before: the commonest audit failure is a
# missing third-party import, which is exactly what installing fixes, so
# auditing a repo before its deps exist would mark it false for a reason the
# next line was about to correct.

STRATEGIES_DIR := __strategies__
STRATEGIES_MANIFEST := $(STRATEGIES_DIR)/strategies.toml
STRATEGY ?=

strategy-audit: ## Audit one mounted strategy repo; prints true or false to stdout (STRATEGY=<name> required)
	@if [ -z "$(STRATEGY)" ]; then \
		echo "STRATEGY is required, e.g. make strategy-audit STRATEGY=my-strategies" >&2; \
		exit 1; \
	fi; \
	repo="$(STRATEGIES_DIR)/$(STRATEGY)"; \
	if [ ! -d "$$repo" ]; then \
		echo "No such strategy folder: $$repo" >&2; \
		echo false; \
		exit 0; \
	fi; \
	if uv run qte-strategy-audit --dir "$$repo" --no-mapping 1>&2; then \
		echo true; \
	else \
		echo false; \
	fi

strategy-mount: ## Install one (STRATEGY=<name>) or every mounted strategy repo's deps into this venv
	@set -e; \
	if [ -n "$(STRATEGY)" ]; then \
		names="$(STRATEGY)"; \
	else \
		names=$$(cd $(STRATEGIES_DIR) && for dir in */; do name=$${dir%/}; if [ -f "$$name/pyproject.toml" ]; then echo "$$name"; fi; done; true); \
	fi; \
	if [ -z "$$names" ]; then \
		echo "No strategy repos with a pyproject.toml under $(STRATEGIES_DIR)/"; \
	fi; \
	for name in $$names; do \
		repo="$(STRATEGIES_DIR)/$$name"; \
		[ -f "$$repo/pyproject.toml" ] || { echo "No pyproject.toml at $$repo"; exit 1; }; \
		echo "Mounting $$name"; \
		uv export --project "$$repo" --no-dev --no-emit-project \
			--format requirements-txt | uv pip install -r -; \
		uv run qte-strategy-mount --dir $(STRATEGIES_DIR) --record "$$name"; \
	done; \
	uv run qte-strategy-mount --dir $(STRATEGIES_DIR) --ensure >/dev/null; \
	uv run qte-strategy-mount --dir $(STRATEGIES_DIR) --show

strategy-requirements: ## Freeze deps for one (STRATEGY=<name>) or every mounted repo (from STRATEGIES_MANIFEST) into deploy/
	@set -e; \
	mkdir -p deploy; \
	if [ -n "$(STRATEGY)" ]; then \
		names="$(STRATEGY)"; \
	else \
		if [ ! -f $(STRATEGIES_MANIFEST) ]; then \
			echo "$(STRATEGIES_MANIFEST) is missing - run 'make strategy-mount' first (even with no repos to mount, it must exist)"; \
			exit 1; \
		fi; \
		names=$$(uv run qte-strategy-mount --dir $(STRATEGIES_DIR) --passing); \
	fi; \
	if [ -z "$$names" ]; then \
		echo "No strategy in $(STRATEGIES_MANIFEST) passed its audit - nothing to freeze"; \
		: > deploy/strategy-requirements.txt; \
		exit 0; \
	fi; \
	manifests=""; \
	for name in $$names; do \
		repo="$(STRATEGIES_DIR)/$$name"; \
		if [ -f "$$repo/pyproject.toml" ]; then \
			manifests="$$manifests $$repo/pyproject.toml"; \
		else \
			echo "No strategy repo at $$repo - skipping"; \
		fi; \
	done; \
	if [ -z "$$manifests" ]; then \
		: > deploy/strategy-requirements.txt; \
		exit 0; \
	fi; \
	tmp=$$(mktemp); pins=$$(mktemp); \
	uv export --frozen --no-dev --all-extras --no-emit-project --no-hashes \
		--format requirements-txt > "$$pins"; \
	uv pip compile $$manifests -c "$$pins" --python-platform linux --python-version 3.13 \
		--no-header --quiet -o "$$tmp"; \
	rm -f "$$pins"; \
	mv "$$tmp" deploy/strategy-requirements.txt; \
	echo "Wrote deploy/strategy-requirements.txt from: $$names"

strategy-test: ## Run one mounted strategy repo's own suite (STRATEGY=<name> required)
	@if [ -z "$(STRATEGY)" ]; then \
		echo "STRATEGY is required, e.g. make strategy-test STRATEGY=my-strategies"; \
		exit 1; \
	fi
	$(MAKE) -C $(STRATEGIES_DIR)/$(STRATEGY) check

audit: ## Validate __strategies__/ against the QTE signal contract + mapping table
	uv run qte-strategy-audit

audit-strict: ## Same, but warnings fail too — what CI should run
	uv run qte-strategy-audit --strict

strategy-mapping: ## Copy the strategies-mapping template into place (never overwrites)
	@if [ -f config/strategies_mapping.toml ]; then \
		echo "config/strategies_mapping.toml exists - leaving it alone"; \
	else \
		sed -e '/^[ \t]*#/d' config/strategies_mapping.example.toml | cat -s | sed -e '/./,$$!d' > config/strategies_mapping.toml; \
		echo "Wrote config/strategies_mapping.toml (git-ignored, comments stripped) - pair your symbols with strategies in it"; \
	fi

strategies: ## List what the mounted strategy repo publishes
	uv run python -c "from qte_shared.config import settings; \
		from qte_shared.strategies.plugin_loader import load_strategies; \
		[print(e.name, 'from', e.source) for e in load_strategies(settings.engine.strategies_dir)]"

##@ Forecasts

# ── Forecast models ─────────────────────────────────────────────────────
#
# __forecasts__/ holds model repositories the way __strategies__/ holds strategy
# repositories, and they travel the same road: declared dependencies in each
# repository's pyproject.toml, resolved together against the engine's own
# uv.lock, installed into the one image that imports them. FORECAST names the
# subfolder to act on (__forecasts__/<name>); leave it unset to sweep every
# checkout under __forecasts__/ that has a pyproject.toml.
#
# forecast-mount installs each repo's deps, then audits it and records one verdict
# per model it publishes in FORECASTS_MANIFEST, an auto-generated file that
# forecast-requirements will not run without, even if it lists nothing.
# `python -m qte_forecast.mount --show` prints what it holds. A model that failed
# its audit is frozen into no image and loaded by no service, and a repository
# with nothing left that passed is not imported at all.
#
# The audit runs *after* the install, as it does for strategies: the commonest
# failure is a missing third-party import, which is exactly what installing fixes.

FORECASTS_DIR := __forecasts__
FORECASTS_MANIFEST := $(FORECASTS_DIR)/forecasts.toml
FORECAST ?=
forecast_mount = uv run --no-sync python -m qte_forecast.mount --dir $(FORECASTS_DIR)
# As a module, like the line above: the `qte-forecast` script is missing from an
# environment that was installed before it existed, until the next sync.
forecast_check = uv run --no-sync python -m qte_forecast.main --check
# The versions the engine is locked to. Both targets below constrain the models'
# dependencies with them, so a host check and the image run the same resolution,
# and a model repository's own lockfile never moves a package the engine ships.
engine_pins = uv export --frozen --no-dev --all-extras --no-emit-project --no-hashes --format requirements-txt

forecast-config: ## Copy the forecast configuration template into place (never overwrites)
	@if [ -f config/forecast.toml ]; then \
		echo "config/forecast.toml exists - leaving it alone"; \
	else \
		sed -e '/^[ \t]*#/d' config/forecast.example.toml | cat -s | sed -e '/./,$$!d' > config/forecast.toml; \
		echo "Wrote config/forecast.toml (git-ignored, comments stripped) - list the models you want to run in it"; \
	fi

forecast-audit: ## Audit one mounted model repo; prints true or false to stdout (FORECAST=<name> required)
	@if [ -z "$(FORECAST)" ]; then \
		echo "FORECAST is required, e.g. make forecast-audit FORECAST=my-forecasts" >&2; \
		exit 1; \
	fi; \
	$(forecast_mount) --audit "$(FORECAST)"

forecast-mount: ## Install one (FORECAST=<name>) or every mounted model repo's deps into this venv, audit it, then check the models
	@set -e; \
	mkdir -p $(FORECASTS_DIR); \
	if [ -n "$(FORECAST)" ]; then \
		names="$(FORECAST)"; \
	else \
		names=$$(cd $(FORECASTS_DIR) && for dir in */; do name=$${dir%/}; case "$$name" in _*) continue;; esac; if [ -f "$$name/pyproject.toml" ]; then echo "$$name"; fi; done; true); \
	fi; \
	if [ -z "$$names" ]; then \
		echo "No model repos with a pyproject.toml under $(FORECASTS_DIR)/"; \
	fi; \
	set --; \
	for name in $$names; do \
		manifest="$(FORECASTS_DIR)/$$name/pyproject.toml"; \
		[ -f "$$manifest" ] || { echo "No pyproject.toml at $$manifest" >&2; exit 1; }; \
		set -- "$$@" -r "$$manifest"; \
	done; \
	if [ "$$#" -gt 0 ]; then \
		mkdir -p deploy; \
		$(engine_pins) > deploy/.engine-pins.txt; \
		uv pip install "$$@" -c deploy/.engine-pins.txt; \
	fi; \
	for name in $$names; do \
		echo "Mounting $$name"; \
		$(forecast_mount) --record "$$name"; \
	done; \
	$(forecast_mount) --ensure >/dev/null; \
	$(forecast_mount) --show; \
	$(forecast_check)

forecast-check: ## Load the mounted models and config/forecast.toml, and print what would run
	$(forecast_check)

forecast-requirements: ## Freeze the deps of every mounted model repo that still has a passing model into deploy/
	@set -e; \
	mkdir -p deploy; \
	if [ ! -f $(FORECASTS_MANIFEST) ]; then \
		echo "$(FORECASTS_MANIFEST) is missing - run 'make forecast-mount' first (even with no repos to mount, it must exist)" >&2; \
		exit 1; \
	fi; \
	names=$$($(forecast_mount) --passing); \
	manifests=""; \
	for name in $$names; do \
		repo="$(FORECASTS_DIR)/$$name"; \
		if [ -f "$$repo/pyproject.toml" ]; then \
			manifests="$$manifests $$repo/pyproject.toml"; \
		else \
			echo "No model repo at $$repo - skipping"; \
		fi; \
	done; \
	if [ -z "$$manifests" ]; then \
		: > deploy/forecast-requirements.txt; \
		echo "No model in $(FORECASTS_MANIFEST) passed its audit - nothing to freeze"; \
		exit 0; \
	fi; \
	$(engine_pins) > deploy/.engine-pins.txt; \
	if ! uv pip compile $$manifests -c deploy/.engine-pins.txt \
		--python-platform linux --python-version 3.13 \
		--no-header --no-annotate --quiet -o deploy/.forecast-requirements.txt; then \
		echo "The forecast models' dependencies do not resolve. The rest of the stack does" >&2; \
		echo "not need them: set QTE_FORECAST__ENABLED=false in .env to start without it." >&2; \
		exit 1; \
	fi; \
	mv deploy/.forecast-requirements.txt deploy/forecast-requirements.txt; \
	echo "Wrote deploy/forecast-requirements.txt from: $$names"

# The models are a mounted volume read at start, so a pulled repository or an
# edited config/forecast.toml needs the process again and nothing else. `restart`
# recreates this service along with the trading ones; this is the target for
# when only a model changed and the runner must not be touched.
forecast-restart: ## Recreate only the forecast service on the running stack
ifeq ($(FORECAST_ACTIVE),1)
	@$(MAKE) --no-print-directory restart-preflight forecast-requirements
	@$(resolve_qte_project) \
	$(require_running_project) \
	$(resolve_compose_files) \
	docker compose -p "$$project" "$$@" up -d --build --no-deps --force-recreate qte-forecast
else
	@echo "The forecast service is off (QTE_FORECAST__ENABLED is not true in .env)" >&2; exit 1
endif

##@ Market data

# What a provider is asked to feed — symbols, their markets and timeframes, and
# the vendor's own knobs — lives in config/data_providers/<provider>.toml, not in .env: it is a
# per-symbol matrix and the flat form could not express one. The real file is
# git-ignored like the mapping table; the template beside it is tracked.
# The key is the exception and stays in .env as QTE_DATA_PROVIDER_API_KEY
# (for mt5, the NATS token as QTE_MT5__NATS_TOKEN, blank = QTE_NATS__TOKEN).

tiingo: ## Copy the Tiingo market-data plan into place (never overwrites)
	@if [ -f config/data_providers/tiingo.toml ]; then \
		echo "config/data_providers/tiingo.toml exists - leaving it alone"; \
	else \
		sed -e '/^[ \t]*#/d' config/data_providers/tiingo.example.toml | cat -s | sed -e '/./,$$!d' > config/data_providers/tiingo.toml; \
		echo "Wrote config/data_providers/tiingo.toml (git-ignored, comments stripped) - list the symbols you want fed in it"; \
	fi

mt5: ## Copy the MT5 (algo-trading-ingester) market-data plan into place (never overwrites)
	@if [ -f config/data_providers/mt5.toml ]; then \
		echo "config/data_providers/mt5.toml exists - leaving it alone"; \
	else \
		sed -e '/^[ \t]*#/d' config/data_providers/mt5.example.toml | cat -s | sed -e '/./,$$!d' > config/data_providers/mt5.toml; \
		echo "Wrote config/data_providers/mt5.toml (git-ignored, comments stripped) - list the symbols the ingester publishes"; \
	fi

binance: ## Copy the Binance market-data plan into place - placeholder provider, not implemented yet
	@if [ -f config/data_providers/binance.toml ]; then \
		echo "config/data_providers/binance.toml exists - leaving it alone"; \
	else \
		sed -e '/^[ \t]*#/d' config/data_providers/binance.example.toml | cat -s | sed -e '/./,$$!d' > config/data_providers/binance.toml; \
		echo "Wrote config/data_providers/binance.toml (git-ignored, comments stripped) - the binance provider is not implemented yet"; \
	fi

simulator: ## Copy the simulator market-data plan into place (never overwrites)
	@if [ -f config/data_providers/simulator.toml ]; then \
		echo "config/data_providers/simulator.toml exists - leaving it alone"; \
	else \
		sed -e '/^[ \t]*#/d' config/data_providers/simulator.example.toml | cat -s | sed -e '/./,$$!d' > config/data_providers/simulator.toml; \
		echo "Wrote config/data_providers/simulator.toml (git-ignored, comments stripped) - list the symbols you want fed in it"; \
	fi

# Guards `up` and `start`. A missing plan does not fail at runtime: the engine
# falls back to the QTE_ENGINE__* defaults and quietly subscribes to something
# nobody asked for, which on a live vendor is the wrong kind of surprise. The
# simulator answers the same "what to feed" question and is held to it too — it
# has no key, but it still needs a plan (`make simulator`).
market-plan: ## Fail unless every configured provider has its plan file
	@providers="$(MARKET_DATA_PROVIDERS)"; \
	override=$$(sed -n 's/^QTE_MARKET_DATA__CONFIG_FILE=//p' .env 2>/dev/null | tail -n1 | tr -d '"' | tr -d "\r' "); \
	[ -n "$$providers" ] || providers=tiingo; \
	for provider in $$(printf '%s' "$$providers" | tr ',' ' ' | tr 'A-Z' 'a-z'); do \
		plan="$$override"; \
		[ -n "$$plan" ] || plan="config/data_providers/$$provider.toml"; \
		if [ ! -f "$$plan" ]; then \
			echo "QTE_MARKET_DATA__PROVIDER=$$providers, but $$plan does not exist." >&2; \
			echo "Without it the engine falls back to the QTE_ENGINE__* defaults and" >&2; \
			echo "subscribes to symbols nobody chose." >&2; \
			if [ -f "config/data_providers/$$provider.example.toml" ]; then \
				echo "Write one:  make $$provider" >&2; \
			else \
				echo "There is no config/data_providers/$$provider.example.toml to copy - write $$plan by hand." >&2; \
			fi; \
			exit 1; \
		fi; \
		echo "Market-data plan ($$provider): $$plan"; \
	done

##@ Stack

# `up`, `start`, `restart` and `dev` build before they boot; these two only
# build. `--profile "*"` is what makes `build` mean every image: a bare
# `docker compose build` enables no profile, so it silently skipped the
# telegram bot, the dev simulator and the audit tool — a changed bot would
# then still run from a stale image. `build-prod` names its services because
# compose has no "all but one" flag — the list is every buildable service a
# production stack runs, which is everything except the dev-only simulator and
# the one-shot audit tool.
build: strategy-requirements $(FORECAST_PREREQUISITES) ## Rebuild every service image, in every profile
	docker compose --profile "*" build

build-prod: strategy-requirements $(FORECAST_PREREQUISITES) ## Rebuild every production service image (no dev simulator)
	docker compose build db-migrate data-ingestion strategy-runner telegram-bot qte-forecast

# Every image runs as uid 10001 (`USER qte`), and the Dockerfile chowns /app to
# it at build time — but a bind mount replaces that directory with the host's,
# which carries the host's ownership. `logs/` is tracked, so a fresh clone
# belongs to whoever cloned the repo, never to 10001: the container cannot
# create its daily file, `logging_setup` drops the file sink with one warning
# and the stack trades on with console logs only, leaving `logs/` empty. Docker
# Desktop hides it (its mounts ignore ownership), so this only ever bites on a
# Linux host — which is where the logs are actually needed, `docker logs` being
# all a recreated container leaves behind.
#
# Ownership goes to 10001 with the host user's group kept writable, so reading
# and `git pull` still work on the host. The chown runs in a throwaway root
# container to spare the operator a sudo, and only where ownership is enforced.
# Never fatal: a stack that cannot fix its log directory still has to start.
CONTAINER_UID := 10001

log-directory: ## Let the containers' uid write the bind-mounted logs/ directory
	@[ "$$(uname -s)" = "Linux" ] || exit 0; \
	mkdir -p logs; \
	[ "$$(stat -c %u logs)" = "$(CONTAINER_UID)" ] && exit 0; \
	if docker run --rm -v "$(CURDIR)/logs:/mount" alpine:3 \
		sh -c "chown -R $(CONTAINER_UID):$$(id -g) /mount && chmod -R g+rwX /mount" >/dev/null 2>&1; then \
		echo "logs/ is now writable by uid $(CONTAINER_UID) (the containers' user)"; \
	else \
		echo "Could not give uid $(CONTAINER_UID) write access to logs/ - the services will log to the console only" >&2; \
	fi

# Docker creates a missing bind mount as root on Linux. Only the directory
# needs to be writable for new PNGs. Leave existing charts untouched.
chart-directory: ## Let the runner write its position charts on the host
	@[ "$$(uname -s)" = "Linux" ] || exit 0; \
	if [ -L data ] || [ -L data/chart_png ]; then \
		echo "Skipping chart directory ownership on a symlink" >&2; exit 0; \
	fi; \
	[ "$$(stat -c %u data/chart_png 2>/dev/null)" = "$(CONTAINER_UID)" ] && exit 0; \
	if mkdir -p data/chart_png && docker run --rm -v "$(CURDIR)/data/chart_png:/mount" alpine:3 \
		sh -c "chown $(CONTAINER_UID):$$(id -g) /mount && chmod ug+rwX /mount" >/dev/null 2>&1; then \
		echo "data/chart_png/ is now writable by uid $(CONTAINER_UID)"; \
	else \
		echo "Could not prepare data/chart_png/ - local chart copies may fail" >&2; \
	fi

# The bot mounts __forecasts__/ read-only for `/models` whether or not the forecast
# service runs, and Docker creates a missing bind-mount source as root on Linux:
# a later `git clone` or `make forecast-mount` into it would be refused. Creating
# it here, as the invoking user, keeps it theirs. An existing folder is untouched.
forecast-directory: ## Create __forecasts__/ as the host user so a bind mount never makes it root's
	@mkdir -p $(FORECASTS_DIR)

up: market-plan strategy-requirements $(FORECAST_PREREQUISITES) log-directory chart-directory forecast-directory ## Start the application stack without the dev simulator
	docker compose $(COMPOSE_PROFILE) up -d --build

start: market-plan strategy-requirements $(FORECAST_PREREQUISITES) log-directory chart-directory forecast-directory ## Start app images; migration completes before apps boot
	docker compose $(COMPOSE_PROFILE) up -d --build
	@echo "Stack is up. Data-ingestion / strategy-runner block until db-migrate exits 0."
	@echo "For the simulator and source mounts, use make dev."

# The file set every production call shares, so `owner-preflight` reads the
# same project -- and so the same Redis namespace and volumes -- that the
# deploy is about to start. The base file alone resolves QTE_ENV from the
# environment and falls back to dev, which is a different namespace.
PROD_COMPOSE_FILES := -f docker-compose.yml -f docker-compose.prod.yml

start-prod: owner-preflight market-plan strategy-requirements $(FORECAST_PREREQUISITES) log-directory chart-directory forecast-directory ## Build and start production services with QTE_ENV=prod
	docker compose $(PROD_COMPOSE_FILES) up -d --build db-migrate data-ingestion strategy-runner $(TAILSCALE_SERVICES) $(TELEGRAM_BOT_SERVICES) $(FORECAST_SERVICES)

# ── Acting on the stack that is actually running ────────────────────────
#
# Every stack this repository starts is one compose project named
# qte-<env>-<mode>-<provider>, but which name is live depends on the overlay
# that started it: docker-compose.yml resolves QTE_ENV from the environment and
# defaults it to dev, while docker-compose.prod.yml hardcodes qte-prod-.
# `start-prod` passes that overlay and `down` and `restart` did not, so on a
# production host `make stop` addressed a project that had never existed and
# left the live stack running, and `make restart` was worse: `up` creates, so
# it built a second, dev-named half-stack beside the real one. Nothing here
# derives the name from the variables that disagree; ask the daemon which
# project is actually up.
#
# Addressing a project by name also makes `--profile tailscale` unnecessary:
# `down` then removes every container carrying the project label, whichever
# profile started it.
#
# Discovery by the `qte-` prefix is a fallback, not the rule: COMPOSE_PROJECT_NAME
# outranks the compose files' own `name:`, and docs/simulator.md tells an
# operator to set it in `.env` to run a second, independent rehearsal stack. A
# stack renamed that way is not called `qte-` anything, so it has to be read
# rather than guessed — the same way the other `.env` switches here are read,
# with the environment winning over the file as it does for compose itself.
COMPOSE_PROJECTS = docker compose ls --all --quiet 2>/dev/null
ENV_COMPOSE_PROJECT_NAME := $(shell sed -n 's/^COMPOSE_PROJECT_NAME=//p' .env 2>/dev/null | tail -n1 | sed 's/[[:space:]]*\#.*//' | tr -d '\r"' | tr -d "' ")
TARGET_PROJECT := $(or $(PROJECT),$(COMPOSE_PROJECT_NAME),$(ENV_COMPOSE_PROJECT_NAME))

# Shared by `down` and `restart`: leaves the chosen name in $$project, empty
# when nothing is running at all. It refuses rather than guessing when the
# choice is ambiguous or a requested project is not there, but it never exits
# on "nothing running" — `down` has nothing left to do and `restart` has to
# fail, and that difference is the caller's to make, not this snippet's.
define resolve_qte_project
	projects="$$($(COMPOSE_PROJECTS) || true)"; \
	project=""; \
	if [ -n "$(TARGET_PROJECT)" ]; then \
		if ! printf '%s\n' "$$projects" | grep -qxF "$(TARGET_PROJECT)"; then \
			echo "No running compose project named $(TARGET_PROJECT). Running now:" >&2; \
			printf '%s\n' "$$projects" | sed '/^$$/d; s/^/  /' >&2; \
			exit 1; \
		fi; \
		project="$(TARGET_PROJECT)"; \
	else \
		candidates=$$(printf '%s\n' "$$projects" | grep '^qte-' || true); \
		if [ "$$(printf '%s\n' "$$candidates" | sed '/^$$/d' | wc -l)" -gt 1 ]; then \
			echo "More than one qte- stack is running - name the one to act on with PROJECT=<name>:" >&2; \
			printf '  %s\n' $$candidates >&2; \
			exit 1; \
		fi; \
		project="$$candidates"; \
	fi;
endef

# `docker stop` sends SIGKILL ten seconds after SIGTERM, and a `down` addressed
# by project name alone cannot read stop_grace_period out of the compose file.
# Keep this in step with the stop_grace_period of both services in
# docker-compose.yml: killed before it has drained NATS and released its Redis
# ownership claim, either one strands the claim and the next deploy is refused
# until an operator clears it.
OWNER_STOP_TIMEOUT := 60

# Every service that takes a Redis ownership claim, in the order they come
# down: the runner first, so it stops deciding trades while ingestion is still
# feeding it closed bars, then ingestion itself. A service missing from this
# list is stopped by `down` below on Docker's ten-second default, which is the
# bug this list exists to prevent -- ingestion was absent and stranded its
# claim on a deploy, taking the next container's start with it.
OWNER_CLAIM_SERVICES := strategy-runner data-ingestion

stop: down ## Stop the running stack, dev or prod (volumes survive) — alias of `down`

# Sequential on purpose. Every service holding an ownership claim goes first,
# in OWNER_CLAIM_SERVICES order, each on its full grace period and while Redis
# and NATS still answer, so it can release that claim; only then does the rest
# of the project come down. `down` on its own stops services in reverse
# dependency order, but on the default ten-second timeout.
#
# A failed release stops the teardown instead of being overrun by it: `down`
# would SIGKILL the runner ten seconds in and strand the claim, and because
# this is one shell whose status is its last command, make would report that
# as a clean stop. Leaving the stack up is the recoverable half of that
# choice. The one-off containers `docker compose run` leaves behind carry the
# same service label, so they are excluded — stopping one releases nothing,
# and two ids here used to be passed to `docker stop` as a single argument,
# which failed outright.
down: ## Stop the running stack, dev or prod (volumes survive)
	@$(resolve_qte_project) \
	if [ -z "$$project" ]; then \
		echo "No compose project is running - nothing to stop"; \
		exit 0; \
	fi; \
	echo "Stopping $$project"; \
	for service in $(OWNER_CLAIM_SERVICES); do \
		service_ids=$$(docker ps --quiet \
			--filter "label=com.docker.compose.project=$$project" \
			--filter "label=com.docker.compose.service=$$service" \
			--filter "label=com.docker.compose.oneoff=False"); \
		[ -n "$$service_ids" ] || continue; \
		echo "  $$service first, up to $(OWNER_STOP_TIMEOUT)s, so it releases its ownership claim"; \
		for service_id in $$service_ids; do \
			if ! docker stop --timeout $(OWNER_STOP_TIMEOUT) "$$service_id" >/dev/null; then \
				echo "Could not stop $$service $$service_id in $$project - $$project is still up" >&2; \
				echo "Taking the rest down now would SIGKILL it and strand its ownership claim." >&2; \
				echo "Stop that container by hand, then run make down again." >&2; \
				exit 1; \
			fi; \
		done; \
	done; \
	docker compose -p "$$project" down

# What `restart` needs on top of a project name, in the two snippets below, so
# that its pre-flight and its recipe decide from the same rules. A recipe is
# its own shell, so the pre-flight cannot hand anything over; it re-reads, and
# two docker calls are a second against the two minutes it saves.
define require_running_project
	if [ -z "$$project" ]; then \
		echo "No compose project is running - bring one up with 'make start' or 'make start-prod'" >&2; \
		exit 1; \
	fi;
endef

# Leaves the project's compose file set in the positional parameters, ready to
# pass straight to `docker compose`. Recreating needs those files and not just
# the name, because it builds; reading them back is also what restores the
# grace period, since `up --force-recreate` reads stop_grace_period out of
# them and the runner gets its 60s to release the ownership claim with no
# pre-stop step.
#
# Every container of the project is asked, not one of them: with QTE_ENV=prod
# in `.env` the base file alone resolves to the same project name as the
# production overlay, so one project can hold containers started from two
# different file sets. Picking either would recreate the runner on the wrong
# one — dropping the overlay means QTE_ENV falls back to dev against
# production's Redis namespace and volumes — so a project that disagrees with
# itself is refused and sent back through `start`/`start-prod`.
#
# One-off containers are left out of that vote. `docker compose run` is how
# docs/architecture.md has an operator clear a stale claim, and one that was
# not given `--rm` keeps whichever files that single command named — usually
# not the set the stack runs on. Counting it made `restart` refuse a stack
# whose real containers all agreed, and tell the operator to take production
# down over a leftover.
define resolve_compose_files
	config_files=$$(docker ps --all \
		--filter "label=com.docker.compose.project=$$project" \
		--filter "label=com.docker.compose.oneoff=False" \
		--format '{{.Label "com.docker.compose.project.config_files"}}' \
		| sed '/^$$/d' | sort -u); \
	if [ -z "$$config_files" ]; then \
		echo "Could not read the compose files that started $$project - bring it up with 'make start' or 'make start-prod' instead" >&2; \
		exit 1; \
	fi; \
	if [ "$$(printf '%s\n' "$$config_files" | wc -l)" -gt 1 ]; then \
		echo "$$project holds containers started from more than one set of compose files, so which overlay to recreate on is ambiguous:" >&2; \
		printf '%s\n' "$$config_files" | sed 's/^/  /' >&2; \
		echo "Bring the whole stack up again with 'make start' or 'make start-prod'." >&2; \
		exit 1; \
	fi; \
	set --; \
	saved_ifs=$$IFS; IFS=,; \
	for config_file in $$config_files; do \
		if [ ! -f "$$config_file" ]; then \
			IFS=$$saved_ifs; \
			echo "Compose file $$config_file is no longer there - bring the stack up with 'make start' or 'make start-prod'" >&2; \
			exit 1; \
		fi; \
		set -- "$$@" -f "$$config_file"; \
	done; \
	IFS=$$saved_ifs;
endef

# Every refusal `restart` can reach, asked first and silent when it passes.
# Make runs prerequisites left to right, so this settles in about a second
# whether the recreate can happen at all, instead of letting
# strategy-requirements spend two minutes resolving every strategy repo for a
# restart that then refuses. It carries no `##` line, so `make help` leaves it
# out: it is a guard, not a target an operator runs.
restart-preflight:
	@$(resolve_qte_project) \
	$(require_running_project) \
	$(resolve_compose_files)

# The forecast service rides along while it is switched on, the way a strategy
# does: a deploy of a model repository is `make forecast-mount FORECAST=<name>`
# and then this, exactly as for a strategy repository. Its requirements are a
# prerequisite only while it is on, so a model repository that does not resolve
# never stops a restart of a stack that does not run it.
RESTART_SERVICES := $(strip data-ingestion strategy-runner $(FORECAST_SERVICES))

restart: restart-preflight market-plan strategy-requirements $(FORECAST_PREREQUISITES) log-directory chart-directory forecast-directory ## Recreate ingestion, runner and, while it is on, the forecast service on the running stack's own overlay
	@$(resolve_qte_project) \
	$(require_running_project) \
	$(resolve_compose_files) \
	echo "Recreating $(RESTART_SERVICES) in $$project ($$*)"; \
	docker compose -p "$$project" "$$@" up -d --build --no-deps --force-recreate \
		$(RESTART_SERVICES)

# ── Live-editing dev loop ──────────────────────────────────────────────
#
# `make dev` is `start` with the workspace source bind-mounted over the copy in
# the image (docker-compose.dev.yml). Build it once; after that a code edit is
# live in the container, so the loop is: edit -> `make dev-restart` (seconds,
# no rebuild) -> `make logs`. A dependency change still needs `make dev` again.

DEV_COMPOSE := -f docker-compose.yml -f docker-compose.dev.yml --profile dev $(COMPOSE_PROFILE)

dev: market-plan strategy-requirements $(FORECAST_PREREQUISITES) log-directory chart-directory forecast-directory ## `start` with src/ bind-mounted for live editing
	docker compose $(DEV_COMPOSE) up -d --build

dev-restart: ## Reload ingestion and runner code, preserving the simulator clock
	docker compose $(DEV_COMPOSE) restart data-ingestion strategy-runner $(FORECAST_SERVICES)

# Streams until interrupted. SERVICE narrows it to one container — the way to
# watch a single process now that the services only run in compose:
#   make logs SERVICE=data-ingestion   (or strategy-runner, market-simulator)
logs: ## Tail every service, or one: make logs SERVICE=strategy-runner
	docker compose logs -f --tail=100 $(SERVICE)

logging: ## Stream the whole stack's logs live, newest lines only (SERVICE= narrows it)
	docker compose logs -f --tail=0 --timestamps $(SERVICE)

nuke: ## Stop the stack and DELETE its volumes (audit trail included)
	docker compose --profile "*" down -v

# The image's containerboot puts tailscaled's socket at /tmp/tailscaled.sock,
# not where the CLI looks by default. A node that has not logged in yet fails
# `status`; its container log then carries the login URL. MSYS_NO_PATHCONV stops
# Git Bash on Windows from rewriting that path into C:/Users/.../Temp/...; it is
# ignored everywhere else.
TS_CLI = MSYS_NO_PATHCONV=1 docker compose $(COMPOSE_PROFILE) exec tailscale tailscale --socket=/tmp/tailscaled.sock

tailscale-status: ## Show the tailscale container's tailnet status, Serve forwards and login URL
ifeq ($(TAILSCALE_ACTIVE),1)
	@$(TS_CLI) status || docker compose $(COMPOSE_PROFILE) logs --tail=30 tailscale
	@$(TS_CLI) serve status
else
	@echo "Tailscale is disabled (TAILSCALE_ENABLED is not true in .env) — nothing to show."
endif

##@ Database

db-upgrade: ## Apply every pending migration
	uv run alembic upgrade head

db-downgrade: ## Roll back one migration
	uv run alembic downgrade -1

db-revision: ## Autogenerate a migration from model changes: make db-revision M="add x"
	uv run alembic revision --autogenerate -m "$(M)"

db-current: ## Which revision the database is on
	uv run alembic current --verbose

db-history: ## The migration history
	uv run alembic history --indicate-current

db-check: ## Fail if the models have drifted from the migrations
	uv run alembic check

##@ History and backtests

csv-import: ## Convert an MT5 CSV export to parquet: make csv-import CSV=data/csv/x.csv [TZ=EET] [ARGS=--overwrite]
	uv run python scripts/mt5_csv_to_parquet.py $(CSV) --tz $(or $(TZ),UTC) $(ARGS)

# Writes data/parquet/<provider>/<SYMBOL>_<TF>.parquet - one file per source,
# so `make backtest` has to name the one it replays.
download: ## Fetch provider history for the market-data plan [ARGS="--symbol X --timeframe M15 --market fx"]
	uv run qte-backtest download $(ARGS)

# Leave all four empty for the normal case: the symbol's own costs then come
# from config/costs.toml, which is the point of that file. SPREAD and friends
# are for a run that deliberately prices something else.
SPREAD ?=
SLIPPAGE ?=
COMMISSION ?=
PROFILE ?=

costs: ## Copy the backtest cost profiles into place (never overwrites)
	@if [ -f config/costs.toml ]; then \
		echo "config/costs.toml exists - leaving it alone"; \
	else \
		sed -e '/^[ \t]*#/d' config/costs.example.toml | cat -s | sed -e '/./,$$!d' > config/costs.toml; \
		echo "Wrote config/costs.toml (git-ignored, comments stripped) - set the spread, slippage and commission each symbol is charged"; \
	fi

backtest: ## Replay one strategy: make backtest STRATEGY=... SYMBOL=XAUUSD TF=M15 FILE=... [PROFILE=] [SPREAD=] [SLIPPAGE=] [COMMISSION=]
	uv run qte-backtest run --strategy $(STRATEGY) --symbol $(SYMBOL) \
		--timeframe $(TF) --file $(FILE) --report \
		$(if $(PROFILE),--cost-profile $(PROFILE)) \
		$(if $(SPREAD),--spread $(SPREAD)) \
		$(if $(SLIPPAGE),--slippage $(SLIPPAGE)) \
		$(if $(COMMISSION),--commission $(COMMISSION))

chart: ## Draw a report as an interactive HTML dashboard: make chart REPORT=data/reports/x.json
	uv run qte-backtest chart $(REPORT)

doc-reference: ## Refresh the auto-generated artefact block in each strategy document [STRATEGY=] [REPORT=x.json]
	uv run qte-backtest doc-reference $(if $(STRATEGY),--strategy $(STRATEGY)) $(if $(REPORT),--report $(REPORT))

reports: ## List the backtest reports written so far
	@ls -lht data/reports 2>/dev/null | head -20 || echo "No reports yet — run make backtest"

##@ Simulator

# ── Dev market data simulator ───────────────────────────────────────────
#
# A WebSocket feed you drive by hand, so the whole pipeline can be rehearsed
# without a market being open. Refuses to run unless QTE_ENV=dev. The full
# walkthrough is docs/simulator.md.

# These targets carry no parameters of their own. The symbol, the timeframe,
# the bar counts and the cached history file all come from .env — the same file
# ingestion and the runner read — so a rehearsal cannot aim at a symbol the
# engine is not watching or a window the runner will not keep:
#
#   QTE_ENGINE__SYMBOLS            the symbol, first entry
#   QTE_ENGINE__SIGNAL_TIMEFRAME   the timeframe
#   QTE_SIMULATOR__GENERATE_BARS   synthetic bars for `make warmup`
#   QTE_SIMULATOR_PARQUET_FILE     the vendor parquet `make warmup-cache` plays
#   QTE_SIMULATOR__CACHE_BARS      how many of its trailing bars
#
# The one exception: a synthetic run needs a starting price, and the simulator
# only knows one once a tick, a bar or an earlier replay has set it. On a cold
# simulator pass it — `make warmup START=2400`, `make sim-walk PRICE=2400` — or
# run `make bar ...` first. It is never guessed from the symbol name.
#
# For a one-off, pass the flag instead of editing .env:
#   uv run qte-simulator replay --generate 500 --seed 7 --start-price 2400

sim: ## Run the dev websocket market data simulator (QTE_ENV=dev only)
	uv run qte-simulator serve

sim-status: ## What the simulator is doing, and who is attached to it
	uv run qte-simulator status

# File prices continue the forward series too, so the wall-clock flush cannot
# split historical bars. Verify the full warm-up, including runs sent in batches.
warmup-cache: ## Warm the engine from the cached vendor parquet (QTE_SIMULATOR_PARQUET_FILE)
	uv run qte-simulator replay --verify --timeout 120

warmup sim-replay: ## Warm the engine with synthetic bars (needs START=<price> on a cold simulator)
	uv run qte-simulator replay --generate --seed 7 $(if $(START),--start-price $(START),) --verify

# SYMBOL and TF are overrides, not defaults: left unset the CLI takes the first
# of QTE_ENGINE__SYMBOLS and the engine signal timeframe, which is what
# ingestion subscribed to. Naming anything else sends a bar the engine ignores.
bar sim-bar: ## One bar, round-tripped: make bar O=2400 H=2412.5 L=2396.25 C=2408.75 [V=150] [SYMBOL=] [TF=]
	uv run qte-simulator bar $(if $(SYMBOL),--symbol $(SYMBOL),) $(if $(TF),--timeframe $(TF),) \
		--open $(O) --high $(H) --low $(L) --close $(C) \
		$(if $(V),--volume $(V),) --verify

signal: ## Warmup + drift replay expected to fire a signal (needs START=<price> on a cold simulator)
	uv run qte-simulator replay --generate --seed 7 $(if $(START),--start-price $(START),) --verify
	uv run qte-simulator replay --generate 60 --seed 3 --drift 0.004 \
		--volatility 0.0015 --verify --expect-signal

sim-walk: ## Stream a live-ish random walk until stopped (needs PRICE=<price> on a cold simulator)
	uv run qte-simulator walk --rate 5 $(if $(PRICE),--price $(PRICE),)

sim-stop: ## Stop every background generator
	uv run qte-simulator stop

sim-reset: ## Clear Redis + reset the simulator cursor + restart ingestion (fixes 'no candle arrived')
	-uv run qte-simulator stop
	-uv run qte-simulator reset
	docker compose exec -T redis-cache redis-cli FLUSHDB
	docker compose restart data-ingestion strategy-runner

sim-watch: ## Tail closed candles and emitted signals on NATS
	uv run qte-simulator watch

##@ Live control

# Probed from inside a running service container, not from the host. The
# container carries the stack's real namespace (in production QTE_ENV comes
# from the compose overlay, not from .env), and with Tailscale on the broker's
# NATS is reachable only through broker-nats-relay on the compose network.
# Either app container will do: both get the same environment, and the probe
# opens its own connections. `--profile "*"` so the table lists the tailnet
# and bot containers whatever the switches say today.
status: ## Containers, then every link: Redis, Postgres, NATS, runner, ingestion, forecasts, MT5 ingester, broker
	@docker compose --profile "*" ps --all
ifeq ($(TAILSCALE_ACTIVE),1)
	@echo
	@$(TS_CLI) status || echo "The tailscale container did not answer - see make tailscale-status."
endif
	@echo
	@for service in strategy-runner data-ingestion; do \
		if [ -n "$$(docker compose ps --quiet --status running $$service 2>/dev/null)" ]; then \
			docker compose exec -T $$service qte-control status; \
			exit $$?; \
		fi; \
	done; \
	echo "Neither strategy-runner nor data-ingestion is running, so nothing can be probed" >&2; \
	echo "from inside the stack. Start it with make start, then run make status again." >&2; \
	exit 1

shadow-status: ## Show whether signals are reaching the broker
	uv run qte-control shadow status

shadow-on: ## Pause delivery to the broker on every running runner
	uv run qte-control shadow on

shadow-off: ## Resume delivery to the broker (GOES LIVE — prompts to confirm)
	uv run qte-control shadow off

ping: ## Ask the running runners to identify themselves
	uv run qte-control ping

# The end-to-end drill. Fires one open cycle per mounted strategy at the
# broker's SIGNALS_DEMO.<strategy> subject: the broker renders its Telegram
# notification and forwards nothing to a worker, so this is safe to run against
# a live stack. STRATEGY= narrows it to one strategy, SYMBOL= to one symbol;
# with neither, every mounted strategy is fired on the first symbol it is
# mapped to. See src/qte_strategy_engine/demo_signal.py.
demo-signal: ## Fire a demo open cycle at the broker, Telegram only [STRATEGY=] [SYMBOL=]
	uv run qte-control demo-signal $(if $(STRATEGY),--strategy $(STRATEGY),) $(if $(SYMBOL),--symbol $(SYMBOL),)

# The position chart drill: synthetic bars, a fake entry and a fake close, and
# both charts sent everywhere a real cycle's go — PNGs into data/chart_png/, a
# DEMO card with the chart as its reply (then replaced by the exit chart) in
# QTE's own chats, and the cycle plus its charts on the broker's SIGNALS_DEMO
# and CHARTS subjects. Nothing reaches a worker and no engine state is touched.
# SCENARIO=out-of-cache draws the exit as if the entry bar had left Redis.
# PNG=0, TELEGRAM=0 or BROKER=0 skips that destination.
# See src/qte_strategy_engine/demo_chart.py.
demo-chart: ## Fake a position and send its entry/exit charts [SYMBOL= TF= SIDE= EXIT= SCENARIO= PNG=0 TELEGRAM=0 BROKER=0]
	uv run qte-control demo-chart $(if $(SYMBOL),--symbol $(SYMBOL),) $(if $(TF),--timeframe $(TF),) $(if $(SIDE),--side $(SIDE),) $(if $(EXIT),--exit $(EXIT),) $(if $(SCENARIO),--scenario $(SCENARIO),) $(if $(filter 0,$(PNG)),--no-png,) $(if $(filter 0,$(TELEGRAM)),--no-telegram,) $(if $(filter 0,$(BROKER)),--no-broker,)

owner-status: ## Show who holds each service ownership claim for this namespace [SERVICE=]
	uv run qte-control owner status $(if $(SERVICE),--service $(SERVICE),)

owner-check: ## Report a claim nothing answers for; exit 1 when one is stale [SERVICE=]
	uv run qte-control owner check $(if $(SERVICE),--service $(SERVICE),)

# One claim at a time, the runner's unless SERVICE= names another: the command
# asks for one key's namespace to be typed back.
#
# YES=1 skips the typed-namespace prompt and nothing else: the refusal while the
# service answers the ping, and the compare-and-delete against the holder it
# printed, both still apply. It is here because that prompt needs a TTY, and a
# `make` run from a deploy script or an agent terminal does not always have
# one — without it the clear reads an empty line and aborts.
owner-clear: ## Remove a stale claim after an unclean exit [SERVICE=ingestion] (YES=1 skips the prompt)
	uv run qte-control owner clear --service $(or $(SERVICE),runner) $(if $(YES),--yes,)

# A claim an unclean exit left behind refuses every new container of that
# service, and the refusal only shows up as a crash loop minutes after the build
# started — by which time the container that could explain it is gone. Checked
# before the build instead, for every claim the stack takes.
# SKIP_OWNER_CHECK=1 is for the incident where one service has to be redeployed
# while another's claim is still stale.
#
# The check reads the claim out of Redis and pings for a process that answers
# for it, so it needs both to be reachable. On the `make stop` -> `make
# start-prod` redeploy they are not: the stack is down, the check reported
# "not checked" for everything and the deploy went ahead into the very crash
# loop it exists to prevent. So the two stateless dependencies come up first.
# They hold no claim of their own, they are what the claim is read and verified
# through, and the deploy was going to start them seconds later anyway. The
# claim survives in Redis across the whole teardown because its volume does.
#
# Not blocking when a dependency is still unreachable is deliberate and stays
# that way: `owner check` prints "not checked" and exits 0 for that case, since
# an operator bringing a broken stack back up must not be stopped by the
# machinery meant to warn them. It never reports a stale claim it could not
# verify -- an unreachable NATS rules nothing out rather than meaning "nothing
# is running" -- so this cannot send anyone to clear a claim that is live.
owner-preflight:
	@if [ -n "$(SKIP_OWNER_CHECK)" ]; then \
		echo "Ownership check skipped (SKIP_OWNER_CHECK is set)"; \
		exit 0; \
	fi; \
	docker compose $(PROD_COMPOSE_FILES) up -d --wait --wait-timeout 60 redis-cache nats >/dev/null 2>&1 || \
		echo "Could not start redis-cache and nats for the ownership check - it may report nothing" >&2; \
	uv run qte-control owner check

.PHONY: help install install-dev lock test lint format check tiingo mt5 binance simulator market-plan \
	build build-prod log-directory chart-directory forecast-directory up start stop down restart restart-preflight dev dev-restart logs logging logging-broker nuke tailscale-status \
	strategy-mount strategy-audit strategy-requirements strategy-test strategies audit audit-strict strategy-mapping \
	forecast-config forecast-audit forecast-mount forecast-check forecast-requirements forecast-restart \
	db-upgrade db-downgrade db-revision db-current db-history db-check \
	download backtest chart doc-reference reports csv-import costs \
	sim sim-status sim-replay warmup warmup-cache sim-bar bar signal sim-walk sim-stop sim-reset sim-watch \
	status shadow-status shadow-on shadow-off ping demo-signal demo-chart owner-status owner-check owner-clear \
	owner-preflight
