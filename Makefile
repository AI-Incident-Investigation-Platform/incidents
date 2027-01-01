.PHONY: help config check lint-fix test test-integration test-all migrate upgrade run build secret migrate-job deploy up

SHELL := /bin/bash

CLUSTER ?= aiip
CONTEXT ?= k3d-aiip
NAMESPACE ?= apps
KUBECTL := kubectl --context $(CONTEXT) -n $(NAMESPACE)
TAG_FILE := .image-tag
ON_HOST := DATABASE__POSTGRES_HOST=localhost CACHE__HOST=localhost \
           AUTH__URL=http://localhost:8001 PROJECTS__URL=http://localhost:8003 \
           AI_BACKEND__URL=http://localhost:8000 \
           RABBITMQ__URL=$$(sed -n 's|^url = "\(amqp://[^@]*@\)[^:/]*\(.*\)"|\1localhost\2|p' config.toml)
NEED_FORWARD = @nc -z localhost 5432 2>/dev/null || { echo "инфра закрыта: запусти make -C ../infra forward в соседнем терминале"; exit 1; }

help:
	@echo "config                    config.toml из примера и выдачи инфры (первый запуск)"
	@echo "run, check, lint-fix, test, test-integration, test-all, migrate MSG=..., upgrade"
	@echo "build, secret, migrate-job, deploy, up (k3d-aiip, namespace apps)"
	@echo "Секреты — в config.toml (в гит не попадает); для хоста run/migrate переопределяют адреса"

check:
	uv run ruff format --check src tests
	uv run ruff check src tests
	uv run mypy src tests

lint-fix:
	uv run ruff format src tests
	uv run ruff check --fix src tests

test:
	uv run pytest tests/unit

test-integration:
	uv run pytest tests/integration

test-all:
	uv run pytest tests

config:
	@test -f config.toml && { echo "config.toml уже есть"; exit 1; } || true
	@set -euo pipefail; \
	TEMP=$$(mktemp .config.toml.XXXXXX); \
	trap 'rm -f "$$TEMP"' EXIT; \
	{ sed -n '/^\[service\]/,/^\[database\]/p' config.toml.example | sed '$$d'; \
	   $(MAKE) -s -C ../infra service name=incidents; } > "$$TEMP"; \
	chmod 600 "$$TEMP"; \
	ln "$$TEMP" config.toml
	@echo "config.toml создан; впиши auth.client_secret из make client name=incidents в auth"

migrate:
	$(NEED_FORWARD)
	@test -f config.toml || { echo "нужен config.toml: make config"; exit 1; }
	$(ON_HOST) uv run alembic revision --autogenerate -m "$(MSG)"

upgrade:
	$(NEED_FORWARD)
	@test -f config.toml || { echo "нужен config.toml: make config"; exit 1; }
	$(ON_HOST) uv run alembic upgrade head

run:
	$(NEED_FORWARD)
	@test -f config.toml || { echo "нужен config.toml: make config"; exit 1; }
	$(ON_HOST) uv run python -m src

build:
	@set -euo pipefail; \
	TAG=aiip-incidents:$$(date -u +%Y%m%d%H%M%S); \
	docker build --build-context kit=../aiip-kit -t $$TAG .; \
	k3d image import $$TAG -c $(CLUSTER); \
	echo $$TAG > $(TAG_FILE); \
	echo "собран $$TAG"

secret:
	@test -f config.toml || { echo "нужен config.toml: make config"; exit 1; }
	@set -euo pipefail; \
	$(KUBECTL) create secret generic incidents --from-file=config.toml \
		--dry-run=client -o yaml | $(KUBECTL) apply -f - >/dev/null

migrate-job:
	@test -f $(TAG_FILE) || { echo "нет $(TAG_FILE): сначала make build"; exit 1; }
	@grep -q "aiip-incidents:dev" k8s/migrate.yaml || { echo "в k8s/migrate.yaml нет aiip-incidents:dev — замена образа не сработает"; exit 1; }
	@set -euo pipefail; \
	IMAGE=$$(cat $(TAG_FILE)); \
	$(KUBECTL) delete job incidents-migrate --ignore-not-found; \
	sed "s|aiip-incidents:dev|$$IMAGE|" k8s/migrate.yaml | $(KUBECTL) apply -f -; \
	$(KUBECTL) wait --for=condition=complete job/incidents-migrate --timeout=180s || { $(KUBECTL) logs job/incidents-migrate; exit 1; }

deploy:
	@test -f $(TAG_FILE) || { echo "нет $(TAG_FILE): сначала make build"; exit 1; }
	@grep -q "aiip-incidents:dev" k8s/deployment.yaml || { echo "в k8s/deployment.yaml нет aiip-incidents:dev — замена образа не сработает"; exit 1; }
	@set -euo pipefail; \
	IMAGE=$$(cat $(TAG_FILE)); \
	kubectl kustomize k8s | sed "s|aiip-incidents:dev|$$IMAGE|" | $(KUBECTL) apply -f -; \
	$(KUBECTL) rollout status deployment/incidents --timeout=180s || { $(KUBECTL) rollout undo deployment/incidents; exit 1; }

up: build
	$(MAKE) secret
	$(MAKE) migrate-job
	$(MAKE) deploy
