# =============================================================
# Subway Traffic Query System — developer commands
# =============================================================
PYTHON ?= python3

.PHONY: help setup infra-up infra-down db-init producer producer-once \
        consumer query test compile clean

help: ## Show available commands
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

setup: ## Create venv, install dependencies, copy .env.example -> .env
	$(PYTHON) -m venv .venv
	.venv/bin/pip install --upgrade pip
	.venv/bin/pip install -r requirements-dev.txt
	@test -f .env || cp .env.example .env
	@echo "Done. Edit .env with your credentials, then run: make infra-up"

infra-up: ## Start PostgreSQL + Redis via docker compose
	docker compose up -d

infra-down: ## Stop infrastructure containers
	docker compose down

infra-logs: ## Tail infrastructure logs
	docker compose logs -f

db-init: ## Create the PostgreSQL schema (requires running Postgres)
	$(PYTHON) init_db.py

producer: ## Run the Data Producer (continuous fetch loop)
	$(PYTHON) -m data_producer.producer

producer-once: ## Fetch and push one batch of GTFS-realtime data, then exit
	$(PYTHON) -m data_producer.producer --once -v

consumer: ## Run the Data Consumer service (Flask, port 5001)
	$(PYTHON) -m consumer_service.app

query: ## Run the Query API service (Flask, port 5000)
	$(PYTHON) -m query_service.app

test: ## Run the pytest suite
	$(PYTHON) -m pytest -v

compile: ## Byte-compile all Python files to catch syntax errors
	$(PYTHON) -m compileall -q data_producer consumer_service query_service utils database.py init_db.py scripts tests

clean: ## Remove cache artifacts
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
	find . -type d -name .pytest_cache -prune -exec rm -rf {} +
