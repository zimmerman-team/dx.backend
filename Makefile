# dx.backend: the same commands as every DX repo (`make help`).
# `make setup` once, then `make dev` runs the backend on this machine. To run the
# whole DX stack, in Docker or not, use infra.dx.

PYTHON ?= 3.11
VENV := .venv
IMAGE ?= dx-backend:local

# `make audit` runs the scan that .github/workflows/security.yaml runs: with
# trivy if it's installed, otherwise with Trivy's image, pinned by digest.
TRIVY_IMAGE := ghcr.io/aquasecurity/trivy:0.77.0@sha256:6c905f47039ccead7e05e9c452b9a880e02d5a410d7eb6b70fa71fd9f7f54a36
TRIVY := $(or $(shell command -v trivy),docker run --rm -v "$(CURDIR):/src:ro" -w /src -v trivy-cache:/root/.cache/trivy $(TRIVY_IMAGE))

.DEFAULT_GOAL := help
.PHONY: help setup lock dev build logs lint audit

help: ## List the commands
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "} {printf "  %-10s %s\n", $$1, $$2}'

setup: ## Create a Python 3.11 virtualenv in .venv with the dependencies, create .env
	@if command -v uv >/dev/null; then \
	  [ -d $(VENV) ] || uv venv --python $(PYTHON) $(VENV); \
	  uv pip install --python $(VENV)/bin/python -r requirements.txt; \
	else \
	  [ -d $(VENV) ] || python$(PYTHON) -m venv $(VENV); \
	  $(VENV)/bin/pip install -r requirements.txt; \
	fi
	@[ -f .env ] || { cp .env.example .env && echo "Created .env from .env.example"; }

lock: ## Pin every dependency in requirements.txt with its hashes, from requirements.in
	@command -v uv >/dev/null || { echo "make lock needs uv: https://docs.astral.sh/uv/" >&2; exit 1; }
	uv pip compile --quiet requirements.in --universal --python-version=$(PYTHON) --generate-hashes --output-file=requirements.txt

dev: ## Run the backend on http://localhost:4004, reloading on changes
	@[ -x $(VENV)/bin/flask ] || { echo "No virtualenv yet: run make setup." >&2; exit 1; }
	$(VENV)/bin/flask --app app run --port 4004 --debug

build: ## Build the Docker image, as CI does
	docker build -t $(IMAGE) .

logs: ## Follow the backend's log file
	tail -f logging/backend.log

lint: ## Check code style
	$(VENV)/bin/flake8 .

audit: ## Check the lock files for known high and critical vulnerabilities, as CI does
	$(TRIVY) fs --scanners vuln --severity HIGH,CRITICAL --ignore-unfixed --ignorefile .trivyignore.yaml --exit-code 1 .
