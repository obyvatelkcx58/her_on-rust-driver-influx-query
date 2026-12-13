SHELL := /bin/bash

.DEFAULT_GOAL := help

CARGO ?= cargo

.PHONY: help build test fmt fmt-check clippy live-test

help: ## Show available targets
	@grep -hE '^[a-zA-Z0-9_-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "} {printf "  %-12s %s\n", $$1, $$2}'

build: ## Build the library and the examples, all features
	$(CARGO) build --all-targets --all-features

test: ## Run the unit tests and the doc tests, all features
	$(CARGO) test --all-features

# rustfmt.toml has options of nightly rustfmt only.
fmt: ## Format the code
	$(CARGO) +nightly fmt --all

fmt-check: ## Check the formatting of the code
	$(CARGO) +nightly fmt --all -- --check

clippy: ## Lint the code, warnings are errors
	$(CARGO) clippy --all-targets --all-features -- -D warnings

live-test: ## Run tests/live.rs against InfluxDB 2 and InfluxDB 3 Core started in docker
	scripts/live-test.sh
