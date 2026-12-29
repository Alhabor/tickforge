.DEFAULT_GOAL := help

UV ?= uv
VENV ?= .venv
PYTHON ?= $(VENV)/bin/python
MATURIN ?= $(VENV)/bin/maturin
PYTEST ?= $(VENV)/bin/pytest
RUFF ?= $(VENV)/bin/ruff
TICKFORGE ?= $(VENV)/bin/tickforge

DATE ?= 2025-03-03
DATA_DIR ?= data
DEMO_DATA_DIR ?= data/demo
BENCH_DATA_DIR ?= data/bench
REPORT_DIR ?= reports
DEMO_SYMBOLS ?= 200
PARITY_SYMBOLS ?= 20
BENCH_SYMBOLS ?= 200
PANDAS_SYMBOLS ?= 20
EVENTS_PER_SYMBOL ?= 3000
SHARDS ?= 8
SEED ?= 42

.PHONY: help setup build build-debug test-rust test-py test lint parity demo bench bench-5000 clean

help: ## Show available targets
	@awk 'BEGIN {FS = ":.*##"; printf "TickForge Make Targets:\n"} /^[a-zA-Z0-9_-]+:.*?##/ {printf "  %-14s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

setup: ## Create .venv with uv and install Python + dev dependencies
	$(UV) venv --python 3.12 $(VENV)
	$(UV) pip install --python $(PYTHON) polars pyarrow pandas numpy pydantic pyyaml typer rich psutil maturin pytest ruff

build: ## Build and install Rust extension (tickforge._core) in release mode
	VIRTUAL_ENV=$(CURDIR)/$(VENV) $(MATURIN) develop --release

build-debug: ## Build and install Rust extension (tickforge._core) in debug mode
	VIRTUAL_ENV=$(CURDIR)/$(VENV) $(MATURIN) develop

test-rust: ## Run Rust core unit & integration tests
	cargo test -p tickforge-core

test-py: ## Run Python test suite with pytest
	$(PYTEST)

test: test-rust test-py ## Run both Rust and Python test suites

lint: ## Run Rust clippy and Python ruff checks
	cargo clippy --workspace --all-targets -- -D warnings
	$(RUFF) check python tests

parity: ## Run Rust vs Pandas numerical parity gate (auto-generates data if missing)
	@mkdir -p $(REPORT_DIR)
	@test -d "$(DATA_DIR)/raw/date=$(DATE)" || \
		$(TICKFORGE) sim \
			--date $(DATE) \
			--symbols $(PARITY_SYMBOLS) \
			--events-per-symbol $(EVENTS_PER_SYMBOL) \
			--shards $(SHARDS) \
			--output $(DATA_DIR) \
			--seed $(SEED)
	$(TICKFORGE) parity \
		--data-dir $(DATA_DIR) \
		--date $(DATE) \
		--symbols $(PARITY_SYMBOLS) \
		--report $(REPORT_DIR)/parity_$(DATE).html

demo: ## End-to-end demo: sim -> run -> parity -> HTML reports (isolated under data/demo)
	@mkdir -p $(REPORT_DIR)
	$(TICKFORGE) sim \
		--date $(DATE) \
		--symbols $(DEMO_SYMBOLS) \
		--events-per-symbol $(EVENTS_PER_SYMBOL) \
		--shards $(SHARDS) \
		--output $(DEMO_DATA_DIR) \
		--seed $(SEED) \
		--overwrite
	$(TICKFORGE) run \
		--data-dir $(DEMO_DATA_DIR) \
		--date $(DATE) \
		--report $(REPORT_DIR)/pipeline_$(DATE).html
	$(TICKFORGE) parity \
		--data-dir $(DEMO_DATA_DIR) \
		--date $(DATE) \
		--symbols $(PARITY_SYMBOLS) \
		--report $(REPORT_DIR)/parity_$(DATE).html

bench: ## Run 3-engine benchmark suite (Pandas vs Polars vs Rust) + HTML/JSON report
	@mkdir -p $(REPORT_DIR)
	$(TICKFORGE) bench \
		--data-dir $(BENCH_DATA_DIR) \
		--date $(DATE) \
		--symbols $(BENCH_SYMBOLS) \
		--events-per-symbol $(EVENTS_PER_SYMBOL) \
		--pandas-symbols $(PANDAS_SYMBOLS) \
		--report $(REPORT_DIR)/bench_$(DATE).html \
		--json-out $(REPORT_DIR)/bench_$(DATE).json

bench-5000: ## Run benchmark suite including full 5,000-stock A-share stress test
	@mkdir -p $(REPORT_DIR)
	$(TICKFORGE) bench \
		--data-dir $(BENCH_DATA_DIR) \
		--date $(DATE) \
		--symbols $(BENCH_SYMBOLS) \
		--events-per-symbol $(EVENTS_PER_SYMBOL) \
		--pandas-symbols $(PANDAS_SYMBOLS) \
		--stress-symbols 5000 \
		--report $(REPORT_DIR)/bench_5000_$(DATE).html \
		--json-out $(REPORT_DIR)/bench_5000_$(DATE).json

clean: ## Remove disposable reports, caches, and build artifacts while preserving all data
	rm -rf reports .pytest_cache .ruff_cache dist build
	find python tests -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	cargo clean
