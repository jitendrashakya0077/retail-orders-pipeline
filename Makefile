PYTHON ?= python3
export PYTHONPATH := src
START ?= 2026-12-01
DAYS ?= 3
ORDERS ?= 300

.PHONY: help install demo generate run backfill verify test clean

help:
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "%-12s %s\n", $$1, $$2}'

install: ## install runtime and test dependencies
	$(PYTHON) -m pip install -r requirements-dev.txt

demo: ## generate and publish a few days from scratch
	$(PYTHON) -m retail_pipeline.cli demo --days $(DAYS) --orders $(ORDERS)

generate: ## land synthetic batches
	$(PYTHON) -m retail_pipeline.cli generate --start $(START) --days $(DAYS) --orders $(ORDERS)

run: ## publish one date: make run DATE=2026-12-02
	$(PYTHON) -m retail_pipeline.cli run --date $(DATE)

backfill: ## publish a range: make backfill START=2026-12-01 END=2026-12-05
	$(PYTHON) -m retail_pipeline.cli backfill --start $(START) --end $(END)

verify: ## re-check every published partition
	$(PYTHON) -m retail_pipeline.cli verify

test: ## run the test suite
	$(PYTHON) -m pytest

clean: ## remove generated data and caches
	rm -rf data .pytest_cache
	find . -name __pycache__ -type d -prune -exec rm -rf {} +
