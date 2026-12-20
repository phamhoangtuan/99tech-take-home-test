SHELL := /bin/sh

UV ?= uv
DBT = DBT_PROFILES_DIR=. $(UV) run dbt
DBT_FLAGS ?= --no-use-colors

N ?= 20

.PHONY: all help setup seed format lint check load-finance load-batch-1 \
	load-batch-2 backfill cdc-health build run test unit-test snapshot \
	full-refresh summary finance-report verify-incremental validate \
	tables query preview reset clean

help:
	@echo "Jaffle Shop dbt project targets:"
	@echo "  all                 Clean -> setup/lint/seed -> batch 1 -> batch 2 -> checks"
	@echo "  setup               Install Python dependencies with uv (.venv)"
	@echo "  seed                dbt seed (known CDC gap exceptions)"
	@echo "  format              Format Python (ruff) and SQL (sqlfluff fix)"
	@echo "  lint                Check Python and SQL formatting and lint"
	@echo "  load-finance        Load Finance reference revenue CSV into raw"
	@echo "  load-batch-1        Load batch_1 CDC events and customer export"
	@echo "  load-batch-2        Load batch_2 (only after building on batch_1)"
	@echo "  backfill            Replay missing CDC events: TABLE=cdc_payments FILE=path.csv"
	@echo "  cdc-health          Detect zero-event hours vs known gap exceptions"
	@echo "  build               dbt build (models, seed, snapshot and tests)"
	@echo "  run                 dbt run (models and snapshot only)"
	@echo "  test                dbt test (data tests only)"
	@echo "  unit-test           pytest + dbt unit tests (revenue mart)"
	@echo "  snapshot            dbt snapshot (customer history)"
	@echo "  summary             Warehouse row counts and Finance reconciliation"
	@echo "  finance-report      Detailed Finance difference analysis"
	@echo "  tables              List warehouse tables and views"
	@echo "  query               Run SQL: make query Q=\"SELECT ... LIMIT 5\""
	@echo "  preview             Preview rows: make preview TABLE=main.orders N=20"
	@echo "  full-refresh        dbt build --full-refresh (rebuilds local tables)"
	@echo "  verify-incremental  Compare current DB with a full refresh in a temp copy"
	@echo "  validate            lint + build + unit-test + verify-incremental"
	@echo "  reset               Delete the local DuckDB warehouse file"
	@echo "  clean               Delete warehouse and dbt artifacts"

all:
	@echo "==> clean everything"
	@$(MAKE) --no-print-directory clean
	@echo "==> setup and lint"
	@$(MAKE) --no-print-directory setup
	@$(MAKE) --no-print-directory lint
	@echo "==> seed CDC gap exceptions"
	@$(MAKE) --no-print-directory seed
	@echo "==> load Finance reference and batch 1"
	@$(MAKE) --no-print-directory load-finance
	@$(MAKE) --no-print-directory load-batch-1
	@echo "==> build, test and summarize batch 1"
	@$(MAKE) --no-print-directory build
	@$(MAKE) --no-print-directory summary
	@echo "==> query tools on batch 1"
	@$(MAKE) --no-print-directory tables
	@$(MAKE) --no-print-directory preview TABLE=main.orders N=5
	@$(MAKE) --no-print-directory query Q="SELECT COUNT(*) AS orders, COUNT(*) FILTER (WHERE is_deleted) AS deleted FROM main.orders"
	@echo "==> load batch 2, incremental build, test and summarize"
	@$(MAKE) --no-print-directory load-batch-2
	@$(MAKE) --no-print-directory build
	@$(MAKE) --no-print-directory test
	@$(MAKE) --no-print-directory summary
	@echo "==> Finance report and CDC gap health"
	@$(MAKE) --no-print-directory finance-report
	@$(MAKE) --no-print-directory cdc-health
	@echo "==> unit tests (pytest + dbt unit test)"
	@$(MAKE) --no-print-directory unit-test
	@echo "==> verify incremental build equals full refresh (temp copy)"
	@$(MAKE) --no-print-directory verify-incremental
	@echo "==> ALL STEPS PASSED"

seed:
	$(DBT) seed $(DBT_FLAGS)

setup:
	$(UV) sync

format:
	$(UV) run ruff format scripts python_tests
	$(UV) run ruff check --fix scripts python_tests
	DBT_PROFILES_DIR=. $(UV) run sqlfluff fix models snapshots tests

lint:
	$(UV) run ruff format --check scripts python_tests
	$(UV) run ruff check scripts python_tests
	DBT_PROFILES_DIR=. $(UV) run sqlfluff lint models snapshots tests

check: lint

load-finance:
	$(UV) run python scripts/ops.py load finance

load-batch-1:
	$(UV) run python scripts/ops.py load batch_1

load-batch-2:
	$(UV) run python scripts/ops.py load batch_2

backfill:
	@test -n "$(TABLE)" -a -n "$(FILE)" || (echo 'Usage: make backfill TABLE=cdc_payments FILE=path.csv [BATCH=label]'; exit 1)
	$(UV) run python scripts/ops.py backfill --table "$(TABLE)" --file "$(FILE)" $(if $(BATCH),--batch "$(BATCH)")

cdc-health:
	$(UV) run python scripts/ops.py cdc-health

build:
	$(DBT) build $(DBT_FLAGS)

run:
	$(DBT) run $(DBT_FLAGS)

test:
	$(DBT) test $(DBT_FLAGS)

unit-test:
	$(UV) run pytest -q
	$(DBT) test $(DBT_FLAGS) --select test_type:unit

snapshot:
	$(DBT) snapshot $(DBT_FLAGS)

full-refresh:
	$(DBT) build --full-refresh $(DBT_FLAGS)

summary:
	$(UV) run python scripts/ops.py summary

finance-report:
	$(UV) run python scripts/ops.py finance-report

tables:
	$(UV) run python scripts/ops.py query --tables

query:
	@test -n "$(Q)" || (echo 'Usage: make query Q="SELECT ..."'; exit 1)
	$(UV) run python scripts/ops.py query "$(Q)"

preview:
	@test -n "$(TABLE)" || (echo 'Usage: make preview TABLE=main.orders N=20'; exit 1)
	$(UV) run python scripts/ops.py query --table "$(TABLE)" --limit $(N)

validate: lint build unit-test verify-incremental

verify-incremental:
	@tmp=$$(mktemp -d); \
	trap 'rm -rf "$$tmp"' EXIT; \
	mkdir -p "$$tmp/project"; \
	rsync -a --exclude '.venv' --exclude 'target' --exclude 'logs' \
		--exclude '.git' --exclude '*.duckdb*' --exclude '.DS_Store' \
		"$(CURDIR)/" "$$tmp/project/"; \
	cp "$(CURDIR)/jaffle_shop.duckdb" "$$tmp/project/jaffle_shop.duckdb"; \
	( cd "$$tmp/project" && DBT_PROFILES_DIR=. \
		"$(CURDIR)/.venv/bin/dbt" build --full-refresh --no-use-colors \
		> full_refresh.log 2>&1 ) || { tail -30 "$$tmp/project/full_refresh.log"; exit 1; }; \
	$(UV) run python scripts/ops.py compare \
		--incremental-db "$(CURDIR)/jaffle_shop.duckdb" \
		--full-refresh-db "$$tmp/project/jaffle_shop.duckdb"

reset:
	rm -f jaffle_shop.duckdb jaffle_shop.duckdb.wal

clean: reset
	rm -rf target logs dbt_packages dbt_internal_packages .pytest_cache \
		.user.yml scripts/__pycache__ python_tests/__pycache__
