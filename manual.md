# Manual: Setup and Run From Start to End

This manual walks through installing the project, loading the data in the
required order (batch 1 first, build, then batch 2), running the build/tests,
reproducing every evidence file in `outputs/`, and verifying the incremental
result against a full refresh.

For design rationale and code explanation see [`explanation.md`](explanation.md).
For the summary write-up see [`README.md`](README.md).

## Prerequisites

- `git`
- [`uv`](https://docs.astral.sh/uv/) (manages Python >= 3.12 and all
  dependencies; tested with uv 0.6.10)
- `make` and `rsync` (macOS/Linux standard; `rsync` is used only by
  `make verify-incremental`)

Python, `dbt-core` 1.12.8, `dbt-duckdb` 1.12.0, `duckdb` 2.0.1, `ruff` 0.17.8
and `sqlfluff` 4.6.1 are installed into `.venv/` by `uv sync` from
`pyproject.toml` + `uv.lock`.

> Note: the `dbt` binary on your PATH may be a different dbt installation.
> Always use `uv run dbt ...` (or the Makefile), which uses this project's
> pinned environment. Likewise the DuckDB Python version (2.0.1) writes a
> newer storage format than some older DuckDB CLIs, so inspect the local
> warehouse with `uv run python` or the helper scripts.

## 0. Get the repository

```bash
git clone <repo-url> jaffle-shop
cd jaffle-shop
```

All commands below are run from the repository root. `profiles.yml` is at the
root, so direct dbt commands need `DBT_PROFILES_DIR=.`; the Makefile sets this
automatically.

## 1. Install dependencies

```bash
make setup          # runs: uv sync
```

Check the environment:

```bash
uv run dbt --version
# Core: installed 1.12.8 | Plugins: duckdb 1.12.0
uv run python -c "import duckdb; print(duckdb.__version__)"   # 2.0.1
```

## 2. Format and lint (optional but recommended)

```bash
make format         # ruff format + fix Python, sqlfluff fix SQL
make lint           # ruff format --check, ruff check, sqlfluff lint
```

- Ruff enforces max line length 80 and single quotes for Python.
- SQLFluff uses the dbt templater with DuckDB and uppercase keywords /
  functions / types / literals, lowercase identifiers. `macros/` is excluded
  from SQLFluff because it is Jinja-heavy; macros are written in the same
  style.

## 3. Start from a clean warehouse

```bash
make reset          # rm -f jaffle_shop.duckdb jaffle_shop.duckdb.wal
```

`make reset` deletes only the local DuckDB file; `make clean` also removes
`target/`, `logs/`, `dbt_packages/`.

## 4. Load Finance reference and batch 1

```bash
make load-finance   # uv run python scripts/load_batch.py finance
make load-batch-1   # uv run python scripts/load_batch.py batch_1
```

Expected loader output (counts):

- `raw.finance_daily_revenue`: 31 rows
- `raw.cdc_orders`: 3,861 rows (batch_1)
- `raw.cdc_payments`: 3,948 rows (batch_1; `gateway` filled with NULL because
  the column is added in batch 2)
- `raw.customer_exports`: 500 rows (batch_1)

The loader refuses to load `batch_2` before `batch_1` exists.

## 5. Build on batch 1

```bash
make build          # DBT_PROFILES_DIR=. uv run dbt build --no-use-colors
make summary        # uv run python scripts/warehouse_summary.py
```

Expected:

- `dbt build`: **PASS=100, WARN=0, ERROR=0** (4 staging views,
  `int_customers_current`, 2 incremental marts, `customers_snapshot`, 2 table
  marts and 90 tests).
- `orders`: 1,774 rows (1,765 live, 9 deleted)
- `payments`: 2,073 rows (0 deleted)
- `customers_snapshot`: 500 rows (500 current, 0 closed)
- `customer_history`: 500 masked rows
- `finance_daily_revenue`: 105 rows, 2018-01-02 .. 2018-04-13; 16 rows in the
  10–16 Apr window
- `summary` shows 31 differing rows vs Finance at this point. This is expected
  after batch 1 only: Apr 14–16 have no events yet, later returns and
  late-arriving batch 2 events have not landed, and the payments CDC gap on
  Apr 13 is already missing. The Finance reconciliation test is gated to only
  enforce once the whole reference period has landed, so the batch-1 build
  passes.

### Reproduce `outputs/batch_1_*` exactly

```bash
make reset
{
  echo '=== load finance reference ==='
  make load-finance
  echo
  echo '=== load batch_1 ==='
  make load-batch-1
} 2>&1 | tee outputs/batch_1_load.log
DBT_PROFILES_DIR=. uv run dbt build --no-use-colors 2>&1 | tee outputs/batch_1_dbt_build.log
uv run python scripts/warehouse_summary.py | tee outputs/batch_1_summary.txt
```

## 6. Load batch 2 and build incrementally

```bash
make load-batch-2   # appends batch_2; raises if batch_1 is missing
make build          # incremental build; NOT a full refresh
make summary
make finance-report
```

Expected loader output: +5,729 orders events, +3,102 payments events, +500
customer export rows.

Expected incremental build:

- `orders` incremental merge: **OK 2,378** rows touched
- `payments` incremental merge: **OK 1,573** rows touched
- `customers_snapshot`: **OK 15** (15 changed customers get a new version)
- `finance_daily_revenue`: 120 rows
- `customer_history`: 515 rows
- `dbt build`: **PASS=100, WARN=0, ERROR=0**

Expected `make summary` after batch 2:

- `orders` 3,055 (3,042 live, 13 deleted)
- `payments` 3,633 (0 deleted)
- `customers_snapshot` 515 (500 current, 15 closed)
- `finance_daily_revenue` 120 rows, 2018-01-02 .. 2018-04-16
- Finance window: finance rows 31, mart rows 31, **differing rows: 4** (all on
  2018-04-13, mart lower on each).

`make finance-report` prints the detailed report and the CDC gap evidence
(zero payment events on 2018-04-13 10:00–13:59 UTC).

### Reproduce `outputs/batch_2_*` exactly

```bash
uv run python scripts/load_batch.py batch_2 2>&1 | tee outputs/batch_2_load.log
DBT_PROFILES_DIR=. uv run dbt build --no-use-colors 2>&1 | tee outputs/batch_2_dbt_build.log
uv run python scripts/warehouse_summary.py | tee outputs/batch_2_summary.txt
uv run python scripts/finance_diff_analysis.py | tee outputs/finance_diff_analysis.txt
```

## 7. Run tests (and individual tests)

```bash
make test           # dbt test only: 90 tests
make build          # models + snapshot + tests: 100 nodes
```

Run a single test, e.g. the Finance reconciliation test:

```bash
DBT_PROFILES_DIR=. uv run dbt test --no-use-colors \
  --select assert_finance_daily_revenue_matches_finance
```

Other examples:

```bash
DBT_PROFILES_DIR=. uv run dbt test --no-use-colors --select stg_cdc_orders
DBT_PROFILES_DIR=. uv run dbt build --no-use-colors --select orders+
```

## 8. Verify incremental build equals full refresh

```bash
make verify-incremental
```

What the target does (the real warehouse is never rebuilt):

1. Copies the project (excluding `.venv`, `target`, `logs`, `.git`, DB files)
   and the current `jaffle_shop.duckdb` into a temp directory.
2. Runs `dbt build --full-refresh --no-use-colors` in that temp copy.
3. Runs `scripts/compare_incremental_vs_full_refresh.py` between the real
   incremental DB (read-only) and the temp full-refresh DB, comparing row
   counts, column schema (name/type/order) and full contents with `EXCEPT ALL`
   in both directions for `orders`, `payments` and `finance_daily_revenue`.

Expected:

```text
table                    inc_rows full_rows inc_minus_full full_minus_inc schema_match  result
orders                       3055      3055              0              0         True    PASS
payments                     3633      3633              0              0         True    PASS
finance_daily_revenue         120       120              0              0         True    PASS

RESULT: PASS - incremental build equals full refresh
```

To capture the committed evidence files:

```bash
# copy real DB, run full refresh on the copy, log output
repo=$PWD
tmp=$(mktemp -d)
mkdir -p "$tmp/project"
rsync -a --exclude '.venv' --exclude 'target' --exclude 'logs' \
  --exclude '.git' --exclude '*.duckdb*' --exclude '.DS_Store' \
  ./ "$tmp/project/"
cp jaffle_shop.duckdb "$tmp/project/jaffle_shop.duckdb"
(cd "$tmp/project" && DBT_PROFILES_DIR=. \
  "$repo/.venv/bin/dbt" build --full-refresh --no-use-colors) \
  > outputs/full_refresh_dbt_build.log 2>&1
uv run python scripts/compare_incremental_vs_full_refresh.py \
  --incremental-db "$repo/jaffle_shop.duckdb" \
  --full-refresh-db "$tmp/project/jaffle_shop.duckdb" \
  | tee outputs/incremental_vs_full_refresh.txt
rm -rf "$tmp"
```

(`make verify-incremental` is the one-command version and prints the same
comparison; the paths printed will differ because it uses a temp path.)

## 9. Useful single targets

```bash
make run            # dbt run: models + snapshot, no tests
make snapshot       # dbt snapshot: customer history only
make full-refresh   # dbt build --full-refresh on the local DB (rebuilds tables)
```

Warning: `make full-refresh` rebuilds tables in the local `jaffle_shop.duckdb`
and is not needed for the normal batch 1 -> batch 2 workflow. Use
`make verify-incremental` to compare against a full refresh safely in a temp
copy.

## Make target reference

| Target | Runs |
| --- | --- |
| `setup` | `uv sync` |
| `format` | `ruff format scripts`, `ruff check --fix scripts`, `sqlfluff fix models snapshots tests` |
| `lint` / `check` | `ruff format --check scripts`, `ruff check scripts`, `sqlfluff lint models snapshots tests` |
| `load-finance` | `uv run python scripts/load_batch.py finance` |
| `load-batch-1` | `uv run python scripts/load_batch.py batch_1` |
| `load-batch-2` | `uv run python scripts/load_batch.py batch_2` |
| `build` | `DBT_PROFILES_DIR=. uv run dbt build --no-use-colors` |
| `run` | `DBT_PROFILES_DIR=. uv run dbt run --no-use-colors` |
| `test` | `DBT_PROFILES_DIR=. uv run dbt test --no-use-colors` |
| `snapshot` | `DBT_PROFILES_DIR=. uv run dbt snapshot --no-use-colors` |
| `full-refresh` | `DBT_PROFILES_DIR=. uv run dbt build --full-refresh --no-use-colors` |
| `summary` | `uv run python scripts/warehouse_summary.py` |
| `finance-report` | `uv run python scripts/finance_diff_analysis.py` |
| `verify-incremental` | temp-copy full refresh + `compare_incremental_vs_full_refresh.py` |
| `reset` | removes local DuckDB file |
| `clean` | `reset` + removes `target/`, `logs/`, `dbt_packages/`, `dbt_internal_packages/` |
| `help` | lists targets |

## Troubleshooting

- **`Profiles not found` / dbt cannot find `jaffle_shop` profile**: run dbt with
  `DBT_PROFILES_DIR=.` or use `make` targets.
- **`uv: command not found`**: install uv, then run `uv sync`.
- **`missing .venv/bin/dbt` during `make verify-incremental`**: run
  `make setup` first.
- **DuckDB CLI storage version error**: the system DuckDB CLI is older than
  the Python `duckdb 2.0.1` used by the project. Query with
  `uv run python -c "..."` or use `make summary` / `make finance-report`.
- **`Refusing to load batch_2 before batch_1`**: run `make load-batch-1` and
  build on it first.
- **`relations not found` in SQLFluff**: SQLFluff's dbt templater compiles the
  project; make sure you run it through `make lint` / `make format` (it sets
  `DBT_PROFILES_DIR=.`) and that `.venv` is synced.
- **Stale warehouse**: delete `jaffle_shop.duckdb` with `make reset` and start
  again from `make load-finance`.

## Expected outputs checklist

After running the manual end to end (with database started from `make reset`):

- `outputs/batch_1_load.log`, `outputs/batch_1_dbt_build.log` (PASS=100),
  `outputs/batch_1_summary.txt`
- `outputs/batch_2_load.log`, `outputs/batch_2_dbt_build.log` (PASS=100,
  incremental merges 2,378 orders / 1,573 payments, snapshot 15),
  `outputs/batch_2_summary.txt`
- `outputs/finance_diff_analysis.txt` (4 differing rows, all 2018-04-13)
- `outputs/full_refresh_dbt_build.log` (PASS=100 on the temp copy)
- `outputs/incremental_vs_full_refresh.txt` (RESULT: PASS)
