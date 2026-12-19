# Manual: Setup and Run From Start to End

Design details are in [`EXPLANATION.md`](EXPLANATION.md); overview is in
[`README.md`](README.md).

## Prerequisites

`git`, `make`, `rsync` and [`uv`](https://docs.astral.sh/uv/). `uv sync`
installs Python >= 3.12 and all pinned dependencies into `.venv/` (uv 0.6.10
tested; dbt-core 1.12.8, dbt-duckdb 1.12.0, duckdb 2.0.1, ruff 0.17.8,
sqlfluff 4.6.1). Always call dbt via `uv run` or `make`: a `dbt` binary on
PATH may be a different install, and older DuckDB CLIs cannot read the
Python DuckDB 2.0.1 file format.

## 1. Setup

```bash
git clone https://github.com/phamhoangtuan/99tech-take-home-test.git
cd 99tech-take-home-test
make setup                          # uv sync
uv run dbt --version                # Core 1.12.8, duckdb 1.12.0
make lint                           # ruff + sqlfluff checks (clean)
make format                         # apply ruff/sqlfluff fixes (optional)
```

`profiles.yml` is at the repository root, so dbt needs `DBT_PROFILES_DIR=.`;
all Make targets set this for you.

## 2. Clean start and batch 1

```bash
make reset          # delete jaffle_shop.duckdb
make load-finance   # raw.finance_daily_revenue: 31 rows
make load-batch-1   # raw: 3,861 order events, 3,948 payment events, 500 customers
make build          # dbt build -> PASS=100, WARN=0, ERROR=0
make summary
```

Expected after batch 1: `orders` 1,774 (1,765 live, 9 deleted), `payments`
2,073, `customers_snapshot` 500, `customer_history` 500,
`finance_daily_revenue` 105 rows. `summary` shows 31 differences vs Finance:
expected, because batch 2 (Apr 14–16, later returns, late events) has not
landed. The Finance reconciliation test only activates once the full
10–16 Apr window is loaded.

Reproduce `outputs/batch_1_*`:

```bash
make reset
{ echo '=== load finance reference ==='; make load-finance; echo;
  echo '=== load batch_1 ==='; make load-batch-1; } 2>&1 \
  | tee outputs/batch_1_load.log
DBT_PROFILES_DIR=. uv run dbt build --no-use-colors 2>&1 \
  | tee outputs/batch_1_dbt_build.log
uv run python scripts/warehouse_summary.py | tee outputs/batch_1_summary.txt
```

## 3. Load batch 2 and build incrementally

```bash
make load-batch-2   # +5,729 order events, +3,102 payment events, +500 customers
make build          # incremental, not full refresh
make summary
make finance-report
```

Expected batch 2 build: `orders` merge `OK 2378`, `payments` merge
`OK 1573`, snapshot `OK 15`, `PASS=100, WARN=0, ERROR=0`.

Expected after batch 2: `orders` 3,055 (3,042 live, 13 deleted), `payments`
3,633, `customers_snapshot` 515 (500 current, 15 closed), `customer_history`
515, `finance_daily_revenue` 120 rows; Finance window 31 vs 31 rows with
**4 differing rows, all 2018-04-13** (mart lower on each).

Reproduce `outputs/batch_2_*` and Finance analysis:

```bash
uv run python scripts/load_batch.py batch_2 2>&1 \
  | tee outputs/batch_2_load.log
DBT_PROFILES_DIR=. uv run dbt build --no-use-colors 2>&1 \
  | tee outputs/batch_2_dbt_build.log
uv run python scripts/warehouse_summary.py | tee outputs/batch_2_summary.txt
uv run python scripts/finance_diff_analysis.py \
  | tee outputs/finance_diff_analysis.txt
```

## 4. Tests

```bash
make test           # dbt test only: 90 tests
make build          # models + snapshot + 90 tests = 100 nodes
DBT_PROFILES_DIR=. uv run dbt test --no-use-colors \
  --select assert_finance_daily_revenue_matches_finance
```

## 5. Verify incremental equals full refresh

```bash
make verify-incremental
```

Expected:

```text
table                    inc_rows full_rows inc_minus_full full_minus_inc schema_match  result
orders                       3055      3055              0              0         True    PASS
payments                     3633      3633              0              0         True    PASS
finance_daily_revenue         120       120              0              0         True    PASS

RESULT: PASS - incremental build equals full refresh
```

The target copies the project and current DB to a temp directory, runs
`dbt build --full-refresh` there, and compares the real incremental DB
(read-only) with the temp copy: row counts, schema (name/type/order) and
`EXCEPT ALL` both ways. The real DB is never rebuilt.

Reproduce `outputs/full_refresh_dbt_build.log` and
`outputs/incremental_vs_full_refresh.txt`:

```bash
repo=$PWD; tmp=$(mktemp -d); mkdir -p "$tmp/project"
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

## Make targets

Run `make help` for the list. Key targets: `setup`, `format`, `lint`
(`check`), `load-finance`, `load-batch-1`, `load-batch-2`, `build`, `run`,
`test`, `snapshot`, `summary`, `finance-report`, `verify-incremental`,
`full-refresh` (rebuilds local DB), `reset`, `clean`.

## Troubleshooting

- **Profile not found**: use `make`, or prefix dbt with `DBT_PROFILES_DIR=.`.
- **`uv: command not found` / missing `.venv/bin/dbt`**: install uv, run
  `make setup`.
- **`Refusing to load batch_2 before batch_1`**: run `make load-batch-1` and
  build on it first.
- **DuckDB CLI storage error**: use `uv run python ...` or `make summary`.
- **Stale/broken warehouse**: `make reset` and rerun from step 2.
