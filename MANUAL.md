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
make build          # dbt build -> PASS=101, WARN=0, ERROR=0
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
uv run python scripts/ops.py summary | tee outputs/batch_1_summary.txt
```

## 3. Load batch 2 and build incrementally

```bash
make load-batch-2   # +5,729 order events, +3,102 payment events, +500 customers
make build          # incremental, not full refresh
make summary
make finance-report
```

Expected batch 2 build: `orders` merge `OK 2378`, `payments` merge
`OK 1573`, snapshot `OK 15`, `PASS=101, WARN=0, ERROR=0`.

Expected after batch 2: `orders` 3,055 (3,042 live, 13 deleted), `payments`
3,633, `customers_snapshot` 515 (500 current, 15 closed), `customer_history`
515, `finance_daily_revenue` 120 rows; Finance window 31 vs 31 rows with
**4 differing rows, all 2018-04-13** (mart lower on each).

Reproduce `outputs/batch_2_*` and Finance analysis:

```bash
uv run python scripts/ops.py load batch_2 2>&1 \
  | tee outputs/batch_2_load.log
DBT_PROFILES_DIR=. uv run dbt build --no-use-colors 2>&1 \
  | tee outputs/batch_2_dbt_build.log
uv run python scripts/ops.py summary | tee outputs/batch_2_summary.txt
uv run python scripts/ops.py finance-report \
  | tee outputs/finance_diff_analysis.txt
```

## 4. Tests and unit tests

```bash
make test           # dbt test only: 89 data tests
make unit-test      # pytest (8) + dbt unit test (1, revenue mart edge cases)
make build          # models + seed + snapshot + 89 tests + unit test = 101 nodes
DBT_PROFILES_DIR=. uv run dbt test --no-use-colors \
  --select assert_finance_daily_revenue
```

DBT data tests include 85 generic tests (including seed and hash not-null)
and 4 singular suites (CDC/current state, customer history, Finance revenue,
PII masking/hash edge cases). `make unit-test` runs loader/CDC-gap pytest
tests and the `finance_daily_revenue` unit test (split methods, multiple
payments, failed/pending, deleted/returned, test/unknown customer, negative
and zero adjustments).

### CDC gap monitoring, backfill and expiring exceptions

Known gaps live in `seeds/known_cdc_gaps.csv` (`stream`, `gap_start_utc`,
`gap_end_utc`, `affected_finance_date`, `expires_on`, `reason`).
`make cdc-health` detects zero-event hours on active days and matches them:

```bash
make cdc-health     # 4 known gap hours on 2018-04-13 10:00-13:00, KNOWN_ACTIVE
uv run python scripts/ops.py cdc-health --as-of 2028-01-01   # KNOWN_EXPIRED, exit 1
```

The Finance reconciliation test tolerates under-counts only while an
exception is unexpired, covers the difference date, and the gap window still
has zero payment events. Expiry is testable with
`--vars '{"reconciliation_as_of": "2028-01-01"}'` (test fails with 4 rows).
Backfilling any event in the gap window lifts the tolerance immediately;
complete the backfill so Finance matches:

```bash
make backfill TABLE=cdc_payments FILE=path/to/missing_events.csv BATCH=backfill_20180413
make build          # incremental build picks up the backfill events by lsn/loaded_at
make cdc-health     # gap hours disappear once every hour is covered
```

### PII hashing and roles

- `PII_HASH_SALT` (env var) keys `email_hash` and `phone_hash` in
  `customer_history`; default is `local-dev-only-salt` for local/unit tests.
  Set a real secret in production: `export PII_HASH_SALT='...'`.
- Restricted models carry `pii` tags / `meta.pii=true` (`stg_customers`,
  `int_customers_current`, `customers_snapshot`); `customer_history` is tagged
  `pii_masked`. Role matrix and grant examples: [`docs/PII_ROLES.md`](docs/PII_ROLES.md).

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
uv run python scripts/ops.py compare \
  --incremental-db "$repo/jaffle_shop.duckdb" \
  --full-refresh-db "$tmp/project/jaffle_shop.duckdb" \
  | tee outputs/incremental_vs_full_refresh.txt
rm -rf "$tmp"
```

## 6. Query, validate and verify data

### Query helpers (read-only)

The query helper opens `jaffle_shop.duckdb` in read-only mode:

```bash
make tables                                          # list schemas/tables/views
make preview TABLE=main.orders N=20                  # preview rows
make preview TABLE=snapshots.customers_snapshot N=5
make query Q="SELECT * FROM main.finance_daily_revenue LIMIT 10"
make query Q="DESCRIBE main.orders"
```

Equivalent direct command: `uv run python scripts/ops.py query "SELECT ..."`.
Use `--table`/`--limit`/`--tables` for the preview/list forms, and `--db path`
to point at another DuckDB file.

### Validation queries (expected after batch 2)

```bash
# Current-state counts: orders 3055 / 13 deleted; payments 3633
make query Q="SELECT (SELECT COUNT(*) FROM main.orders) AS orders, (SELECT COUNT(*) FILTER (WHERE is_deleted) FROM main.orders) AS deleted, (SELECT COUNT(*) FROM main.payments) AS payments"

# Snapshot history: 515 versions / 500 current / 15 closed
make query Q="SELECT COUNT(*) AS versions, COUNT(*) FILTER (WHERE dbt_valid_to IS NULL) AS current_versions, COUNT(*) FILTER (WHERE dbt_valid_to IS NOT NULL) AS closed FROM snapshots.customers_snapshot"

# Masked customer mart: email/phone/name never raw PII
make preview TABLE=main.customer_history N=5

# Dedupe check: 0 duplicate event_ids in each staging model
make query Q="SELECT 'orders' AS source, COUNT(*) AS duplicate_events FROM (SELECT event_id FROM main.stg_cdc_orders GROUP BY 1 HAVING COUNT(*) > 1) UNION ALL SELECT 'payments', COUNT(*) FROM (SELECT event_id FROM main.stg_cdc_payments GROUP BY 1 HAVING COUNT(*) > 1)"

# Finance reconciliation detail: 4 differing rows on 2018-04-13
make query Q="SELECT order_date, payment_method, order_count, amount FROM main.finance_daily_revenue WHERE order_date = DATE '2018-04-13' ORDER BY payment_method"
make summary
make finance-report
```

`make summary` should show Finance 31 / mart 31 rows, differing rows 4 (all
2018-04-13, mart lower); after batch 1 only it shows 31 differences, which is
expected because the full reference period has not landed.

### One-command validation and verification

```bash
make lint               # ruff + SQLFluff clean
make build              # models + seed + snapshot + 89 tests + 1 unit -> PASS=101
make test               # default dbt test (data + unit) -> PASS=90
make unit-test          # pytest 8 + dbt unit test 1 -> PASS
make summary            # row counts + Finance reconciliation summary
make cdc-health         # known/unknown/expired CDC gaps (exit 1 on alert)
make verify-incremental # incremental DB vs full refresh in a temp copy -> PASS
make validate           # lint + build + unit-test + verify-incremental
```

`make build` runs 85 generic schema/seed/hash tests and 4 singular assertion
suites (CDC/current state, customer history, Finance revenue, PII masking
edge cases); failures return rows with `check_name`/`record_key`. To verify
incremental correctness end to end, run `make validate` after loading both
batches.

Useful validation queries:

```bash
# 4 rows on 2018-04-13, mart lower than Finance
make query Q="SELECT order_date, payment_method, order_count, amount FROM main.finance_daily_revenue WHERE order_date = DATE '2018-04-13' ORDER BY payment_method"
# Mask unchanged, hash distinguishes customer 97's two email versions
make query Q="SELECT customer_id, email_masked, LEFT(email_hash, 8) AS email_hash8, valid_from FROM main.customer_history WHERE customer_id = 97 ORDER BY valid_from"
```

## 7. One-command end-to-end (`make all`)

```bash
make all
```

Runs the full workflow sequentially from a clean local warehouse and stops on
the first failure:

1. `clean` (warehouse, `target/`, logs, dbt packages, caches)
2. `setup` (`uv sync`) and `lint` (ruff + SQLFluff)
3. `seed` (loads `known_cdc_gaps`; `build` also reseeds)
4. `load-finance`, `load-batch-1`
5. `build` (models + seed + snapshot + 89 data tests + 1 unit test)
6. `summary`
7. `tables`, `preview TABLE=main.orders N=5`, sample `query`
8. `load-batch-2`
9. `build` (incremental) and `test` (data + unit tests)
10. `summary`, `finance-report`, `cdc-health`
11. `unit-test` (8 pytest + 1 dbt unit test)
12. `verify-incremental` (full refresh on a temp copy, then row/schema diff)

Verified result: **`==> ALL STEPS PASSED`** (builds `PASS=101`, test
`PASS=90`, pytest `8 passed`, incremental comparison `PASS`).

Coverage notes:
- `backfill` mutates the real raw table, so it is tested in temp databases by
  `unit-test`, not run by `all`.
- `full-refresh` is run on a temp copy by `verify-incremental`; direct
  `make full-refresh` is intentionally excluded (it rebuilds the local DB).
- `make run` / `make snapshot` are covered inside `build`; `format` is
  excluded from `all` because it rewrites files (`lint` only checks).
- `make all` rebuilds the local `jaffle_shop.duckdb` but does not overwrite
  committed `outputs/` evidence; use the `tee` snippets in this manual if you
  need to regenerate those files.

## Make targets

Run `make help` for the list. Key targets: `all`, `setup`, `seed`, `format`,
`lint` (`check`), `load-finance`, `load-batch-1`, `load-batch-2`, `backfill`,
`cdc-health`, `build`, `run`, `test`, `unit-test`, `snapshot`, `summary`,
`finance-report`, `tables`, `query`, `preview`, `verify-incremental`,
`validate`, `full-refresh` (rebuilds local DB), `reset`, `clean`.

## Troubleshooting

- **Profile not found**: use `make`, or prefix dbt with `DBT_PROFILES_DIR=.`.
- **`uv: command not found` / missing `.venv/bin/dbt`**: install uv, run
  `make setup`.
- **`Refusing to load batch_2 before batch_1`**: run `make load-batch-1` and
  build on it first.
- **DuckDB CLI storage error (version 999 vs 64–68)**: the system CLI/DBX is
  older than the project's Python DuckDB 2.0.1. Use `make tables`,
  `make preview`, `make query`, or `brew upgrade duckdb` for the CLI.
- **Stale/broken warehouse**: `make reset` and rerun from step 2.
