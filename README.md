# Jaffle Shop dbt Take-Home

Repository: [`phamhoangtuan/99tech-take-home-test`](https://github.com/phamhoangtuan/99tech-take-home-test)

A dbt + DuckDB project that turns raw CDC events (`orders`, `payments`) and
daily customer exports into incremental current-state models, SCD2 customer
history with masked PII, and a daily revenue mart reconciled against Finance.

## Documentation

- [`MANUAL.md`](MANUAL.md) — step-by-step setup and run from start to end
  (Make targets, expected results, reproducing every file in `outputs/`).
- [`EXPLANATION.md`](EXPLANATION.md) — design decisions, data quirks,
  incremental failure modes, Finance difference analysis, tests and a code
  walkthrough (this is the full take-home write-up).
- [`REQUIREMENTS.md`](REQUIREMENTS.md) — the original brief.

## Quick start

```bash
make all                 # clean -> setup/lint/seed -> batch 1 -> batch 2 -> all checks
```

Or step by step:

```bash
uv sync                  # or: make setup
make load-finance
make load-batch-1
make build               # PASS=101 (models, seed, snapshot, 89 tests, unit test)
make summary
make load-batch-2        # only after building on batch 1
make build               # incremental build -> PASS=101
make summary
make finance-report
make cdc-health          # known CDC gaps vs expiring exceptions
make unit-test           # pytest + dbt unit test
make verify-incremental  # incremental DB vs full refresh -> PASS
```

`make help` lists every target; `make lint` / `make format` run ruff and
sqlfluff.

## Results at a glance

- Incremental `orders` (3,055 rows: 3,042 live, 13 deleted) and `payments`
  (3,633 rows) equal a full refresh on all data: 0 differences both ways
  (`outputs/incremental_vs_full_refresh.txt`).
- Customer history: 515 SCD2 versions after batch 2 (500 current + 15 closed),
  exposed masked + keyed-hashed (`email_hash`, `phone_hash`) in
  `customer_history` (`outputs/batch_2_summary.txt`). Salt via
  `PII_HASH_SALT`; access roles in `docs/PII_ROLES.md`.
- Finance reconciliation (orders created 10–16 Apr 2018): 27 of 31 rows match
  exactly. The 4 differences are all on 2018-04-13 and the mart is lower
  (68 fewer order-method counts, $1,759.00 less) because payments CDC has zero
  events for 2018-04-13 10:00–13:59 UTC. Tolerance comes from the expiring
  `seeds/known_cdc_gaps.csv` exception, not hard-coded test logic
  (`outputs/finance_diff_analysis.txt`).

## Deliverables

- dbt project: `models/`, `macros/`, `snapshots/`, `tests/`
- loader, summary, analysis and comparison scripts: `scripts/`
- commands: `Makefile`
- build evidence after batch 1 and batch 2: `outputs/batch_1_*`,
  `outputs/batch_2_*`, `outputs/incremental_vs_full_refresh.txt`,
  `outputs/full_refresh_dbt_build.log`
- how to run: [`MANUAL.md`](MANUAL.md)
- write-up, assumptions and walkthrough: [`EXPLANATION.md`](EXPLANATION.md)
