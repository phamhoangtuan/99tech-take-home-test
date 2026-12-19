# Jaffle Shop dbt Take-Home

A dbt project on DuckDB that turns raw Debezium CDC events (`orders`,
`payments`) and daily customer exports into trusted, tested models for
Finance, including incremental current-state tables, customer change history,
masked PII, and a daily revenue mart reconciled against Finance's numbers.

## Documentation map

| Document | What it is for |
| --- | --- |
| [`manual.md`](manual.md) | Step-by-step instructions to install, load, build, test, verify and reproduce every output from start to end. |
| [`explanation.md`](explanation.md) | Detailed design decisions, data quirks, failure modes, and a file-by-file code walkthrough. |
| [`REQUIREMENTS.md`](REQUIREMENTS.md) | The original brief. |
| `outputs/` | Committed evidence: load logs, `dbt build` logs, warehouse summaries, Finance analysis, incremental-vs-full-refresh comparison. |

## Quick start

```bash
uv sync                       # or: make setup
make load-finance             # Finance reference revenue CSV
make load-batch-1             # CDC + customer export for batch 1
make build                    # dbt build: models, snapshot, 90 tests
make summary                  # row counts + Finance comparison
make load-batch-2             # append batch 2 (only after batch 1 build)
make build                    # incremental build + snapshot + tests
make summary
make finance-report           # detailed Finance difference analysis
make verify-incremental       # incremental DB vs full refresh in a temp copy
```

`profiles.yml` lives at the repository root, so commands run dbt with
`DBT_PROFILES_DIR=.`. The Makefile handles this for you. See
[`manual.md`](manual.md) for the full walkthrough and all Make targets.

## Repository layout

```text
.
├── data/                              # raw CSVs (batch_1, batch_2, finance reference)
├── models/
│   ├── staging/                       # views: typed, deduplicated events/exports
│   │   ├── sources.yml                # raw source table + column docs
│   │   ├── schema.yml                 # staging docs + schema tests
│   │   ├── stg_cdc_orders.sql
│   │   ├── stg_cdc_payments.sql
│   │   ├── stg_customers.sql
│   │   └── stg_finance_daily_revenue.sql
│   ├── intermediate/
│   │   ├── int_customers_current.sql  # current customer per latest export
│   │   └── schema.yml
│   └── marts/
│       ├── orders.sql                 # incremental current-state orders
│       ├── payments.sql               # incremental current-state payments
│       ├── finance_daily_revenue.sql  # Finance daily revenue mart
│       ├── customer_history.sql       # masked SCD2 customer details
│       └── schema.yml
├── snapshots/
│   ├── customers_snapshot.sql         # SCD2 history from daily exports
│   └── schema.yml
├── macros/
│   ├── cdc_current_state.sql          # shared incremental CDC query
│   ├── utc_timestamp.sql              # UTC-naive timestamp parsing
│   └── mask_pii.sql                   # name/email/phone masking
├── tests/                             # 13 singular data tests
├── scripts/
│   ├── load_batch.py                  # idempotent raw CSV loader
│   ├── warehouse_summary.py           # row counts + Finance diff summary
│   ├── finance_diff_analysis.py       # detailed Finance gap analysis
│   └── compare_incremental_vs_full_refresh.py
├── outputs/                           # committed build + verification evidence
├── Makefile                           # convenience commands
├── dbt_project.yml
├── profiles.yml                       # DuckDB local file warehouse
├── pyproject.toml / uv.lock           # uv project + ruff/sqlfluff config
├── .sqlfluff                          # SQLFluff (dbt templater, DuckDB)
└── README.md / manual.md / explanation.md
```

## Results

### Build evidence

| Stage | Command | Result | Evidence |
| --- | --- | --- | --- |
| Batch 1 only | `make build` | **PASS=100, WARN=0, ERROR=0** | `outputs/batch_1_dbt_build.log`, `outputs/batch_1_load.log`, `outputs/batch_1_summary.txt` |
| Batch 2 incremental | `make load-batch-2 && make build` | **PASS=100, WARN=0, ERROR=0**; orders merged 2,378 rows, payments 1,573 rows, snapshot OK 15 | `outputs/batch_2_dbt_build.log`, `outputs/batch_2_load.log`, `outputs/batch_2_summary.txt` |
| Incremental = full refresh | `make verify-incremental` | **PASS**, 0 row differences both ways, identical schemas for `orders`, `payments`, `finance_daily_revenue` | `outputs/incremental_vs_full_refresh.txt`, `outputs/full_refresh_dbt_build.log` |
| Finance analysis | `make finance-report` | 27/31 rows match; 4 differences all on 2018-04-13 | `outputs/finance_diff_analysis.txt` |

### Warehouse after batch 2

| Model | Rows | Notes |
| --- | ---: | --- |
| `raw.cdc_orders` | 9,590 | batch_1 3,861 + batch_2 5,729 (unmodified events) |
| `raw.cdc_payments` | 7,050 | batch_1 3,948 + batch_2 3,102 |
| `raw.customer_exports` | 1,000 | 500 per daily export |
| `stg_cdc_orders` | 9,348 | one row per distinct `event_id` |
| `stg_cdc_payments` | 6,927 | one row per distinct `event_id` |
| `stg_customers` | 1,000 | customer x export |
| `int_customers_current` | 500 | latest export snapshot |
| `orders` | 3,055 | 3,042 live, 13 deleted (`is_deleted = true`) |
| `payments` | 3,633 | 0 deleted; `gateway` populated from batch 2 events |
| `customers_snapshot` | 515 | 500 current + 15 closed versions |
| `customer_history` | 515 | masked SCD2 mart |
| `finance_daily_revenue` | 120 | 2018-01-02 .. 2018-04-16; 31 rows in the Finance window |

---

## Write-up

### 1. How I structured the project, and why

I used a layered dbt project so each concern lives in one place:

- **Raw** (`raw.*` in DuckDB, loaded by `scripts/load_batch.py`): every source
  column lands as `VARCHAR` exactly as received, tagged with `_batch` and
  `_loaded_at`. CDC events and customer exports are appended per batch, never
  overwritten; re-running a batch replaces only that batch's rows. Customer
  exports are retained per batch so history is not lost when a full export
  replaces the previous one. The Finance CSV is loaded to `raw` as a reference
  only and is never joined into the revenue mart.
- **Staging** (`models/staging/`, views): one row per `event_id`, typed
  columns, UTC-naive timestamps, `amount` renamed to `amount_cents`, dedupe by
  `event_id`, customers kept per export, Finance reference typed. PII still
  exists here, documented as restricted.
- **Intermediate** (`models/intermediate/`): `int_customers_current` selects
  one row per customer from the **latest landed export** only, which feeds the
  snapshot and makes disappearing customers detectable.
- **Marts** (`models/marts/`): business-facing models with stable grains:
  - `orders` and `payments`: incremental current state, one row per `id`
  - `finance_daily_revenue`: daily revenue at `order_date x payment_method`
  - `customer_history`: masked SCD2 customer details for general use
- **Snapshot** (`snapshots/customers_snapshot.sql`): the raw-PII SCD2 history
  maintained by dbt snapshot from the daily exports.
- **Macros** (`macros/`): shared CDC current-state logic, UTC timestamp
  parsing, and PII masking, so each rule exists once.
- **Tests** (`tests/` + YAML schema tests): schema tests, content invariants,
  snapshot history invariants, history-vs-incremental consistency, and the
  Finance reconciliation test.
- **Scripts / Makefile / outputs**: loading, summaries, reconciliation
  analysis, incremental-vs-full-refresh comparison, and committed evidence.

Why: the layered split makes the tricky raw data rules (duplicates, late
events, deletes, schema drift, full-replace exports, timezones) explicit and
testable in staging/intermediate, keeps current-state logic in one macro, and
lets marts read like business definitions. The finance mart is a pure
aggregate over trusted current-state models.

### 2. Incremental approach, and what could break it

**Current-state models (`orders`, `payments`)**

- Configured with `materialized='incremental'`, `unique_key='id'`,
  `incremental_strategy='merge'`, `on_schema_change='append_new_columns'`.
- One row per `id`; the latest state is the event with the **highest `lsn`**
  for that id, never "last ingested" or "highest offset".
- Incrementally, `new_events` only reads rows whose `_loaded_at` is newer than
  `max(last_loaded_at)` in the target. For the affected ids, the existing
  target row is unioned in as one more candidate event at its `last_lsn`.
  `ARG_MAX(...) FILTER (WHERE op <> 'd')` picks business attributes from the
  latest non-delete event, while `ARG_MAX(op, lsn)` / `MAX(lsn)` decide
  deletion and the winning event. This makes late-arriving events with a lower
  `lsn` harmless: they can never overwrite a newer state already in the table.
- Deletes (`op = 'd'`) are kept as rows with `is_deleted = true` and carried
  forward attributes, so consumers can exclude them (and the model stays one
  row per id ever seen).
- `last_loaded_at` is `max(_loaded_at)` across all events seen for the id,
  including late events that lost the `lsn` comparison, so the watermark
  advances past every loaded batch.
- Schema drift: `gateway` is exposed from batch 1 in staging as nullable
  (`NULL` for batch 1 events) so the payments model has a stable schema from
  the first build; batch 2 simply fills it in. `on_schema_change` guards any
  future source column.
- The same algorithm is written once in `macros/cdc_current_state.sql`; both
  marts are config + one macro call.

**Customer history**

- `int_customers_current` = customers present in the most recently landed
  export (by `_loaded_at`).
- `snapshots/customers_snapshot.sql` uses dbt snapshot with
  `strategy='timestamp'`, `updated_at='updated_at'`, `unique_key='id'`,
  `hard_deletes='invalidate'`. A new version is created when `updated_at` is
  newer than the current version's `dbt_valid_from`; previous versions are
  closed via `dbt_valid_to`; customers missing from a new export are
  invalidated. After batch 2: 515 rows = 500 current + 15 closed (the 15
  customers whose email changed).

**What could break the incremental approach**

- **Load watermark ordering**: `_loaded_at` is wall-clock load time and
  assumes batches are loaded in order. Loading an older batch after a newer one
  will reprocess it (correct by `lsn`) but `int_customers_current` would treat
  the later-loaded older export as the latest export.
- **Late events after a delete**: if a new event with an older `lsn` arrives
  for an id already marked deleted in the target, `is_deleted` stays true but
  carried-forward attributes are recomputed from the union and can be
  overwritten by the late event. Not present in this data, but a reason to add
  a rule or reprocess window.
- **Duplicate / non-unique `lsn`**: ties are resolved arbitrarily by
  `ARG_MAX`; `lsn` is assumed unique per change (true in this data).
- **Conflicting duplicate `event_id`**: dedupe keeps the first-loaded version
  and assumes redelivered events have the same payload.
- **Source CDC gaps or lost events** (the Apr 13 case): no model can recover
  data that never arrived; they cause reconciliation differences and need a
  backfill from the source.
- **Mutation of past events**: append-only event history is assumed; if
  historical events are rewritten, the incremental target won't see it.
- **Schema drift that is not additive** (renamed/dropped/type-changed columns):
  `append_new_columns` only handles new columns; staging casts would break or
  silently null on incompatible values.
- **Customer snapshot reliability**: timestamp strategy assumes `updated_at`
  is present, monotonic, and bumped on every meaningful change; backdated
  updates or updates without `updated_at` changes are missed. Snapshot history
  also depends on running `dbt snapshot` after each export; a full rebuild of
  the snapshot from a single latest export would lose history.
- **Clock/timezone assumptions**: all timestamps are UTC; staging removes
  session-timezone dependence by storing UTC-naive `TIMESTAMP`. Session-level
  casts of raw timestamps without that normalisation would shift dates.
- **dbt merge requirement**: the source query must emit one row per
  `unique_key` (it does via `GROUP BY id`).

### 3. Every difference between my numbers and Finance's, and the most likely cause

Full detail is in `outputs/finance_diff_analysis.txt` (run
`make finance-report`). Window: orders created 2018-04-10..2018-04-16.

**Totals:** Finance 31 rows, 3,108 order-method counts, 95,315.00. Mart 31
rows, 3,040 counts, 93,556.00. Difference: **-68 counts, -1,759.00**.

**All 4 differing rows are on 2018-04-13 and the mart is lower on every one:**

| order_date | payment_method | Finance orders | Mart orders | Δ orders | Finance amount | Mart amount | Δ amount |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2018-04-13 | bank_transfer | 52 | 42 | -10 | 1,592.00 | 1,461.00 | -131.00 |
| 2018-04-13 | coupon | 57 | 48 | -9 | 944.00 | 805.00 | -139.00 |
| 2018-04-13 | credit_card | 279 | 240 | -39 | 9,086.00 | 7,862.00 | -1,224.00 |
| 2018-04-13 | gift_card | 40 | 30 | -10 | 1,324.00 | 1,059.00 | -265.00 |

Every other row (27 of 31) matches exactly.

**Most likely cause: a 4-hour gap in the payments CDC stream.**

- `payments` CDC has **zero events (inserts and updates) for 2018-04-13
  10:00–13:59 UTC**. Those are the only zero-event hours in the 10–16 Apr
  window; normal hours have roughly 30–60 events.
- Last event before the gap: `P0003345` (update) at `09:59:15 UTC`; first
  after: `P0003297` (insert) at `14:00:15 UTC`.
- The `orders` stream kept flowing normally through the window (38–61 events
  per hour), so orders created then exist in the mart while their payments do
  not.
- 68 orders were created in the gap window; 60 are eligible after excluding 1
  deleted, 7 returned and 0 test customers. 59 of those 60 have no captured
  payment at all (the 60th, order 1465, was created 13:58 and its payment was
  created at 14:00:15, after the gap). Missing payments across split payment
  methods explain the 68 missing order-method counts.
- Finance's pull from the application database includes those missing
  successful payments, so Finance is higher on Apr 13.

I did **not** patch the mart to force a match; the reconciliation test in
`tests/assert_finance_daily_revenue_matches_finance.sql` fails on any
difference outside Apr 13 and on any over-count on Apr 13, and documents the
under-count tolerance with a comment. The production fix is to backfill the
missing Apr 13 10:00–13:59 UTC payment events from the source / Debezium
offsets and rerun.

### 4. What I would add next with more time

- **CDC monitoring and backfill automation**: hourly event-volume checks
  (alert when a stream has zero events in an hour), source freshness, and a
  documented replay/backfill path for gaps like Apr 13.
- **CI and pre-commit**: run `make lint`, `make build` on both batches, and
  `make verify-incremental` in GitHub Actions; fail PRs on the Finance test.
- **dbt packages / contracts**: `dbt_utils` / `dbt_expectations` for
  combination uniqueness and freshness tests, enforced model contracts, unit
  tests for macros (`utc_timestamp`, `mask_pii`), exposures for Finance.
- **PII hardening**: warehouse-level roles/grants, column masking policies,
  keyed salted hashing (salt from a secret manager, not committed) so masked
  emails still distinguish changes, and dropping name columns from
  Finance-facing models.
- **Incremental edge cases**: handle late events after delete deterministically,
  add a reprocessing/lookback window or micro-batch strategy, store a source
  ingestion control table (batch ids, export dates) instead of relying on load
  timestamps, and explicitly model deleted-then-recreated ids.
- **Customer history**: custom SCD2 model or snapshot replay from retained
  exports so history can be rebuilt from raw without rerunning each export in
  order; check strategy or hash comparison where `updated_at` is unreliable.
- **Data quality**: document and test anomalies such as negative adjustment
  payment 2186, zero-amount payments, and unknown customer ids 900–902 (e.g.
  a placeholder `dim_customers` row) instead of allowing them by id list.
- **Alerting on reconciliation drift**: daily comparison against Finance with
  expected-exception table that expires when the Apr 13 gap is backfilled.
- **Orchestration**: Airflow/Dagster/dbt Cloud schedule with batch load order
  guard, slotted runs, and artifact retention.

---

## Assumptions

- All timestamps in the source are UTC; date bucketing is done in UTC.
- `event_id` uniquely identifies a CDC event; duplicate deliveries have
  identical payloads.
- Order/payment current state is the event with the highest `lsn` per id;
  `lsn` is unique per change.
- Deleted orders are represented as `is_deleted = true` with last known
  attributes and excluded from revenue.
- Orders `user_id` 900, 901, 902 have no customer record; they are treated as
  non-test and kept in revenue (matches Finance). `user_id` 902 belongs to
  order 2200 which only lands in batch 2.
- Customers missing from the latest export are treated as deleted/invalidated.
- Daily customer exports are loaded in chronological order.
- `gateway` being NULL for batch 1 rows is expected (column added in batch 2).
- Negative payment 2186 (-3,900 cents) and zero-amount payments are valid
  source rows and included as Finance does.
- Finance's CSV is the source of truth for the 10–16 Apr window; the Apr 13
  differences are caused by the missing payments CDC window, not by mart logic.

## PII handling in one paragraph

Raw name, email and phone exist only in the restricted layers (`raw`,
staging, `int_customers_current`, `snapshots.customers_snapshot`). The
downstream `customer_history` mart masks them via `macros/mask_pii.sql`
(`M***`, `P***`, `m***@mail.example`, `+61****445`), keeps the SCD2 validity
history, and has a test asserting no masked value equals its raw counterpart.
See [`explanation.md`](explanation.md#pii-handling) for trade-offs.
