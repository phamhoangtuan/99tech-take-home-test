# Explanation: Design Decisions and Code Walkthrough

How to run is in [`MANUAL.md`](MANUAL.md); overview is in [`README.md`](README.md).

## 1. Data quirks and how they are handled

| Quirk (observed in the data) | Handling |
| --- | --- |
| Duplicate CDC events: orders batch 1 3,861 rows / 3,791 event_ids, 60 event_ids repeated in batch 2; payments 3,948/3,891 and 3,102/3,036. Same payload each time. | Deduplicate by `event_id` in staging (`QUALIFY row_number() ... = 1`, ordered by `_loaded_at`, `kafka_offset`). |
| Late / out-of-order events: batch 2 holds `lsn`s older than batch 1's max; 17 orders have a batch-2 event older than their batch-1 state (e.g. order 1094: `c` 50087484 in batch 2, `u` 50087543 in batch 1, `u` 50087556 in batch 2). | Current state is chosen by highest `lsn` per `id`, never ingestion time/offset. Incremental runs union the existing target row into the `lsn` comparison. |
| Deletes have only `id` populated; 13 orders end in `op='d'` (9 batch 1, 4 batch 2). | Soft delete: `is_deleted = true`, business columns carried forward from latest non-delete event; revenue excludes them. |
| Schema drift: `payments.gateway` exists only in batch 2 (`stripe`, `adyen`). | Raw loader NULL-fills missing optional columns; staging exposes nullable `gateway`; marts have it from build 1 and `on_schema_change='append_new_columns'` guards future columns. |
| Customers are full daily exports; 500 rows each, 15 changed (email + `updated_at`), 7 test accounts. | Every export kept in `raw.customer_exports` (`_batch`); `int_customers_current` picks the latest export; dbt snapshot records SCD2 history (batch 2 adds 15 versions). |
| Unknown customers: orders 400/1300/2200 reference users 900/901/902 absent from export. | LEFT JOIN + `COALESCE(is_test,false)=false` keeps them (matches Finance); test pins these ids. |
| Cross-stream arrival: 3 batch-1 payments belong to orders 1589/1688 that only land in batch 2. | Payments→orders referential test activates only once the full Apr 10–16 period has landed. |
| Multiple payments/methods per order: 418 orders have >1 successful payment; 414 use >1 method. | `order_count = COUNT(DISTINCT order_id)` per method; `amount = SUM(amount_cents)/100`. |
| `amount` is in cents; 3 zero-amount payments; payment 2186 = **-3900 cents** (`pending→success`). | Renamed `amount_cents`; divide by 100 only in the mart; negative/zero kept because Finance includes them. |
| Payments CDC gap: zero events (inserts and updates) on **2018-04-13 10:00–13:59 UTC**; last before `P0003345` 09:59:15, first after `P0003297` 14:00:15. Orders stream is normal. | Detected by `scripts/cdc_gap_monitor.py`; tolerance is the expiring `seeds/known_cdc_gaps.csv` row, lifted on expiry or once backfilled (`make backfill`). |
| Timezone trap: session TZ here is `Asia/Ho_Chi_Minh`; `TIMESTAMPTZ::DATE` shifts `23:56 UTC` to next day. | `utc_timestamp` macro stores UTC-naive `TIMESTAMP`; all date logic is UTC. |

## 2. Structure and why

`raw` (VARCHAR as-landed) → `staging` (views, typed/deduped/UTC) →
`intermediate` (latest customer export) → `marts` + `snapshots` → `tests`.

- **Raw** (`scripts/load_batch.py`): append-only per batch, tagged
  `_batch`/`_loaded_at`; re-running a batch deletes and reinserts only that
  batch in a transaction; refuses `batch_2` before `batch_1`; validates CSV
  headers; NULL-fills optional drift columns; keeps customer exports separate;
  Finance CSV is loaded to raw as reference only and never joined into marts.
  `backfill` appends missing events as a labelled batch (same idempotent
  transaction); the next incremental build merges them by `lsn`/`_loaded_at`.
- **Staging**: `stg_cdc_orders`, `stg_cdc_payments` (typed, deduped events),
  `stg_customers` (customer x export), `stg_finance_daily_revenue` (control).
- **Intermediate**: `int_customers_current` = customers present in the latest
  export only; missing customers disappear so snapshot invalidation works.
- **Marts**: `orders`/`payments` incremental current state;
  `finance_daily_revenue`; `customer_history` masked + keyed-hashed SCD2 mart.
- **Seeds**: `known_cdc_gaps` time-boxes the Finance reconciliation exception
  (active only before `expires_on` and while the gap window has zero events).
- **Snapshot**: `customers_snapshot` (`strategy='timestamp'` on `updated_at`,
  `hard_deletes='invalidate'`) records a new version when `updated_at` exceeds
  the current version's `dbt_valid_from`, closes old versions, and closes
  customers missing from the latest export at snapshot time.
- **Macros**: `cdc_current_state` (shared incremental logic), `utc_timestamp`,
  `mask_pii` + `hash_pii`, `assert_current_state_matches_history` (test helper).

## 3. Incremental approach and what could break it

`orders.sql` / `payments.sql` are config + `{{ cdc_current_state(...) }}`:
`materialized='incremental'`, `unique_key='id'`, `incremental_strategy='merge'`,
`on_schema_change='append_new_columns'`.

Macro (`macros/cdc_current_state.sql`):

1. `new_events`: staging rows with `_loaded_at > COALESCE(MAX(last_loaded_at),
   epoch)` from `{{ this }}`.
2. `candidates`: new events UNION ALL existing target rows for affected ids
   projected as one more event (`last_event_id/last_op/last_lsn/last_source_ts/
   last_loaded_at`). This stops a late event with a lower `lsn` from
   overwriting newer state.
3. `latest_state` per `id`: `ARG_MAX(col, lsn) FILTER (WHERE op <> 'd')` for
   business columns (deletes carry attributes forward); `ARG_MAX(op, lsn)`,
   `ARG_MAX(event_id, lsn)`, `MAX(lsn)`, `ARG_MAX(source_ts, lsn)`,
   `MAX(_loaded_at)` (watermark advances even if a late event lost the `lsn`
   comparison).
4. Output: one row per id with `is_deleted = (last_op = 'd')`; dbt merges into
   target. Re-running with no new data merges 0 rows.

Verified examples: order 493 (created→shipped→completed→deleted in batch 1)
ends `is_deleted=true, status='completed'`; batch 2 merges 2,378 orders /
1,573 payments; final counts 3,055 (3,042 live, 13 deleted) / 3,633.

**What could break it**

- `lsn` ties/non-monotonic values (ties resolved arbitrarily by `ARG_MAX`).
- Loading an old batch after a newer one: `lsn` logic stays correct, but
  `int_customers_current` orders exports by `_loaded_at` and would treat the
  reloaded export as newest.
- A late older event arriving after an id is already deleted: attributes can
  be overwritten from the late event while `is_deleted` stays true (not in
  this data; needs reprocess rule).
- Source gaps or rewritten history (Apr 13) cannot be recovered incrementally.
- Conflicting payloads for the same `event_id` keep the first-loaded copy.
- Non-additive schema changes (rename/drop/type) are not covered by
  `append_new_columns`.
- Snapshot timestamp strategy misses backdated changes or changes without a
  new `updated_at`; snapshot history depends on running `dbt snapshot` after
  each export.
- Manual truncation/reset of `last_loaded_at` skips data; use `--full-refresh`.

## 4. Revenue mart, PII and tests

`finance_daily_revenue.sql` (grain: `order_date × payment_method`) maps
Finance's rules: `CAST(orders.created_at AS DATE)` (UTC), `payments.status =
'success'`, `orders.status <> 'returned'`, `NOT is_deleted`, test customers
excluded via latest `int_customers_current` (`COALESCE(is_test, false)` keeps
unknown customers), `order_count = CAST(COUNT(DISTINCT orders.id) AS INTEGER)`,
`amount = CAST(ROUND(SUM(amount_cents)/100.0, 2) AS DECIMAL(18,2))`. No date
range hard-coded; the test restricts to 10–16 Apr.

**PII**: raw PII lives only in `raw.customer_exports`, `stg_customers`,
`int_customers_current`, and `snapshots.customers_snapshot` (tagged `pii`,
`meta.pii=true`). `customer_history` replaces name/email/phone with masks
(`M***`, `m***@mail.example`, `+61****445`; malformed/short values degrade to
`a***` / `***`) and adds keyed `email_hash` / `phone_hash`
(`sha256(PII_HASH_SALT || '|' || normalized)`). Masks still collapse some
changes (customer 97's two emails), while hashes distinguish them. Salt comes
from `PII_HASH_SALT` (local default only); role matrix in `docs/PII_ROLES.md`.
Tests cover NULL/empty/malformed/unicode masks and hash determinism/format.

**Tests** (89 data tests: 85 generic/seed/hash + 4 assertion suites, plus
1 dbt unit test and 8 pytest unit tests; `dbt build` = PASS=101):
generic tests cover uniqueness, not-null, accepted values, seed shape, hash
not-null and conditional live-order fields. Singular suites return
(`check_name`, `record_key`):
- `assert_cdc_current_state`: ingested >= source; timestamp validity;
  period-gated payment->order reference; unknown-customer allowlist;
  orders/payments incremental state vs recomputed history.
- `assert_customer_history`: one current version; no overlapping validity; current
  version matches latest export; masked mart has no raw PII / valid formats.
- `assert_finance_daily_revenue`: unique grain; valid values; reconciliation.
  Tolerance is data-driven: under-counts pass only if an active, unexpired
  `known_cdc_gaps` row matches the date and its gap window still has zero
  payment events; `--vars reconciliation_as_of` simulates expiry. It activates
  once orders reach Finance's max date. Verified non-vacuous via perturbation.
- `assert_pii_masking_edge_cases`: mask and hash edge cases above.
- dbt unit test `test_finance_daily_revenue_edge_cases` covers split methods,
  multiple payments, failed/pending/deleted/returned rows, test vs unknown
  customers, negative and zero amounts.
- `python_tests/` cover loader guard/idempotency/header/NULL-fill/rollback/
  backfill and CDC gap monitor active/expired/partial-backfill/unknown gaps.

## 5. Finance differences and most likely cause

`outputs/finance_diff_analysis.txt` (`make finance-report`). Window totals:
Finance 31 rows / 3,108 counts / 95,315.00; mart 31 / 3,040 / 93,556.00
(delta -68 / -1,759.00). All other 27 rows match exactly.

| order_date | method | Finance n | Mart n | Δ n | Finance amt | Mart amt | Δ amt |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2018-04-13 | bank_transfer | 52 | 42 | -10 | 1,592.00 | 1,461.00 | -131.00 |
| 2018-04-13 | coupon | 57 | 48 | -9 | 944.00 | 805.00 | -139.00 |
| 2018-04-13 | credit_card | 279 | 240 | -39 | 9,086.00 | 7,862.00 | -1,224.00 |
| 2018-04-13 | gift_card | 40 | 30 | -10 | 1,324.00 | 1,059.00 | -265.00 |

Cause: payments CDC has zero events for 2018-04-13 10:00–13:59 UTC (only
zero-event hours Apr 10–16; normal ~30–60/hour); orders continued normally.
68 orders were created in the window; 60 eligible (1 deleted, 7 returned, 0
test); 59/60 have no captured payment (order 1465's payment was created
14:00:15, after the gap). Missing payments (including split methods) explain
68 counts / 1,759.00. The mart was not fudged: `make cdc-health` flags the four
zero-event hours, the exception expires 2027-12-31 or as soon as backfill adds
events in the gap window, and `make backfill` + build replays missing events.

## 6. Incremental vs full refresh proof

`make verify-incremental` copies project + current DB to a temp dir, runs
`dbt build --full-refresh` there, and compares real incremental DB (read-only)
with the temp copy using `scripts/compare_incremental_vs_full_refresh.py`:
row counts, `DESCRIBE` schema and `EXCEPT ALL` both ways for `orders`,
`payments`, `finance_daily_revenue`. Result: 3,055 / 3,633 / 120 rows, 0
differences both directions, schemas identical → PASS. Evidence:
`outputs/incremental_vs_full_refresh.txt`,
`outputs/full_refresh_dbt_build.log`.

## 7. Code map and tooling

| File | Role |
| --- | --- |
| `scripts/load_batch.py` | Raw loader (batch_1/batch_2/finance/backfill), header validation + drift NULL-fill, idempotent per-batch transaction, order guard. |
| `scripts/cdc_gap_monitor.py` | Zero-event hour detector vs expiring `known_cdc_gaps` seed; exits non-zero on unknown/expired gaps. |
| `seeds/known_cdc_gaps.csv` + `seeds/schema.yml` | Data-driven expiring reconciliation exceptions and seed tests. |
| `models/marts/unit_tests.yml` | dbt unit test for revenue mart edge cases. |
| `python_tests/` | pytest unit tests for loader/backfill and CDC gap monitor. |
| `docs/PII_ROLES.md` | PII inventory, hash salt, least-privilege role matrix and grant template. |
| `models/staging/*` | Sources docs, typed/deduped staging SQL, schema tests. |
| `models/intermediate/int_customers_current.sql` | Latest-export customer rows; feeds snapshot. |
| `macros/cdc_current_state.sql` | Shared incremental CDC query (watermark, target union, `ARG_MAX` by `lsn`, deletes). |
| `models/marts/orders.sql`, `payments.sql` | Config + macro call. |
| `models/marts/finance_daily_revenue.sql` | Finance rules aggregate. |
| `models/marts/customer_history.sql` + `macros/mask_pii.sql` | Masked + keyed-hashed SCD2 mart. |
| `snapshots/customers_snapshot.sql` | dbt timestamp snapshot + invalidate. |
| `tests/*.sql` | 4 assertion suites (CDC/current-state, customer history, Finance revenue, PII edge cases). |
| `scripts/warehouse_summary.py` | Row counts + Finance diff summary. |
| `scripts/finance_diff_analysis.py` | Detailed gap evidence report. |
| `scripts/compare_incremental_vs_full_refresh.py` | Count/schema/`EXCEPT ALL` comparison, non-zero exit on mismatch. |
| `Makefile` | All commands (see `MANUAL.md`). |
| `pyproject.toml`, `.sqlfluff`, `dbt_project.yml`, `profiles.yml` | uv deps, ruff (80 cols, single quotes), SQLFluff (dbt templater, uppercase keywords, DuckDB), dbt config, DuckDB profile. |

Tooling notes: SQLFluff uses the dbt templater and skips `macros/` (Jinja);
`DBT_PROFILES_DIR=.` is required because `profiles.yml` is at the root
(Makefile sets it). Snapshot `SELECT *` carries `-- noqa: LT02, AM04` for
dbt-block false positives.

## 8. Assumptions

All timestamps UTC; `event_id` unique with identical redeliveries; latest =
highest `lsn` per id (unique); negative/zero payment amounts legitimate and
included; unknown customers 900–902 non-test/included; customer exports
loaded chronologically and missing customers treated as deleted; batch 2
loaded after batch 1 build; `gateway` NULL in batch 1 expected; Finance CSV
is truth for 10–16 Apr.

## 9. What I would add next

CI running lint + two-batch build + `validate`; dbt packages/contracts;
scheduled CDC gap monitor/backfill connector (Debezium offsets) and alerting;
warehouse enforcement of the `docs/PII_ROLES.md` grants; late-event-after-
delete handling, explicit ingestion/export dates, reprocess windows;
replayable custom SCD2 customer history; placeholder `dim_customers` rows for
unknown ids; orchestration with batch-order guard.
