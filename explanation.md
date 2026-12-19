# Explanation: Design Decisions and Code Walkthrough

This document explains why the project is built the way it is, what is
unusual in the source data, how every model/script/macro works, and what the
weak points are. For commands see [`manual.md`](manual.md); for the concise
write-up see [`README.md`](README.md).

## 1. Problem in one paragraph

Jaffle Shop's app database is PostgreSQL. Debezium streams every change to
`orders` and `payments` into Kafka and lands them in the warehouse as raw CDC
events; a full daily export of `customers` lands alongside it. Finance reads
revenue from the warehouse. The job is to build a dbt project that turns
those raw files into trusted current-state `orders` and `payments`
(incremental), customer details with history, and daily revenue by order date
and payment method following Finance's rules, with production-quality tests,
PII handling, evidence that incremental equals full refresh, and a reconciled
explanation of every difference from Finance's numbers.

## 2. What the raw data actually contains

I profiled the CSVs before designing anything. These quirks drive most of the
design:

| Quirk | Evidence in the data | Handling |
| --- | --- | --- |
| Duplicate CDC events | Orders batch 1: 3,861 rows, 3,791 distinct `event_id` (70 redelivered event ids); batch 2: 5,729 rows, 5,617 distinct (112 duplicates); 60 order `event_id`s appear in both batches. Payments: 3,948/3,891 and 3,102/3,036. Same `event_id` always has the same payload, only `kafka_offset`/`ingested_at` differ. | Deduplicate by `event_id` in staging (`QUALIFY row_number()`). |
| Late / out-of-order events | Batch 2 contains older `lsn` values than batch 1's max. For 17 orders a batch-2 event is older than that order's batch-1 state. Example order 1094: `c` lsn 50087484 (in batch 2, created Apr 12), `u` 50087543 (batch 1), `u` 50087556 (batch 2, completed). | Latest state is chosen by highest `lsn` per `id`, never by ingestion time/offset. Incremental runs union existing state into the `lsn` comparison. |
| Deletes | 13 order ids end with `op='d'`; delete rows have only `id` populated (all other columns empty). 9 deletes in batch 1, 4 in batch 2. No payment deletes. | Deletes become rows with `is_deleted = true` and carried-forward last known attributes; revenue excludes them. |
| Schema drift | `payments.gateway` exists only in batch 2 (`stripe`, `adyen`; NULL for batch 1 rows). Batch 1 payments CSV has 13 columns, batch 2 has 14. | Raw loader fills missing optional column with NULL so schema is stable; staging exposes nullable `gateway`; model includes it from the first build and `on_schema_change='append_new_columns'` guards future columns. |
| Full-replace customer export | 500 customers per export; 15 changed between batch 1 and 2 (all email + `updated_at`); 7 test accounts (`is_test = true`) in each. Export replaces previous in the source. | Loader appends each export to `raw.customer_exports` tagged with `_batch`; `int_customers_current` picks rows from the latest export; dbt snapshot records SCD2 history (batch 2 adds 15 versions). |
| Unknown customers | 3 orders reference `user_id` 900, 901, 902 which are absent from the customer export (orders 400, 1300, 2200; 2200 arrives in batch 2). Finance treats them as non-test and includes them. | Left join to customers, `COALESCE(is_test, false) = false` keeps them; singular test pins the 3 documented ids. |
| Cross-stream arrival order | 3 batch-1 payments reference orders 1589 and 1688 which only arrive in batch 2. | Payments->orders referential test only activates once the full Apr 10–16 period is loaded. |
| Multiple payments / methods per order | 418 orders have >1 successful current payment; 414 have successful payments in >1 method. An order can appear under multiple payment methods in Finance's output. | `order_count = COUNT(DISTINCT orders.id)` per method; `amount = SUM(payments.amount_cents)/100`. Multi-method orders are intentionally counted once per method, matching Finance. |
| Amount units / odd amounts | `payments.amount` is in cents. 3 payments have amount 0 (ids 10, 74, 87). Payment 2186 (order 1800, apple_pay) has **-3900 cents**, `pending -> success`, gateway `stripe -> adyen`. | Renamed `amount_cents`; divided by 100 only in mart; zero and negative amounts kept because Finance includes them (all non-Apr-13 days reconcile exactly only when kept). |
| Payments CDC gap | Payments stream has zero events (inserts and updates) on **2018-04-13 10:00–13:59 UTC**; last before is `P0003345` at 09:59:15, first after `P0003297` at 14:00:15. Orders stream is normal in that window. | Cannot be fixed in models; explained in reconciliation, documented by test exception, flagged in README. |
| Timezone trap | Session timezone here is `Asia/Ho_Chi_Minh`; casting a `TIMESTAMPTZ` to `DATE` turns `2018-04-13 23:56 UTC` into `2018-04-14`. | Staging normalizes source timestamps to UTC-naive `TIMESTAMP`; all date logic is UTC by construction. |

## 3. Architecture and why

```text
raw (DuckDB tables, VARCHAR as-landed)
  -> staging (views: typed, deduplicated, UTC-naive)
  -> intermediate (int_customers_current: latest export per customer)
  -> marts (tables/incremental: orders, payments, finance_daily_revenue,
            customer_history)
  -> snapshots (customers_snapshot: SCD2 history, raw PII restricted)
```

- **Raw** is the replayable landing zone. Every load is tagged with `_batch`
  and `_loaded_at`, so staging and incremental filters have a reliable
  notion of "which load does this row belong to" without touching file
  modification times.
- **Staging** has one job: turn raw text into correct, deduplicated, typed
  events/exports. It is a view so it is always in sync with raw and cheap to
  scan at this data size. Deduplication here means every downstream model
  works with unique `event_id`s.
- **Intermediate** adds only what is needed to feed the snapshot correctly
  (picking the customers present in the latest export).
- **Marts** contain business definitions and stable grains. `orders` and
  `payments` are the only incremental models (as required); `finance_daily_revenue`
  and `customer_history` are small tables rebuilt in full on each run.
- **Snapshot** is the history keeper for customers. Because the source sends
  full daily exports that replace the previous day, an SCD2 snapshot is the
  natural dbt tool for "history of changes".
- **Macros** hold logic used more than once: the CDC incremental pattern,
  UTC timestamp parsing, PII masking.
- **Tests** live both as generic tests in YAML and singular SQL tests under
  `tests/` for rules that need joins/aggregations.

Keeping these layers separate means data quirks are handled in one obvious
place each, marts read like Finance's rules, and we can test both the raw
event semantics and the business outputs.

## 4. Raw loading: `scripts/load_batch.py`

Walkthrough:

1. **Constants** — explicit column lists for each CSV
   (`ORDERS_COLUMNS`, `PAYMENTS_COLUMNS`, ...), plus
   `OPTIONAL_CDC_COLUMNS['cdc_payments'] = {'gateway'}`. `DATA_DIR` and
   `DEFAULT_DB` are resolved from the script location, so it works from any
   working directory and defaults to `<repo>/jaffle_shop.duckdb`, the same
   file `profiles.yml` uses.
2. **`_csv_columns`** — runs `DESCRIBE SELECT * FROM read_csv(..., all_varchar=true)`
   to read the CSV header with explicit parameter binding (no SQL injection /
   quoting issues).
3. **`_select_list`** — validates the header:
   - any expected column missing and not optional -> `ValueError`;
   - any unexpected column -> `ValueError`;
   - optional missing columns are replaced with `CAST(NULL AS VARCHAR) AS col`.
   This is where `gateway` becomes NULL for batch 1 without changing the
   target table schema.
4. **`_create_tables`** — creates schema `raw` and tables if not exist:
   - `raw.cdc_orders`, `raw.cdc_payments`, `raw.customer_exports`: `_batch
     VARCHAR NOT NULL`, `_loaded_at TIMESTAMPTZ NOT NULL`, plus every source
     column as `VARCHAR`.
   - `raw.finance_daily_revenue`: 4 columns as `VARCHAR` (reference only).
5. **`_load_table`** — for each CSV: validate header, `DELETE FROM raw.table
   WHERE _batch = ?`, `INSERT ... SELECT ?batch, ?loaded_at, columns FROM
   read_csv(?, header=true, all_varchar=true)`, then print inserted row count
   and whether any new column was NULL-filled.
6. **`load_batch`** — refuses `batch_2` if no `batch_1` rows exist in
   `raw.cdc_orders`. Takes one UTC `loaded_at` timestamp for the whole batch
   so all rows of a batch share the watermark. Wraps the three table loads in
   a transaction (`BEGIN`/`COMMIT`, `ROLLBACK` on error) so a failed load
   cannot leave a partial batch.
7. **`load_finance`** — truncates and reloads the 31 reference rows.
8. **`print_summary`** — prints raw row counts per batch for convenience.
9. **`main`** — `argparse` target in `{batch_1, batch_2, finance}` and `--db`.

Design decisions:

- **Append across loads, idempotent per batch**: raw keeps all events from all
  batches (so full refresh can reproduce everything), but re-running the same
  batch deletes only that batch's rows first. This makes retries safe.
- **Keep both customer exports**: the requirement says each export replaces
  the previous one in the source; landing each separately preserves the
  ability to rebuild/inspect history and lets `int_customers_current` know
  which export is newest. We still run a dbt snapshot on top, which is the
  actual SCD2 implementation.
- **VARCHAR raw**: raw is as-landed; all casting rules are visible in
  staging and a bad value fails in a reviewable place rather than silently at
  load time.
- **Separate Finance reference table**: it is a control total for tests, not
  an input to business logic. Keeping it in raw and staging under a different
  branch makes it obvious it is never joined into revenue.
- **`_batch` + `_loaded_at` metadata**: `_loaded_at` drives incremental
  watermarks; `_batch` makes batch-level reasoning/tests and reloads easy.

## 5. Staging models and the UTC timestamp macro

### `macros/utc_timestamp.sql`

```sql
CAST(
    CAST(NULLIF(TRIM({{ column }}), '') AS TIMESTAMPTZ)
    AT TIME ZONE 'UTC' AS TIMESTAMP
)
```

- First cast parses the ISO-8601 string with its `Z` offset into an instant
  (`TIMESTAMPTZ`).
- `AT TIME ZONE 'UTC'` converts that instant to a naive UTC wall-clock
  `TIMESTAMP`. Why not keep `TIMESTAMPTZ`? In DuckDB, casting a `TIMESTAMPTZ`
  to `DATE` or extracting date parts uses the **session timezone**. On this
  machine the session timezone is `Asia/Ho_Chi_Minh` (+07), so
  `2018-04-13 23:56 UTC::DATE` would become 2018-04-14. Storing UTC-naive
  timestamps removes that trap: `created_at::DATE` is always the UTC date.
- `NULLIF(TRIM(col), '')` turns empty strings into NULL before casting,
  which matters for delete rows where payload fields are empty.
- One macro keeps the double-cast pattern consistent across all staging
  models.

### `stg_cdc_orders.sql` / `stg_cdc_payments.sql`

- Select explicit typed columns from `source('raw', ...)`:
  - `kafka_offset`, `lsn`, `id`, `user_id`/`order_id`, `amount_cents` cast
    to `BIGINT`;
  - `op` lower/trimmed (`r`, `c`, `u`, `d`);
  - timestamps through `utc_timestamp(...)`;
  - `status`, `payment_method`, `gateway` trimmed/nullif.
- Deduplicate with DuckDB's `QUALIFY`:

  ```sql
  QUALIFY row_number() OVER (
      PARTITION BY event_id
      ORDER BY _loaded_at, CAST(kafka_offset AS BIGINT)
  ) = 1
  ```

  It picks the earliest-loaded copy, then lowest Kafka offset, deterministically.
  Because it is a view, when batch 2 arrives and event ids overlap with batch 1,
  the duplicate is removed across batches too.
- Payments renames `amount` -> `amount_cents` so unit mistakes are harder
  downstream.
- Delete rows remain event rows with `op='d'` and NULL business columns; the
  current-state macro handles them.

### `stg_customers.sql`

- Types all columns, converts `is_test` string to boolean, UTC timestamps.
- Grain: one row per customer per export batch (`_batch`), no dedupe across
  batches because all exports are intentionally kept.
- Keeps PII; documented as restricted.

### `stg_finance_daily_revenue.sql`

- Types `order_date DATE`, `payment_method VARCHAR`, `order_count INTEGER`,
  `amount DECIMAL(18,2)`. Used only by tests/reconciliation scripts.

## 6. Incremental current-state models (`orders`, `payments`)

Both marts are just config plus the shared macro:

```sql
{{ config(
    materialized='incremental',
    unique_key='id',
    incremental_strategy='merge',
    on_schema_change='append_new_columns'
) }}

{{ cdc_current_state(
    source_relation=ref('stg_cdc_orders'),
    business_columns=['user_id', 'status', 'created_at', 'updated_at']
) }}
```

(`payments` passes `order_id, payment_method, amount_cents, status, gateway,
created_at, updated_at`.)

### Why these dbt config choices

- **`incremental`**: required for current-state models; avoids rescanning and
  rewriting the full history on every batch.
- **`unique_key='id'` + `incremental_strategy='merge'`**: each affected id is
  updated in place, new ids inserted. dbt-duckdb 1.12 supports `merge` on
  DuckDB >= 1.4 (we have 2.0.1). `delete+insert` would also work; merge maps
  directly to the "upsert current state" mental model. `append` is wrong
  because it would create duplicate versions of the same id.
- **`on_schema_change='append_new_columns'`**: additive source drift (like
  `gateway`) is safe; future new columns are appended instead of failing the
  merge. (Because staging already exposes `gateway` as NULL from batch 1, the
  first build and batch-2 build have the same schema; this is extra safety.)
- **No `pre_hook`/`post_hook`**: delete handling is in the query itself, so
  the model stays portable and testable.

### SQL walkthrough (`macros/cdc_current_state.sql`)

1. **`new_events`** reads the staging relation. On an incremental run:

   ```sql
   WHERE _loaded_at > (
       SELECT COALESCE(MAX(last_loaded_at), CAST('1970-01-01 00:00:00+00' AS TIMESTAMPTZ))
       FROM {{ this }}
   )
   ```

   Only events from batches loaded after the last processed load timestamp
   are scanned. On the first run (full build) all events are read. `last_loaded_at`
   in the target is the maximum `_loaded_at` seen for the id, so it doubles as
   a per-row and global watermark.

2. **`candidates`** = `new_events` UNION ALL, in incremental mode, the existing
   target row for each affected id (`WHERE id IN (SELECT id FROM new_events)`),
   projected as one more event:

   ```sql
   last_event_id AS event_id,
   last_op       AS op,
   last_lsn      AS lsn,
   last_source_ts AS source_ts,
   id, <business columns>,
   last_loaded_at AS _loaded_at
   FROM {{ this }}
   ```

   This is the key step for correctness: if the new batch only contains an
   event that is *older* than the target's last state (late arrival), the
   target row participates in the `lsn` comparison and wins, so the target is
   not corrupted. If the new batch contains multiple events for an id
   (e.g. an older `c` plus a newer `u`), all are compared together.

3. **`latest_state`** groups by `id`:

   ```sql
   ARG_MAX(<column>, lsn) FILTER (WHERE op <> 'd') AS <column>,
   ...
   ARG_MAX(event_id, lsn) AS last_event_id,
   ARG_MAX(op, lsn)       AS last_op,
   MAX(lsn)               AS last_lsn,
   ARG_MAX(source_ts, lsn) AS last_source_ts,
   MAX(_loaded_at)        AS last_loaded_at
   ```

   - Business columns come from the latest **non-delete** event, so deletes
     carry forward last known values instead of blanking the record.
   - `last_*` columns record the winning event for traceability.
   - `is_deleted = (last_op = 'd')`.
   - `MAX(_loaded_at)` includes new events that lost the `lsn` comparison, so
     the watermark always advances past every loaded batch. Without this, a
     batch containing only losing late events would be reprocessed forever.

4. **Final select** emits one row per id with all business columns,
   `is_deleted`, and last-event metadata. dbt merges these rows into `{{ this }}`
   on `id`. On a normal incremental run only affected ids are emitted.

### Worked examples

- **Order 493 (deleted in batch 1)**: events are `c` 50036664 (placed),
  `u` 50036706 (shipped), `u` 50036723 (completed), `d` 50036736. Result:
  `status='completed'` (carried forward), `is_deleted=true`, `last_op='d'`,
  `last_lsn=50036736`. The Finance mart excludes it.
- **Order 1094 (late events in batch 2)**: batch 1 left the order at
  `u` 50087543 (shipped); batch 2 contains an older `c` 50087484 and a newer
  `u` 50087556 (completed). On the incremental run, new events plus existing
  state produce `u` 50087556 as winner; the older `c` cannot regress status.
- **Order 1010 (late + delete in batch 2)**: batch 1 state in target; batch 2
  adds newer `u` and `d`; `d` wins, attributes carry forward from the latest
  non-delete event, `is_deleted=true`.
- **Re-running with no new data**: `new_events` is empty, candidates empty,
  final empty, merge touches 0 rows. Verified (`OK 0`).
- **Batch 2**: incremental merge touched 2,378 order ids and 1,573 payment
  ids; final `orders` 3,055 (3,042 live, 13 deleted), `payments` 3,633.

### What could break the incremental approach

- `lsn` assumptions: ties or non-monotonic lsns across restores/rebases.
  `ARG_MAX` resolves ties arbitrarily.
- Reloading an old batch after a newer one: `lsn` logic keeps current state
  correct, but `last_loaded_at` can increase and `int_customers_current`'s
  "latest by `_loaded_at`" assumption would pick the reloaded old export.
- Late event arriving for an already-deleted id: target row has `op='d'` and
  is excluded from the non-delete `ARG_MAX` filter; a late older non-delete
  event could replace carried-forward attributes while `is_deleted` stays
  true. Not present in this data; a production reprocessing rule should
  handle it.
- Source gaps/restatements (Apr 13) cannot be recovered incrementally.
- Duplicate event ids with conflicting payloads keep the first-loaded payload.
- Non-additive schema changes (rename/drop/type change) are not handled by
  `append_new_columns`.
- If the warehouse is partially truncated or `last_loaded_at` is manually
  reset, incremental runs may skip data; use `--full-refresh` to rebuild.

## 7. Customer history: `int_customers_current` + `customers_snapshot`

### `models/intermediate/int_customers_current.sql`

- CTE `latest_export` picks the `_batch` with the highest `MAX(_loaded_at)`
  in `stg_customers`.
- Final select returns all columns for rows in that batch, aliased `customers`.
- Only customers present in the latest export are included. If a customer
  vanishes from a full export, they disappear from this model, which lets
  the snapshot's `hard_deletes='invalidate'` detect and close them. (An
  earlier version took "latest row per id across exports", which would have
  resurrected missing customers from old exports; I changed it after testing
  a simulated missing customer.)
- Assumes exports are loaded in chronological order. For real daily exports
  you would tag with an explicit export date rather than relying on load
  time.

### `snapshots/customers_snapshot.sql`

- dbt snapshot block with:
  - `target_schema='snapshots'`
  - `unique_key='id'`
  - `strategy='timestamp'`, `updated_at='updated_at'`
  - `hard_deletes='invalidate'`
- Selects from `int_customers_current` (one row per customer).
- dbt compares source `updated_at` with the current version's
  `dbt_valid_from`: if `source.updated_at > dbt_valid_from`, it closes the old
  version (`dbt_valid_to = source.updated_at`) and inserts a new version with
  `dbt_valid_from = source.updated_at`, `dbt_valid_to = NULL`.
- If a current customer disappears from the source, dbt marks the change
  type `delete` and sets `dbt_valid_to` to the snapshot run time (no
  `dbt_is_deleted` column for `invalidate`; that column only exists for
  `new_record`).

Behavior observed:

- After batch 1: 500 rows, all current.
- After batch 2: 515 rows = 500 current + 15 closed; 15 customers have 2
  versions, 485 have 1. Example customer 97:
  - `shirley.97@mail.example` valid `2017-06-02 11:09:14 -> 2018-04-12 17:00`
  - `shirley.97.new@mail.example` valid from `2018-04-12 17:00`, open.
- Re-running with no changes inserts 0 rows.

Why snapshot instead of a custom SCD2 table? It is the idiomatic dbt tool for
"full export replaces previous, keep history", handles the merge logic and
metadata columns, and is familiar to reviewers. Retaining every export in raw
(`raw.customer_exports` / `stg_customers`) is still useful for replay and
custom alternatives.

Limitations:

- Timestamp strategy trusts `updated_at`: backdated updates, changes without
  bumping `updated_at`, or multiple updates with the same timestamp are
  missed/collapsed. A custom SCD2 from the retained exports comparing all
  columns (`strategy='check'`) would catch content changes.
- History depends on running `dbt snapshot` after each export. A full rebuild
  of the snapshot from only the latest export would lose past versions; our
  committed snapshot table after batch 2 is the full history. Replaying from
  scratch requires running snapshot after batch 1 and then batch 2 (as in
  `manual.md`).
- Snapshot table contains raw PII columns; access should be restricted (see
  PII section).

## 8. Revenue mart: `models/marts/finance_daily_revenue.sql`

Finance rules mapped to SQL:

| Finance rule | Implementation |
| --- | --- |
| Group by UTC date of order `created_at` and payment method | `CAST(orders.created_at AS DATE)` (UTC-naive) and `payments.payment_method`; `GROUP BY 1, 2` |
| Only payments whose current status is `success` | `payments.status = 'success'` on the incremental `payments` mart |
| Exclude current order status `returned` | `orders.status <> 'returned'` |
| Exclude deleted orders | `NOT orders.is_deleted` (and `NOT payments.is_deleted` defensively) |
| Exclude orders from test customers | `LEFT JOIN int_customers_current` (latest export state) and `COALESCE(customers.is_test, FALSE) = FALSE` |
| Unknown customers | LEFT JOIN keeps them; `COALESCE` treats them as non-test, matching Finance |
| `order_count` = distinct orders | `CAST(COUNT(DISTINCT orders.id) AS INTEGER)` |
| `amount` = sum of payments in dollars | `CAST(ROUND(SUM(payments.amount_cents) / 100.0, 2) AS DECIMAL(18, 2))` |

Other decisions:

- **No hard-coded date range**: the mart covers every order date present
  (2018-01-02..2018-04-16, 120 rows). The reconciliation test/script restricts
  comparison to the reference file's 10–16 Apr window; the CSV's date range is
  a Finance reporting choice, not a business rule of daily revenue.
- **Table materialization**: it is a small aggregate (120 rows) rebuilt from
  the incremental current-state marts each run; rebuilding cost is tiny and
  avoids stale view-time compute.
- **Multi-method orders**: because join is payment-level and grouping is by
  `payment_method`, an order with successful payments in two methods appears
  in both method rows. `COUNT(DISTINCT order_id)` keeps each method's count
  correct, and `SUM` adds the payments as Finance does.
- **Why incremental models instead of views for orders/payments**: the mart
  joins trusted current-state models; current state must be maintained
  incrementally as required. Its correctness is checked by
  `assert_orders_current_state_matches_history` and
  `assert_payments_current_state_matches_history`.

## 9. PII handling

Data containing PII:

- `raw.customer_exports` (raw strings)
- `stg_customers` (typed)
- `int_customers_current` (typed)
- `snapshots.customers_snapshot` (raw PII history)

These are documented as restricted in source/snapshot/schema descriptions.
Raw PII is never brought into the Finance revenue model (it only uses
`is_test`).

**Downstream safe mart: `models/marts/customer_history.sql`**

- Reads the snapshot and outputs one row per customer version with:
  `customer_version_id`, `customer_id`, masked names/email/phone, `is_test`,
  timestamps, `valid_from`, `valid_to`, `is_current`.
- Masking macros in `macros/mask_pii.sql`:
  - `mask_name`: first character + `***` (`Michael` -> `M***`)
  - `mask_email`: first character + `***@` + domain
    (`michael.1@mail.example` -> `m***@mail.example`)
  - `mask_phone`: first 3 + `****` + last 3 (`+61443348445` -> `+61****445`)
- `tests/assert_customer_history_pii_is_masked.sql` joins masked mart back to
  the raw snapshot and fails if any masked value equals its raw counterpart or
  does not follow the mask format.

Trade-offs and choices:

- **Masking vs hashing**: masking is deterministic, needs no secret, is
  readable for support use, and keeps domain/last digits useful. The downside
  is collisions across versions: customer 97's two email versions both mask to
  `s***@mail.example`, so history must be read via validity dates/version ids
  rather than masked values. A keyed salted hash (salt from env/secret
  manager, never committed) would preserve distinction and allow equality
  joins, at the cost of secret management and readability.
- **dbt `access`/docs are not security**: real protection needs warehouse
  grants/row or column policies (not enforced by local DuckDB in this repo).
  In production I would put raw/staging/snapshot schemas behind restricted
  roles and expose only the masked mart/views.
- `orders.user_id`/`customer_id` are pseudonymous identifiers, not direct
  PII; they are needed to link orders to customers and identify test accounts.

## 10. Tests

90 tests total: 77 generic/schema tests in YAML + 13 singular SQL tests.

| Test | What it guards |
| --- | --- |
| Staging schema tests (`models/staging/schema.yml`) | `event_id` unique/not null, ops/status/method accepted values, required fields not null, `_batch` values. `status` accepted values apply only to non-delete events. |
| Mart schema tests (`models/marts/schema.yml`) | `id` unique/not null on orders/payments, live order fields not null/valid, payment fields non-null/valid, gateway values (`stripe`, `adyen`), customer_history version id unique and masked fields/validity flags not null, revenue mart fields non-null and valid methods. |
| Snapshot schema tests (`snapshots/schema.yml`) | `dbt_scd_id` unique/not null, `id`/`dbt_valid_from` not null. |
| `assert_finance_daily_revenue_unique_grain.sql` | mart is unique by order_date + payment_method. |
| `assert_finance_daily_revenue_values_valid.sql` | no negative daily amount or non-positive order count (individual negative adjustment payments allowed). |
| `assert_finance_daily_revenue_matches_finance.sql` | full outer join vs Finance for 10–16 Apr; fails on any diff except under-counts on 2018-04-13 (documented CDC gap). Only activates when max order date >= Finance max order date (full period loaded), so batch-1-only build returns no rows. |
| `assert_orders_current_state_matches_history.sql` / `assert_payments_current_state_matches_history.sql` | recomputes latest-by-`lsn` state from all staging events and compares every business/metadata column with the incremental marts via full outer join + `IS DISTINCT FROM`; catches watermark, late-arrival, delete, or merge bugs after either batch. |
| `assert_payments_have_known_orders.sql` | referential integrity payments -> orders; gated on the full Apr 10–16 period because orders 1589/1688 arrive only in batch 2. |
| `assert_only_documented_unknown_customers.sql` | only user_ids 900, 901, 902 may lack a customer record. |
| `assert_cdc_events_ingested_after_source.sql` | `ingested_at >= source_ts` in both event stagings. |
| `assert_order_and_payment_timestamps_valid.sql` | current-state `updated_at >= created_at`, live rows have timestamps. |
| `assert_customer_history_one_current_version.sql` | exactly one `dbt_valid_to IS NULL` version per customer. |
| `assert_customer_history_no_overlapping_versions.sql` | half-open validity intervals do not overlap per customer. |
| `assert_customer_history_current_matches_source.sql` | snapshot's current version matches `int_customers_current` on all attributes. |
| `assert_customer_history_pii_is_masked.sql` | masked mart contains no raw PII values and follows mask formats. |

Why the Finance test has a controlled exception: after all data is loaded,
the mart is *supposed* to differ on Apr 13 because of missing source events.
A test that blindly failed would block delivery on a known source issue; a
test that ignored the date would hide future regressions. The test therefore
allows only lower-than-Finance rows on 2018-04-13 and nothing else. I
verified it is not vacuous: incrementing one unaffected mart row made it fail
with 1 result.

## 11. Finance differences and the CDC gap

Full report: `outputs/finance_diff_analysis.txt` (`make finance-report`).

- Window totals: Finance 3,108 counts / 95,315.00; mart 3,040 / 93,556.00;
  delta -68 / -1,759.00. Both have 31 rows.
- Four differing rows, all 2018-04-13, all mart lower:
  bank_transfer (-10 / -131.00), coupon (-9 / -139.00), credit_card
  (-39 / -1,224.00), gift_card (-10 / -265.00). All other 27 rows match.
- Evidence for the cause:
  - `stg_cdc_payments` has zero events for hours 10, 11, 12, 13 on
    2018-04-13; every other hour from Apr 10–16 has events. The gap is only
    in payments; hourly order events continue normally.
  - Last event before gap `P0003345` (update) at 09:59:15 UTC; first after
    `P0003297` (insert) at 14:00:15 UTC.
  - 68 orders were created in the gap window; 60 eligible after excluding
    1 deleted, 7 returned, 0 test. 59/60 have no captured payment; the 60th
    (order 1465, created 13:58:15) has payment 1779 created at 14:00:15,
    outside the gap.
  - Missing order-method counts: 59 orders with missing payments plus split
    payment methods accounts for 68; missing amounts sum 1,759.00.
- Action: don't fudge the mart; monitor/backfill missing payment events from
  the app DB / Debezium offsets; test documents the tolerance.

## 12. Incremental vs full refresh proof

`scripts/compare_incremental_vs_full_refresh.py`:

- Attaches two DuckDB files read-only (`inc` and `full_refresh`).
- For each table in `--tables` (default `orders`, `payments`,
  `finance_daily_revenue`):
  - compares row counts;
  - compares schema (`DESCRIBE` column name + type in ordinal order);
  - compares contents with `EXCEPT ALL` both directions. `EXCEPT ALL` is
    multiset difference, so duplicates/missing rows matter.
- Prints a PASS/FAIL table and exits non-zero on any mismatch.

`make verify-incremental` workflow:

1. Copies project files and the current DB into a temp directory (real DB
   untouched).
2. Runs `dbt build --full-refresh` there (all models rebuilt from full raw
   batch 1 + batch 2 data; tests also pass).
3. Runs the comparison script between the real incremental DB and temp
   full-refresh DB.

Result (`outputs/incremental_vs_full_refresh.txt`): identical row counts
(3,055 / 3,633 / 120), identical schemas, 0 rows in both `EXCEPT ALL`
directions for all three tables → PASS.

Note: comparing across two separate *loads* would show differences in
`last_loaded_at` because that is wall-clock load metadata; the comparison
here copies the same already-loaded DB before full refresh, so even that
metadata matches.

## 13. Tooling and configuration

- **uv**: `pyproject.toml` + `uv.lock` pin Python deps. Runtime deps:
  `dbt-duckdb>=1.12.0` (pulls dbt-core 1.12.8, dbt-duckdb 1.12.0, duckdb
  2.0.1). Dev deps: ruff 0.17.8, sqlfluff 4.6.1, sqlfluff-templater-dbt.
- **profiles.yml**: DuckDB target pointing at `jaffle_shop.duckdb`, schema
  `main`, 4 threads. Root location requires `DBT_PROFILES_DIR=.`; Makefile
  sets it.
- **dbt_project.yml**: project name, paths, `staging` + `intermediate` views,
  `marts` tables. Models override materialization individually (`incremental`
  for orders/payments).
- **ruff** (`pyproject.toml`): line length 80, target py312, single quotes
  for formatting, lint rules `E,F,I,UP,B`, excludes dbt artifacts.
- **SQLFluff** (`.sqlfluff`): DuckDB dialect, dbt templater (compiles models
  using the project/profile), uppercase keywords/functions/types/literals,
  lowercase identifiers, max line length 100, no trailing select comma,
  excludes `macros/` (Jinja), `target/`, `dbt_packages/`, data/output dirs.
  `-- noqa: LT02, AM04` on the snapshot `SELECT *` line handles dbt snapshot
  block templating false positives.
- **Makefile**: targets documented in `manual.md`; `DBT`/`DBT_FLAGS` variables
  keep dbt invocation consistent; `verify-incremental` uses `mktemp`, `rsync`,
  the project venv's dbt binary, and the comparison script.
- **outputs/**: committed logs and reports; paths appear absolute for DB
  arguments in the comparison report and temp directory path for full
  refresh evidence; that is expected.

## 14. File-by-file code walkthrough

| File | Purpose / key points |
| --- | --- |
| `scripts/load_batch.py` | Raw loader; targets `batch_1`, `batch_2`, `finance`; header validation/drift null-fill; idempotent per-batch transaction; batch order guard; prints summary. See section 4. |
| `models/staging/sources.yml` | Declares `raw` source tables + columns with descriptions of CDC ops, cents, schema drift, PII, Finance reference. |
| `models/staging/stg_cdc_orders.sql` | Typed/deduped order events; `utc_timestamp`; `QUALIFY` dedupe. |
| `models/staging/stg_cdc_payments.sql` | Same for payments; `amount` -> `amount_cents`, nullable `gateway`. |
| `models/staging/stg_customers.sql` | Typed customer exports, one row per customer per `_batch`; keeps PII. |
| `models/staging/stg_finance_daily_revenue.sql` | Typed Finance reference (date, method, count, amount). |
| `models/staging/schema.yml` | Staging descriptions + generic tests. |
| `models/intermediate/int_customers_current.sql` | Picks latest export batch; returns current customer rows; basis for snapshot/invalidation. |
| `models/intermediate/schema.yml` | Docs + unique/not null tests for current customers. |
| `macros/utc_timestamp.sql` | Double cast to UTC-naive timestamp. |
| `macros/cdc_current_state.sql` | Shared incremental CDC SQL: watermark, union target state, `ARG_MAX` by lsn, delete handling, metadata. |
| `models/marts/orders.sql` | Config + macro call for orders (`user_id, status, created_at, updated_at`). |
| `models/marts/payments.sql` | Config + macro call for payments (`order_id, payment_method, amount_cents, status, gateway, created_at, updated_at`). |
| `models/marts/finance_daily_revenue.sql` | Finance rules aggregate; 1 row per order_date x method. |
| `models/marts/customer_history.sql` | Masked SCD2 customer mart from snapshot. |
| `models/marts/schema.yml` | Mart docs + schema tests. |
| `macros/mask_pii.sql` | `mask_name`, `mask_email`, `mask_phone`. |
| `snapshots/customers_snapshot.sql` | dbt snapshot config + `SELECT * FROM int_customers_current`. |
| `snapshots/schema.yml` | Snapshot docs + tests. |
| `tests/*.sql` | 13 singular tests described in section 10. |
| `scripts/warehouse_summary.py` | Prints raw/model counts, snapshot counts, Finance window diff summary. |
| `scripts/finance_diff_analysis.py` | Prints totals, diff table with deltas, zero-hour evidence, gap-window order stats, boundary events, conclusion. |
| `scripts/compare_incremental_vs_full_refresh.py` | Attaches two DBs; compares counts/schema/`EXCEPT ALL`; exit code 1 on mismatch. |
| `Makefile` | Convenience targets (see `manual.md`); no DB path hard-coded beyond default DuckDB file. |
| `profiles.yml` / `dbt_project.yml` / `pyproject.toml` / `.sqlfluff` | Environment, project, lint/format config. |
| `outputs/*` | Evidence from actual runs (batch1, batch2, full refresh, comparison, finance analysis). |
| `README.md` / `manual.md` / `explanation.md` | Write-up, step-by-step instructions, this deep dive. |

## 15. Assumptions (consolidated)

- All source timestamps are UTC; output dates are UTC.
- `event_id` uniquely identifies a CDC event; duplicates have identical
  payloads.
- Current state = highest `lsn` per id; `lsn` is unique per change.
- Negative and zero payment amounts are legitimate source values; Finance
  includes them.
- Orders with unknown customers (900, 901, 902) are non-test and included.
- Customer exports are loaded in chronological order; missing customers from
  the latest export are deleted/invalidated.
- Batch 2 is loaded only after batch 1 is built.
- `gateway` NULL in batch 1 is expected; gateway values are `stripe`/`adyen`.
- Finance's CSV is the truth for 10–16 Apr 2018; differences on Apr 13 are
  caused by the payments CDC gap.

## 16. What I would add next

See README section 4. In short: CDC gap monitoring/backfill, CI with lint +
two-batch build + incremental comparison, dbt packages/contracts/unit tests,
warehouse-level PII controls and keyed hashing, stronger incremental
edge-case handling (late event after delete, explicit ingestion/export dates,
reprocess windows), custom SCD2/replayable customer history, documented
anomaly handling, reconciliation drift alerts, and orchestration.

## 17. Quick answers for the interview

- **Why `lsn` and not `ingested_at`?** Late-arriving batch-2 events can carry
  lower/older changes; ingestion order is not change order. `lsn` is
  Postgres change order. Example order 1094 and the 17 same-id late events.
- **Why union existing state in incremental runs?** So an event older than
  what we already have cannot overwrite newer state in the merge target; the
  `lsn` comparison sees both.
- **How are deletes handled?** Soft delete (`is_deleted = (last_op = 'd')`)
  with carried-forward attributes; Finance filters them out.
- **Why UTC-naive timestamps?** Avoid DuckDB session-timezone dependence when
  casting to dates (demonstrated with Asia/Ho_Chi_Minh).
- **Why snapshot for customers?** Full daily replace, need history: dbt
  snapshot implements SCD2 with `updated_at` timestamp strategy and
  invalidates missing customers.
- **Why does batch 1 reconciliation fail but build pass?** Batch 1 is
  mid-period: Finance CSV covers through Apr 16 and includes later status
  effects; finance/orphan cross-stream tests are gated on full period loaded.
- **Why not change the mart to match Finance on Apr 13?** That would fabricate
  missing payments; better to document the CDC gap and backfill it.
- **How do you know incremental equals full refresh?** `make verify-incremental`:
  full refresh on a copy, then row count + schema + bidirectional `EXCEPT ALL`
  comparison = 0 differences.
- **PII trade-offs?** Masking is deterministic/no-secret; collapses some
  email changes; raw PII restricted layers; keyed salted hash and DB grants
  as next step.
