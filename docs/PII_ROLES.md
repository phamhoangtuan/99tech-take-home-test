# PII Inventory, Hashing and Access Roles

## Where PII lives

| Layer / relation | PII columns | Exposure |
| --- | --- | --- |
| `raw.customer_exports`, `raw.cdc_orders.user_id` | name, email, phone | Restricted: loader/engineer role only |
| `main.stg_customers` (tag `pii`, `meta.pii=true`) | first/last name, email, phone | Restricted: PII engineer role only |
| `main.int_customers_current` (tag `pii`, `meta.pii=true`) | first/last name, email, phone | Restricted: PII engineer role only |
| `snapshots.customers_snapshot` (tag `pii`, `meta.pii=true`) | first/last name, email, phone, history | Restricted: PII engineer role only |
| `main.customer_history` (tag `pii_masked`) | masked name/email/phone + keyed `email_hash`, `phone_hash` | Analytics/Finance read role |

`orders`/`payments` keep only the pseudonymous `user_id`/customer id and are
safe for the Finance read role. No raw PII is used in `finance_daily_revenue`.

## Hashing

`macros/mask_pii.sql` derives `email_hash` and `phone_hash` as:

```text
lower(sha256(PII_HASH_SALT || '|' || lower(trim(value))))
```

- Salt comes from the `PII_HASH_SALT` environment variable. The default
  `local-dev-only-salt` exists only for local/test reproducibility; production
  must inject a secret (never commit it).
- Hashes are deterministic for joins/change tracking and differ for changed
  values (e.g. customer 97's two email versions share a mask but not a hash).
- Masking is also applied (`M***`, `m***@mail.example`, `+61****445`); malformed
  emails/phones degrade safely (`a***`, `***`).

## Least-privilege roles (warehouse policy template)

DuckDB embedded has no users/roles; enforce these in the deployment warehouse
(e.g., Postgres/Snowflake/BigQuery/DuckLake) and run dbt with a role that can
write all schemas.

| Role | SELECT | Notes |
| --- | --- | --- |
| `loader_role` | none (write/append `raw.*`) | Ingestion process only |
| `pii_engineer_role` | `raw.*`, `main.stg_*`, `main.int_*`, `snapshots.*` | Builds PII models; no direct BI access |
| `analytics_role` | `main.orders`, `main.payments`, `main.finance_daily_revenue`, `main.customer_history` | No raw/staging/snapshot access |
| `finance_role` | `main.finance_daily_revenue`, `main.customer_history` | Revenue + masked customers only |

Example grants (Postgres syntax; adapt to your warehouse):

```sql
REVOKE ALL ON SCHEMA raw, snapshots FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA main FROM PUBLIC;
GRANT USAGE ON SCHEMA raw, snapshots TO pii_engineer_role;
GRANT SELECT ON ALL TABLES IN SCHEMA raw, snapshots TO pii_engineer_role;
GRANT SELECT ON main.stg_customers, main.int_customers_current TO pii_engineer_role;
GRANT USAGE ON SCHEMA main TO analytics_role, finance_role;
GRANT SELECT ON main.orders, main.payments, main.finance_daily_revenue,
    main.customer_history TO analytics_role;
GRANT SELECT ON main.finance_daily_revenue, main.customer_history TO finance_role;
-- Loader writes raw only:
GRANT USAGE, INSERT, UPDATE, DELETE ON SCHEMA raw TO loader_role;
```

`dbt` tags (`pii`, `pii_masked`) and `meta.pii=true` mark the restricted models
for cataloging; they are governance metadata, not enforcement.
