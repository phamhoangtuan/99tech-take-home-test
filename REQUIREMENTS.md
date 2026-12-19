# Take-Home Test

## Context

Jaffle Shop is a fictional online store. Its app database is PostgreSQL. A CDC pipeline (Debezium to Kafka) lands every change in the `orders` and `payments` tables into the warehouse as raw events. A full export of `customers` also lands once a day.

Finance reads revenue from the warehouse. Your job is to build a dbt project that turns the raw events into trusted models.

We care most about **how you configure your dbt models** and **how you transform the data**. The project structure is your call.

## Data

All files are in `data/`. All timestamps are UTC.

The raw data arrives in two batches, like two runs of the pipeline:

| File | What it is |
| --- | --- |
| `batch_1/cdc_orders.csv`, `batch_1/cdc_payments.csv` | CDC events that landed up to 13 Apr 2018, starting with a full snapshot on 9 Apr |
| `batch_2/cdc_orders.csv`, `batch_2/cdc_payments.csv` | CDC events that landed from 14 Apr 2018. Append these to batch 1. |
| `batch_1/customers.csv`, `batch_2/customers.csv` | Full daily export of the customer table. Each one replaces the previous one. |
| `finance_daily_revenue.csv` | Daily revenue Finance pulled directly from the app database for orders created 10 to 16 Apr. Treat it as the truth. |

### CDC columns

| Column | Meaning |
| --- | --- |
| `event_id` | ID of the CDC event |
| `kafka_offset` | Kafka offset of the event |
| `op` | `r` = snapshot read, `c` = insert, `u` = update, `d` = delete |
| `lsn` | Position of the change in the database log. Higher = later. |
| `source_ts` | When the change happened in the database |
| `ingested_at` | When the event landed in the warehouse |
| Other columns | Row values after the change. Empty for deletes, except `id`. |

### Source table notes

- `orders.status`: `placed`, `shipped`, `completed`, `return_pending`, `returned`
- `payments.status`: `pending`, `success`, `failed`
- `payments.amount` is in cents
- The source team added a `payments.gateway` column during the week
- `customers` includes name, email and phone. Test accounts have `is_test = true`.

### How Finance builds `finance_daily_revenue.csv`

- Grouped by UTC date of the order's `created_at` and by payment method
- Only payments whose current status is `success`
- Excludes orders whose current status is `returned`, deleted orders, and orders from test customers
- `order_count` = distinct orders, `amount` = sum of payments in dollars

## Tasks

### 1. Set up
Create a dbt project with any adapter (DuckDB is easiest, BigQuery sandbox also works). Load the raw files however you like, but load batch 2 only after you have built on batch 1.

### 2. Models
Build the models you think a production project needs, from raw events to a mart Finance can use. At minimum:

- Current-state `orders` and `payments`: one row per record, showing its latest state in the app database.
- Customer details with history of changes.
- Daily revenue by order date and payment method, using Finance's rules.

### 3. Incremental loading
The current-state models must be incremental. After building on batch 1, loading batch 2 and building again, the results must equal a full refresh on all the data. Show that they do.

### 4. Tests
Add the tests you would want in production. Include a test that compares your daily revenue with `finance_daily_revenue.csv`.

### 5. PII
Customer name, email and phone are PII. Show how you handle them.

### 6. Short write-up (README)
- How you structured the project, and why
- Your incremental approach, and what could break it
- Every difference between your numbers and Finance's, and the most likely cause
- What you would add next with more time

## What to send

A Git repo:

1. Your dbt project and any loading scripts
2. Your README with the write-up and how to run it
3. The output of your build after batch 1 and after batch 2

## Notes

- State any assumption you make, and carry on.
- AI tools are allowed. You must be able to explain every line you send.
- We will go through your project together in the next interview.
- See `NOTICE.md` for where the data comes from.
