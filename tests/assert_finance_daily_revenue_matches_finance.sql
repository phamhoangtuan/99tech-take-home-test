-- Reconciles the daily revenue mart against Finance's reference pull for
-- orders created 2018-04-10..2018-04-16. Returns any differing row that is
-- not explained by the documented CDC gap.
--
-- Known difference: payments CDC has no events on 2018-04-13 between 10:00
-- and 13:59 UTC, so the mart is lower than Finance for that date. Only
-- under-counts on 2018-04-13 are tolerated; any other difference fails.
--
-- The check only runs once orders from the whole reference period have
-- landed (a partial load such as batch 1 only returns no rows).

WITH finance AS (

    SELECT * FROM {{ ref('stg_finance_daily_revenue') }}

),

mart AS (

    SELECT *
    FROM {{ ref('finance_daily_revenue') }}
    WHERE order_date BETWEEN DATE '2018-04-10' AND DATE '2018-04-16'

),

period_loaded AS (

    SELECT
        MAX(CAST(created_at AS DATE)) >= (
            SELECT MAX(finance.order_date) FROM finance
        ) AS is_loaded
    FROM {{ ref('orders') }}

),

diffs AS (

    SELECT
        finance.order_count AS finance_order_count,
        mart.order_count AS mart_order_count,
        finance.amount AS finance_amount,
        mart.amount AS mart_amount,
        COALESCE(finance.order_date, mart.order_date) AS order_date,
        COALESCE(finance.payment_method, mart.payment_method) AS payment_method
    FROM finance
    FULL OUTER JOIN mart
        ON
            finance.order_date = mart.order_date
            AND finance.payment_method = mart.payment_method
    WHERE
        finance.order_count IS DISTINCT FROM mart.order_count
        OR finance.amount IS DISTINCT FROM mart.amount

)

SELECT diffs.*
FROM diffs
CROSS JOIN period_loaded
WHERE
    period_loaded.is_loaded
    AND (
        diffs.order_date <> DATE '2018-04-13'
        OR COALESCE(diffs.mart_order_count, 0) > diffs.finance_order_count
        OR COALESCE(diffs.mart_amount, 0) > diffs.finance_amount
    )
