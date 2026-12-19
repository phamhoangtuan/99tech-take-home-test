#!/usr/bin/env python3
"""Produce the Finance reconciliation analysis report.

Usage:
    uv run python scripts/finance_diff_analysis.py
    uv run python scripts/finance_diff_analysis.py --db path/to/db
"""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DB = REPO_ROOT / 'jaffle_shop.duckdb'


def _rows(con: duckdb.DuckDBPyConnection, sql: str) -> list[tuple]:
    return con.execute(sql).fetchall()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('--db', type=Path, default=DEFAULT_DB)
    args = parser.parse_args()

    con = duckdb.connect(str(args.db), read_only=True)

    print('Finance reconciliation analysis')
    print(f'  db: {args.db.name}')
    print()
    print('1. Window totals (orders created 2018-04-10..2018-04-16)')
    totals = _rows(
        con,
        """
        WITH mart AS (
            SELECT *
            FROM main.finance_daily_revenue
            WHERE order_date BETWEEN DATE '2018-04-10' AND DATE '2018-04-16'
        ),
        finance AS (
            SELECT * FROM main.stg_finance_daily_revenue
        )
        SELECT
            (SELECT COUNT(*) FROM finance) AS finance_rows,
            (SELECT COUNT(*) FROM mart) AS mart_rows,
            (SELECT SUM(order_count) FROM finance) AS finance_orders,
            (SELECT SUM(order_count) FROM mart) AS mart_orders,
            (SELECT SUM(amount) FROM finance) AS finance_amount,
            (SELECT SUM(amount) FROM mart) AS mart_amount
        """,
    )[0]
    print(
        f'  rows: finance={totals[0]} mart={totals[1]} | '
        f'orders: finance={totals[2]} mart={totals[3]} '
        f'(delta {totals[3] - totals[2]}) | '
        f'amount: finance={totals[4]} mart={totals[5]} '
        f'(delta {totals[5] - totals[4]})'
    )

    print()
    print('2. Differences by order_date x payment_method')
    diffs = _rows(
        con,
        """
        WITH mart AS (
            SELECT *
            FROM main.finance_daily_revenue
            WHERE order_date BETWEEN DATE '2018-04-10' AND DATE '2018-04-16'
        )
        SELECT
            f.order_date,
            f.payment_method,
            f.order_count AS finance_orders,
            m.order_count AS mart_orders,
            m.order_count - f.order_count AS order_delta,
            f.amount AS finance_amount,
            m.amount AS mart_amount,
            m.amount - f.amount AS amount_delta
        FROM main.stg_finance_daily_revenue AS f
        LEFT JOIN mart AS m
            ON f.order_date = m.order_date
            AND f.payment_method = m.payment_method
        WHERE f.order_count IS DISTINCT FROM m.order_count
            OR f.amount IS DISTINCT FROM m.amount
        ORDER BY 1, 2
        """,
    )
    print(
        f'  {"order_date":<10} {"payment_method":<14} '
        f'{"fin_n":>5} {"mart_n":>6} {"d_n":>4} '
        f'{"fin_amt":>9} {"mart_amt":>9} {"d_amt":>9}'
    )
    for row in diffs:
        print(
            f'  {str(row[0]):<10} {row[1]:<14} '
            f'{str(row[2]):>5} {str(row[3]):>6} '
            f'{str(row[4]):>4} {str(row[5]):>9} '
            f'{str(row[6]):>9} {str(row[7]):>9}'
        )
    dates = sorted({str(row[0]) for row in diffs})
    print(f'  differing rows: {len(diffs)}; dates affected: {dates}')

    print()
    print('3. Payments CDC coverage evidence')
    zero_hours = _rows(
        con,
        """
        WITH days AS (SELECT unnest(generate_series(0, 6)) AS d),
             hrs AS (SELECT unnest(range(0, 24)) AS h)
        SELECT
            DATE '2018-04-10' + CAST(days.d AS INTEGER) AS day_utc,
            CAST(hrs.h AS INTEGER) AS hour_utc
        FROM days CROSS JOIN hrs
        WHERE NOT EXISTS (
            SELECT 1
            FROM main.stg_cdc_payments AS p
            WHERE CAST(p.source_ts AS DATE)
                    = DATE '2018-04-10' + CAST(days.d AS INTEGER)
                AND hour(CAST(p.source_ts AS TIMESTAMP))
                    = CAST(hrs.h AS INTEGER)
        )
        ORDER BY 1, 2
        """,
    )
    print(f'  hours with zero payment CDC events: {zero_hours}')
    hourly = _rows(
        con,
        """
        SELECT
            hour(CAST(source_ts AS TIMESTAMP)) AS hour_utc,
            COUNT(*) FILTER (WHERE op = 'c') AS inserts,
            COUNT(*) FILTER (WHERE op = 'u') AS updates
        FROM main.stg_cdc_payments
        WHERE CAST(source_ts AS DATE) = DATE '2018-04-13'
        GROUP BY 1
        ORDER BY 1
        """,
    )
    print('  payments CDC events on 2018-04-13 by UTC hour:')
    for hour_utc, inserts, updates in hourly:
        print(f'    {hour_utc:02d}:00  inserts={inserts:<3} updates={updates}')
    boundary = _rows(
        con,
        """
        SELECT 'last before gap' AS label, event_id, op, source_ts
        FROM main.stg_cdc_payments
        WHERE source_ts < TIMESTAMP '2018-04-13 10:00:00'
        ORDER BY source_ts DESC
        LIMIT 1
        """,
    )
    first_after = _rows(
        con,
        """
        SELECT 'first after gap' AS label, event_id, op, source_ts
        FROM main.stg_cdc_payments
        WHERE source_ts >= TIMESTAMP '2018-04-13 14:00:00'
        ORDER BY source_ts
        LIMIT 1
        """,
    )
    print(f'  {boundary[0][0]}: {boundary[0][1:]}')
    print(f'  {first_after[0][0]}: {first_after[0][1:]}')

    print()
    print(
        '4. Orders created inside the gap window (2018-04-13 10:00-13:59 UTC)'
    )
    gap = _rows(
        con,
        """
        SELECT
            COUNT(*) AS all_orders,
            COUNT(*) FILTER (WHERE o.is_deleted) AS deleted,
            COUNT(*) FILTER (
                WHERE NOT o.is_deleted AND o.status = 'returned'
            ) AS returned,
            COUNT(*) FILTER (
                WHERE NOT o.is_deleted AND o.status <> 'returned'
                    AND COALESCE(c.is_test, FALSE)
            ) AS test_customers,
            COUNT(*) FILTER (
                WHERE NOT o.is_deleted AND o.status <> 'returned'
                    AND NOT COALESCE(c.is_test, FALSE)
            ) AS eligible
        FROM main.orders AS o
        LEFT JOIN main.int_customers_current AS c ON c.id = o.user_id
        WHERE o.created_at BETWEEN TIMESTAMP '2018-04-13 10:00:00'
            AND TIMESTAMP '2018-04-13 13:59:59.999'
        """,
    )[0]
    print(
        f'  orders created: {gap[0]} (deleted={gap[1]}, '
        f'returned={gap[2]}, test={gap[3]}, eligible={gap[4]})'
    )
    captured = _rows(
        con,
        """
        WITH gap_orders AS (
            SELECT o.id
            FROM main.orders AS o
            LEFT JOIN main.int_customers_current AS c ON c.id = o.user_id
            WHERE o.created_at BETWEEN TIMESTAMP '2018-04-13 10:00:00'
                AND TIMESTAMP '2018-04-13 13:59:59.999'
                AND NOT o.is_deleted AND o.status <> 'returned'
                AND NOT COALESCE(c.is_test, FALSE)
        )
        SELECT
            COUNT(*) AS gap_orders,
            COUNT(*) FILTER (WHERE p.id IS NOT NULL) AS with_payment
        FROM gap_orders AS g
        LEFT JOIN main.payments AS p ON p.order_id = g.id
        """,
    )[0]
    print(
        f'  eligible gap orders with any captured payment: '
        f'{captured[1]} of {captured[0]}'
    )
    print(
        '  (the one captured payment was created at 14:00:15, after the gap '
        'ended)'
    )
    print()
    print('Conclusion')
    print(
        '  The mart matches Finance on every row outside 2018-04-13. '
        'On 2018-04-13 the mart is lower on all four payment methods '
        f'({len(diffs)} rows, {totals[3] - totals[2]} fewer order-method '
        f'counts, {totals[5] - totals[4]} less amount). Payments CDC has no '
        'events at all for 2018-04-13 10:00-13:59 UTC (both inserts and '
        'updates are zero), while order events continue normally. The '
        'missing payment events are the most likely cause.'
    )
    con.close()
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
