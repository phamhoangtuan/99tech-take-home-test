#!/usr/bin/env python3
"""Print warehouse row counts and the Finance reconciliation summary."""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb

DB = Path(__file__).resolve().parents[1] / 'jaffle_shop.duckdb'
WINDOW = "order_date BETWEEN DATE '2018-04-10' AND DATE '2018-04-16'"
MODELS = (
    'stg_cdc_orders',
    'stg_cdc_payments',
    'stg_customers',
    'int_customers_current',
    'customer_history',
    'finance_daily_revenue',
)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db', type=Path, default=DB)
    args = parser.parse_args()
    con = duckdb.connect(str(args.db), read_only=True)
    q = lambda sql: con.execute(sql).fetchall()  # noqa: E731
    one = lambda sql: q(sql)[0][0]  # noqa: E731

    print(f'Warehouse summary: {args.db.name}\n\nRaw load:')
    for table in ('cdc_orders', 'cdc_payments', 'customer_exports'):
        sql = f'SELECT _batch, COUNT(*) FROM raw.{table} GROUP BY 1 ORDER BY 1'
        for batch, n in q(sql):
            print(f'  raw.{table:<18} {batch:<8} {n:>6} rows')

    print('\nBuilt models:')
    for model in MODELS:
        n = one(f'SELECT COUNT(*) FROM main.{model}')
        print(f'  {model:<24} {n:>6} rows')
    for model in ('orders', 'payments'):
        total, deleted = q(
            f'SELECT COUNT(*), COUNT(*) FILTER (WHERE is_deleted) '
            f'FROM main.{model}'
        )[0]
        print(
            f'  {model:<24} {total:>6} rows '
            f'({total - deleted} live, {deleted} deleted)'
        )
    total, cur, closed, cust = q(
        'SELECT COUNT(*), COUNT(*) FILTER (WHERE dbt_valid_to IS NULL), '
        'COUNT(*) FILTER (WHERE dbt_valid_to IS NOT NULL), '
        'COUNT(DISTINCT id) FROM snapshots.customers_snapshot'
    )[0]
    print(
        f'  {"customers_snapshot":<24} {total:>6} rows '
        f'({cur} current, {closed} closed; {cust} customers)'
    )
    lo, hi = q(
        'SELECT MIN(order_date), MAX(order_date) '
        'FROM main.finance_daily_revenue'
    )[0]
    print(f'  finance_daily_revenue dates: {lo} .. {hi}')

    print('\nFinance reconciliation (orders created 2018-04-10..16):')
    diffs = q(
        f"""
        SELECT
            COALESCE(f.order_date, m.order_date),
            COALESCE(f.payment_method, m.payment_method),
            f.order_count, m.order_count, f.amount, m.amount
        FROM main.stg_finance_daily_revenue AS f
        FULL OUTER JOIN (
            SELECT * FROM main.finance_daily_revenue WHERE {WINDOW}
        ) AS m USING (order_date, payment_method)
        WHERE f.order_count IS DISTINCT FROM m.order_count
            OR f.amount IS DISTINCT FROM m.amount
        ORDER BY 1, 2
        """
    )
    fin_rows = one('SELECT COUNT(*) FROM main.stg_finance_daily_revenue')
    mart_rows = one(
        f'SELECT COUNT(*) FROM main.finance_daily_revenue WHERE {WINDOW}'
    )
    print(
        f'  finance rows: {fin_rows}, mart rows in window: {mart_rows}, '
        f'differing rows: {len(diffs)}'
    )
    if diffs:
        print(
            f'  {"order_date":<10} {"payment_method":<14} '
            f'{"fin_n":>5} {"mart_n":>6} {"fin_amt":>10} {"mart_amt":>10}'
        )
        for day, method, f_n, m_n, f_amt, m_amt in diffs:
            print(
                f'  {str(day):<10} {method:<14} '
                f'{str(f_n):>5} {str(m_n or "-"):>6} '
                f'{str(f_amt):>10} {str(m_amt or "-"):>10}'
            )
    con.close()
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
