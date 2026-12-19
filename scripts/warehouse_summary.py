#!/usr/bin/env python3
"""Print a summary of the DuckDB warehouse for build evidence.

Usage:
    uv run python scripts/warehouse_summary.py
    uv run python scripts/warehouse_summary.py --db path/to/jaffle_shop.duckdb
"""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DB = REPO_ROOT / 'jaffle_shop.duckdb'


def _scalar(con: duckdb.DuckDBPyConnection, sql: str) -> object:
    return con.execute(sql).fetchone()[0]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('--db', type=Path, default=DEFAULT_DB)
    args = parser.parse_args()

    con = duckdb.connect(str(args.db), read_only=True)
    print(f'Warehouse summary: {args.db.name}')

    print('\nRaw load:')
    for table in ('cdc_orders', 'cdc_payments', 'customer_exports'):
        rows = con.execute(
            f'SELECT _batch, COUNT(*) FROM raw.{table} GROUP BY 1 ORDER BY 1'
        ).fetchall()
        for batch, n in rows:
            print(f'  raw.{table:<18} {batch:<8} {n:>6} rows')

    print('\nBuilt models:')
    for model in (
        'stg_cdc_orders',
        'stg_cdc_payments',
        'stg_customers',
        'int_customers_current',
        'customer_history',
        'finance_daily_revenue',
    ):
        n = _scalar(con, f'SELECT COUNT(*) FROM main.{model}')
        print(f'  {model:<24} {n:>6} rows')

    for model in ('orders', 'payments'):
        total, deleted = con.execute(
            f'SELECT COUNT(*), COUNT(*) FILTER (WHERE is_deleted) '
            f'FROM main.{model}'
        ).fetchone()
        print(
            f'  {model:<24} {total:>6} rows '
            f'({total - deleted} live, {deleted} deleted)'
        )

    total, current, closed, customers = con.execute(
        'SELECT COUNT(*), COUNT(*) FILTER (WHERE dbt_valid_to IS NULL), '
        'COUNT(*) FILTER (WHERE dbt_valid_to IS NOT NULL), '
        'COUNT(DISTINCT id) '
        'FROM snapshots.customers_snapshot'
    ).fetchone()
    print(
        f'  {"customers_snapshot":<24} {total:>6} rows '
        f'({current} current, {closed} closed; {customers} customers)'
    )

    min_d, max_d = con.execute(
        'SELECT MIN(order_date), MAX(order_date) '
        'FROM main.finance_daily_revenue'
    ).fetchone()
    print(f'  finance_daily_revenue dates: {min_d} .. {max_d}')

    print('\nFinance reconciliation (orders created 2018-04-10..16):')
    diffs = con.execute(
        """
        WITH mart AS (
            SELECT * FROM main.finance_daily_revenue
            WHERE order_date BETWEEN DATE '2018-04-10' AND DATE '2018-04-16'
        ),
        finance AS (
            SELECT * FROM main.stg_finance_daily_revenue
        )
        SELECT
            COALESCE(f.order_date, m.order_date) AS order_date,
            COALESCE(f.payment_method, m.payment_method) AS payment_method,
            f.order_count AS finance_orders,
            m.order_count AS mart_orders,
            f.amount AS finance_amount,
            m.amount AS mart_amount
        FROM finance AS f
        FULL OUTER JOIN mart AS m
            ON f.order_date = m.order_date
            AND f.payment_method = m.payment_method
        WHERE f.order_count IS DISTINCT FROM m.order_count
            OR f.amount IS DISTINCT FROM m.amount
        ORDER BY 1, 2
        """
    ).fetchall()
    finance_rows = _scalar(
        con, 'SELECT COUNT(*) FROM main.stg_finance_daily_revenue'
    )
    mart_rows = _scalar(
        con,
        'SELECT COUNT(*) FROM main.finance_daily_revenue '
        "WHERE order_date BETWEEN DATE '2018-04-10' AND DATE '2018-04-16'",
    )
    print(
        f'  finance rows: {finance_rows}, '
        f'mart rows in window: {mart_rows}, '
        f'differing rows: {len(diffs)}'
    )
    if diffs:
        header = (
            f'  {"order_date":<10} {"payment_method":<14} '
            f'{"fin_n":>5} {"mart_n":>6} {"fin_amt":>10} {"mart_amt":>10}'
        )
        print(header)
        for row in diffs:
            order_date, method, f_n, m_n, f_amt, m_amt = row
            print(
                f'  {str(order_date):<10} {method:<14} '
                f'{str(f_n):>5} {str(m_n or "-"):>6} '
                f'{str(f_amt):>10} {str(m_amt or "-"):>10}'
            )
    con.close()
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
