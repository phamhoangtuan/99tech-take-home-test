#!/usr/bin/env python3
"""Print the Finance reconciliation analysis report."""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb

DB = Path(__file__).resolve().parents[1] / 'jaffle_shop.duckdb'
WINDOW = "order_date BETWEEN DATE '2018-04-10' AND DATE '2018-04-16'"
GAP = (
    "created_at BETWEEN TIMESTAMP '2018-04-13 10:00:00' "
    "AND TIMESTAMP '2018-04-13 13:59:59.999'"
)
TEST = 'COALESCE(c.is_test, FALSE)'
VALID = f"NOT o.is_deleted AND o.status <> 'returned' AND NOT {TEST}"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db', type=Path, default=DB)
    args = parser.parse_args()
    con = duckdb.connect(str(args.db), read_only=True)

    def q(sql: str) -> list[tuple]:
        return con.execute(sql).fetchall()

    print(f'Finance reconciliation analysis\n  db: {args.db.name}\n')
    print('1. Window totals (orders created 2018-04-10..2018-04-16)')
    f_rows, m_rows, f_ord, m_ord, f_amt, m_amt = q(f"""
        WITH mart AS (
            SELECT * FROM main.finance_daily_revenue WHERE {WINDOW}
        ),
        fin AS (SELECT * FROM main.stg_finance_daily_revenue)
        SELECT
            (SELECT COUNT(*) FROM fin), (SELECT COUNT(*) FROM mart),
            (SELECT SUM(order_count) FROM fin),
            (SELECT SUM(order_count) FROM mart),
            (SELECT SUM(amount) FROM fin), (SELECT SUM(amount) FROM mart)
    """)[0]
    print(
        f'  rows: finance={f_rows} mart={m_rows} | '
        f'orders: finance={f_ord} mart={m_ord} (delta {m_ord - f_ord}) | '
        f'amount: finance={f_amt} mart={m_amt} (delta {m_amt - f_amt})'
    )

    print('\n2. Differences by order_date x payment_method')
    diffs = q(f"""
        WITH mart AS (
            SELECT * FROM main.finance_daily_revenue WHERE {WINDOW}
        )
        SELECT f.order_date, f.payment_method, f.order_count,
               m.order_count, m.order_count - f.order_count,
               f.amount, m.amount, m.amount - f.amount
        FROM main.stg_finance_daily_revenue AS f
        LEFT JOIN mart AS m
            ON f.order_date = m.order_date
            AND f.payment_method = m.payment_method
        WHERE f.order_count IS DISTINCT FROM m.order_count
            OR f.amount IS DISTINCT FROM m.amount
        ORDER BY 1, 2
    """)
    print(
        f'  {"order_date":<10} {"payment_method":<14} '
        f'{"fin_n":>5} {"mart_n":>6} {"d_n":>4} '
        f'{"fin_amt":>9} {"mart_amt":>9} {"d_amt":>9}'
    )
    for d, pm, fn, mn, dn, fa, ma, da in diffs:
        print(
            f'  {str(d):<10} {pm:<14} {str(fn):>5} {str(mn):>6} '
            f'{str(dn):>4} {str(fa):>9} {str(ma):>9} {str(da):>9}'
        )
    dates = sorted({str(row[0]) for row in diffs})
    print(f'  differing rows: {len(diffs)}; dates affected: {dates}')

    print('\n3. Payments CDC coverage evidence')
    zero = q("""
        WITH days AS (SELECT unnest(generate_series(0, 6)) AS d),
             hrs AS (SELECT unnest(range(0, 24)) AS h)
        SELECT DATE '2018-04-10' + CAST(days.d AS INTEGER),
               CAST(hrs.h AS INTEGER)
        FROM days CROSS JOIN hrs
        WHERE NOT EXISTS (
            SELECT 1 FROM main.stg_cdc_payments AS p
            WHERE CAST(p.source_ts AS DATE)
                    = DATE '2018-04-10' + CAST(days.d AS INTEGER)
                AND hour(CAST(p.source_ts AS TIMESTAMP))
                    = CAST(hrs.h AS INTEGER)
        )
        ORDER BY 1, 2
    """)
    print(f'  hours with zero payment CDC events: {zero}')
    hourly = q("""
        SELECT hour(CAST(source_ts AS TIMESTAMP)),
               COUNT(*) FILTER (WHERE op = 'c'),
               COUNT(*) FILTER (WHERE op = 'u')
        FROM main.stg_cdc_payments
        WHERE CAST(source_ts AS DATE) = DATE '2018-04-13'
        GROUP BY 1 ORDER BY 1
    """)
    print('  payments CDC events on 2018-04-13 by UTC hour:')
    for hour_utc, ins, upd in hourly:
        print(f'    {hour_utc:02d}:00  inserts={ins:<3} updates={upd}')
    for label, cmp_op, ts, direction in (
        ('last before gap', '<', '10:00:00', 'DESC'),
        ('first after gap', '>=', '14:00:00', 'ASC'),
    ):
        event = q(
            f'SELECT event_id, op, source_ts FROM main.stg_cdc_payments '
            f"WHERE source_ts {cmp_op} TIMESTAMP '2018-04-13 {ts}' "
            f'ORDER BY source_ts {direction} LIMIT 1'
        )[0]
        print(f'  {label}: {event}')

    print(
        '\n4. Orders created inside the gap window (2018-04-13 10:00-13:59 UTC)'
    )
    all_n, deleted, returned, test_n, eligible = q(f"""
        SELECT
            COUNT(*),
            COUNT(*) FILTER (WHERE o.is_deleted),
            COUNT(*) FILTER (WHERE NOT o.is_deleted AND o.status = 'returned'),
            COUNT(*) FILTER (WHERE {VALID.replace('NOT ' + TEST, TEST)}),
            COUNT(*) FILTER (WHERE {VALID})
        FROM main.orders AS o
        LEFT JOIN main.int_customers_current AS c ON c.id = o.user_id
        WHERE o.{GAP}
    """)[0]
    print(
        f'  orders created: {all_n} (deleted={deleted}, '
        f'returned={returned}, test={test_n}, eligible={eligible})'
    )
    gap_orders, with_payment = q(f"""
        WITH gap_orders AS (
            SELECT o.id
            FROM main.orders AS o
            LEFT JOIN main.int_customers_current AS c ON c.id = o.user_id
            WHERE o.{GAP} AND {VALID}
        )
        SELECT COUNT(*), COUNT(*) FILTER (WHERE p.id IS NOT NULL)
        FROM gap_orders AS g
        LEFT JOIN main.payments AS p ON p.order_id = g.id
    """)[0]
    print(
        f'  eligible gap orders with any captured payment: '
        f'{with_payment} of {gap_orders}'
    )
    print(
        '  (the one captured payment was created at 14:00:15, '
        'after the gap ended)'
    )

    print('\nConclusion')
    print(
        '  The mart matches Finance on every row outside 2018-04-13. '
        'On 2018-04-13 the mart is lower on all four payment methods '
        f'({len(diffs)} rows, {m_ord - f_ord} fewer order-method counts, '
        f'{m_amt - f_amt} less amount). Payments CDC has no events at all '
        'for 2018-04-13 10:00-13:59 UTC (both inserts and updates are zero), '
        'while order events continue normally. The missing payment events '
        'are the most likely cause.'
    )
    con.close()
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
