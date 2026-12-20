#!/usr/bin/env python3
"""Jaffle Shop ops CLI: load, backfill, query, reports, gap health, compare.

Usage:
    ops.py load batch_1|batch_2|finance
    ops.py backfill --table cdc_orders|cdc_payments --file FILE [--batch L]
    ops.py query [SQL] [--tables | --table NAME] [--limit N]
    ops.py summary
    ops.py finance-report
    ops.py cdc-health [--as-of YYYY-MM-DD] [--min-daily-events N]
    ops.py compare --incremental-db DB --full-refresh-db DB [--tables ...]

All commands accept --db (default repo/jaffle_shop.duckdb); everything except
load/backfill opens the database read-only.
"""

from __future__ import annotations

import argparse
import sys
from contextlib import contextmanager
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
DATA, DB = ROOT / 'data', ROOT / 'jaffle_shop.duckdb'
SEEDS = ROOT / 'seeds' / 'known_cdc_gaps.csv'
BATCHES = ('batch_1', 'batch_2')
PREFIX = ('event_id', 'kafka_offset', 'op', 'lsn', 'source_ts', 'ingested_at')
TABLES = {
    'cdc_orders': (
        PREFIX + ('id', 'user_id', 'status', 'created_at', 'updated_at'),
        set(),
        'cdc_orders.csv',
    ),
    'cdc_payments': (
        PREFIX
        + (
            'id',
            'order_id',
            'payment_method',
            'amount',
            'status',
            'created_at',
            'updated_at',
            'gateway',
        ),
        {'gateway'},
        'cdc_payments.csv',
    ),
    'customer_exports': (
        (
            'id',
            'first_name',
            'last_name',
            'email',
            'phone',
            'created_at',
            'updated_at',
            'is_test',
        ),
        set(),
        'customers.csv',
    ),
}
FINANCE = (
    'finance_daily_revenue',
    ('order_date', 'payment_method', 'order_count', 'amount'),
    'finance_daily_revenue.csv',
)


# --------------------------------------------------------------- loading
def _quote(cols: tuple[str, ...]) -> str:
    return ', '.join(f'"{c}"' for c in cols)


def _rel(path: Path) -> str:
    return (
        str(path.relative_to(ROOT)) if path.is_relative_to(ROOT) else str(path)
    )


def _select_list(csv_cols, expected, optional, path) -> str:
    missing = [c for c in expected if c not in csv_cols and c not in optional]
    extra = [c for c in csv_cols if c not in expected]
    if missing or extra:
        raise ValueError(
            f'{path.name}: unexpected header. '
            f'missing={missing}, unexpected={extra}'
        )
    return ', '.join(
        f'"{c}"' if c in csv_cols else f'CAST(NULL AS VARCHAR) AS "{c}"'
        for c in expected
    )


def _csv_select(con, path, expected, optional):
    if not path.exists():
        raise FileNotFoundError(path)
    rows = con.execute(
        'DESCRIBE SELECT * FROM read_csv(?, header=true, all_varchar=true)',
        [str(path)],
    ).fetchall()
    cols = [r[0] for r in rows]
    return _select_list(cols, expected, optional, path), cols


@contextmanager
def _tx(con):
    con.execute('BEGIN TRANSACTION')
    try:
        yield
        con.execute('COMMIT')
    except Exception:
        con.execute('ROLLBACK')
        raise


def _create_tables(con) -> None:
    con.execute('CREATE SCHEMA IF NOT EXISTS raw')
    for table, (cols, _, _) in TABLES.items():
        defs = ', '.join(f'"{c}" VARCHAR' for c in cols)
        con.execute(
            f'CREATE TABLE IF NOT EXISTS raw.{table} '
            '(_batch VARCHAR NOT NULL, _loaded_at TIMESTAMPTZ NOT NULL, '
            f'{defs})'
        )
    defs = ', '.join(f'"{c}" VARCHAR' for c in FINANCE[1])
    con.execute(f'CREATE TABLE IF NOT EXISTS raw.{FINANCE[0]} ({defs})')


def _batch_table(con, table, path, batch, loaded_at) -> None:
    expected, optional, _ = TABLES[table]
    select_list, cols = _csv_select(con, path, expected, optional)
    con.execute(f'DELETE FROM raw.{table} WHERE _batch = ?', [batch])
    con.execute(
        f'INSERT INTO raw.{table} (_batch, _loaded_at, {_quote(expected)}) '
        f'SELECT ?, ?, {select_list} '
        'FROM read_csv(?, header=true, all_varchar=true)',
        [batch, loaded_at, str(path)],
    )
    rows = con.execute(
        f'SELECT COUNT(*) FROM raw.{table} WHERE _batch = ?', [batch]
    ).fetchone()[0]
    skipped = [c for c in expected if c not in cols]
    suffix = (
        f' (filled NULL for new column(s): {", ".join(skipped)})'
        if skipped
        else ''
    )
    print(f'  raw.{table:<22} +{rows:>5} rows from {_rel(path)}{suffix}')


def load_batch(con, batch: str, batch_dir: Path) -> None:
    if (
        batch == 'batch_2'
        and not con.execute(
            "SELECT COUNT(*) FROM raw.cdc_orders WHERE _batch = 'batch_1'"
        ).fetchone()[0]
    ):
        raise RuntimeError(
            'Refusing to load batch_2 before batch_1: load batch_1 '
            'and build the dbt models on it first.'
        )
    loaded_at = datetime.now(UTC)
    print(f'Loading {batch} from {_rel(batch_dir)} at {loaded_at.isoformat()}')
    with _tx(con):
        for table, (_, _, filename) in TABLES.items():
            _batch_table(con, table, batch_dir / filename, batch, loaded_at)


def load_backfill(con, table: str, path: Path, batch: str) -> None:
    if table not in ('cdc_orders', 'cdc_payments'):
        raise ValueError(
            f'Backfill supports cdc_orders or cdc_payments, got {table}'
        )
    loaded_at = datetime.now(UTC)
    print(f'Backfilling raw.{table} from {_rel(path)} as {batch}')
    with _tx(con):
        _batch_table(con, table, path, batch, loaded_at)


def load_finance(con, path: Path) -> None:
    loaded_at = datetime.now(UTC)
    print(f'Loading Finance reference from {_rel(path)}')
    table, expected, _ = FINANCE
    select_list, _ = _csv_select(con, path, expected, set())
    with _tx(con):
        con.execute(f'DELETE FROM raw.{table}')
        con.execute(
            f'INSERT INTO raw.{table} ({_quote(expected)}) '
            f'SELECT {select_list} '
            'FROM read_csv(?, header=true, all_varchar=true)',
            [str(path)],
        )
    rows = con.execute(f'SELECT COUNT(*) FROM raw.{table}').fetchone()[0]
    print(f'  raw.{table} {rows:>5} rows (loaded {loaded_at.isoformat()})')


def print_summary(con) -> None:
    print('\nRaw schema summary:')
    for table in TABLES:
        rows = con.execute(
            f'SELECT _batch, _loaded_at, COUNT(*) FROM raw.{table} '
            'GROUP BY ALL ORDER BY 1'
        ).fetchall()
        for batch, loaded_at, n in rows:
            print(
                f'  raw.{table:<18} {batch:<8} {n:>5} rows  '
                f'(loaded_at {loaded_at})'
            )
    n = con.execute(
        'SELECT COUNT(*) FROM raw.finance_daily_revenue'
    ).fetchone()[0]
    if n:
        print(f'  raw.finance_daily_revenue      {n:>5} rows')


# ----------------------------------------------------------- read-only ops
def _read_db(path: Path):
    return duckdb.connect(str(path), read_only=True)


def _finance_diffs(con) -> list[tuple]:
    return con.execute(
        """
        WITH mart AS (
            SELECT * FROM main.finance_daily_revenue
            WHERE order_date BETWEEN (SELECT MIN(order_date)
                    FROM main.stg_finance_daily_revenue)
                AND (SELECT MAX(order_date) FROM main.stg_finance_daily_revenue)
        )
        SELECT COALESCE(f.order_date, m.order_date),
               COALESCE(f.payment_method, m.payment_method),
               f.order_count, m.order_count, f.amount, m.amount
        FROM main.stg_finance_daily_revenue f
        FULL OUTER JOIN mart m USING (order_date, payment_method)
        WHERE f.order_count IS DISTINCT FROM m.order_count
            OR f.amount IS DISTINCT FROM m.amount
        ORDER BY 1, 2
        """
    ).fetchall()


def cmd_query(args) -> int:
    con = _read_db(args.db)
    try:
        if args.tables:
            con.sql(
                'SELECT table_schema, table_name, table_type '
                'FROM information_schema.tables '
                'WHERE table_schema NOT IN '
                "('information_schema', 'pg_catalog') "
                'ORDER BY 1, 2'
            ).show(max_rows=200)
        elif args.table:
            name = args.table if '.' in args.table else f'main.{args.table}'
            if not all(p.replace('_', '').isalnum() for p in name.split('.')):
                raise SystemExit(f'Invalid table name: {args.table}')
            con.sql(f'SELECT * FROM {name} LIMIT {args.limit}').show(
                max_rows=args.limit
            )
        elif args.sql:
            con.sql(args.sql).show(max_rows=args.limit)
        else:
            return 1
    finally:
        con.close()
    return 0


def cmd_summary(args) -> int:
    con = _read_db(args.db)
    one = lambda sql: con.execute(sql).fetchone()  # noqa: E731
    print(f'Warehouse summary: {args.db.name}\n\nRaw load:')
    for table in TABLES:
        for batch, n in con.execute(
            f'SELECT _batch, COUNT(*) FROM raw.{table} GROUP BY 1 ORDER BY 1'
        ).fetchall():
            print(f'  raw.{table:<18} {batch:<8} {n:>6} rows')
    print('\nBuilt models:')
    for model, n in [
        (m, one(f'SELECT COUNT(*) FROM main.{m}')[0])
        for m in (
            'stg_cdc_orders',
            'stg_cdc_payments',
            'stg_customers',
            'int_customers_current',
            'customer_history',
            'finance_daily_revenue',
        )
    ]:
        print(f'  {model:<24} {n:>6} rows')
    for model in ('orders', 'payments'):
        total, deleted = one(
            'SELECT COUNT(*), COUNT(*) FILTER (WHERE is_deleted) '
            f'FROM main.{model}'
        )
        print(
            f'  {model:<24} {total:>6} rows '
            f'({total - deleted} live, {deleted} deleted)'
        )
    total, cur, closed, cust = one(
        'SELECT COUNT(*), COUNT(*) FILTER (WHERE dbt_valid_to IS NULL), '
        'COUNT(*) FILTER (WHERE dbt_valid_to IS NOT NULL), COUNT(DISTINCT id) '
        'FROM snapshots.customers_snapshot'
    )
    print(
        f'  {"customers_snapshot":<24} {total:>6} rows '
        f'({cur} current, {closed} closed; {cust} customers)'
    )
    lo, hi = one(
        'SELECT MIN(order_date), MAX(order_date) '
        'FROM main.finance_daily_revenue'
    )
    print(f'  finance_daily_revenue dates: {lo} .. {hi}')
    print('\nFinance reconciliation (orders created 2018-04-10..16):')
    diffs = _finance_diffs(con)
    fin_n, mart_n = one(
        'SELECT (SELECT COUNT(*) FROM main.stg_finance_daily_revenue), '
        '(SELECT COUNT(*) FROM main.finance_daily_revenue WHERE order_date '
        'BETWEEN (SELECT MIN(order_date) FROM main.stg_finance_daily_revenue) '
        'AND (SELECT MAX(order_date) FROM main.stg_finance_daily_revenue))'
    )
    print(
        f'  finance rows: {fin_n}, mart rows in window: {mart_n}, '
        f'differing rows: {len(diffs)}'
    )
    if diffs:
        print(
            f'  {"order_date":<10} {"payment_method":<14} {"fin_n":>5} '
            f'{"mart_n":>6} {"fin_amt":>10} {"mart_amt":>10}'
        )
    for d, pm, fn, mn, fa, ma in diffs:
        print(
            f'  {str(d):<10} {pm:<14} {str(fn):>5} {str(mn or "-"):>6} '
            f'{str(fa):>10} {str(ma or "-"):>10}'
        )
    con.close()
    return 0


def cmd_finance_report(args) -> int:
    con = _read_db(args.db)
    q = lambda sql: con.execute(sql).fetchall()  # noqa: E731
    diffs = _finance_diffs(con)
    f_n, m_n, f_o, m_o, f_a, m_a = q(
        """
        WITH mart AS (
            SELECT * FROM main.finance_daily_revenue
            WHERE order_date BETWEEN DATE '2018-04-10' AND DATE '2018-04-16'
        ), fin AS (SELECT * FROM main.stg_finance_daily_revenue)
        SELECT (SELECT COUNT(*) FROM fin), (SELECT COUNT(*) FROM mart),
               (SELECT SUM(order_count) FROM fin),
               (SELECT SUM(order_count) FROM mart),
               (SELECT SUM(amount) FROM fin), (SELECT SUM(amount) FROM mart)
        """
    )[0]
    zero = q(
        """
        WITH days AS (SELECT UNNEST(GENERATE_SERIES(0, 6)) AS d),
             hrs AS (SELECT UNNEST(RANGE(0, 24)) AS h)
        SELECT CAST(DATE '2018-04-10' + CAST(days.d AS INTEGER) AS VARCHAR)
            || ' ' || LPAD(CAST(hrs.h AS VARCHAR), 2, '0') || ':00'
        FROM days CROSS JOIN hrs
        WHERE NOT EXISTS (
            SELECT 1 FROM main.stg_cdc_payments p
            WHERE CAST(p.source_ts AS DATE) = DATE '2018-04-10'
                + CAST(days.d AS INTEGER)
                AND HOUR(CAST(p.source_ts AS TIMESTAMP))
                    = CAST(hrs.h AS INTEGER)
        ) ORDER BY 1
        """
    )
    first = q(
        'SELECT event_id, op, source_ts FROM main.stg_cdc_payments '
        "WHERE source_ts < TIMESTAMP '2018-04-13 10:00:00' "
        'ORDER BY source_ts DESC LIMIT 1'
    )
    last = q(
        'SELECT event_id, op, source_ts FROM main.stg_cdc_payments '
        "WHERE source_ts >= TIMESTAMP '2018-04-13 14:00:00' "
        'ORDER BY source_ts LIMIT 1'
    )
    all_n, deleted, returned, test_n, eligible = q(
        """
        SELECT COUNT(*), COUNT(*) FILTER (WHERE o.is_deleted),
               COUNT(*) FILTER (WHERE NOT o.is_deleted
                   AND o.status = 'returned'),
               COUNT(*) FILTER (WHERE NOT o.is_deleted
                   AND o.status <> 'returned'
                   AND COALESCE(c.is_test, FALSE)),
               COUNT(*) FILTER (WHERE NOT o.is_deleted
                   AND o.status <> 'returned'
                   AND NOT COALESCE(c.is_test, FALSE))
        FROM main.orders o LEFT JOIN main.int_customers_current c
            ON c.id = o.user_id
        WHERE o.created_at BETWEEN TIMESTAMP '2018-04-13 10:00:00'
            AND TIMESTAMP '2018-04-13 13:59:59.999'
        """
    )[0]
    gap_orders, captured = q(
        """
        WITH gap_orders AS (
            SELECT o.id FROM main.orders o
            LEFT JOIN main.int_customers_current c ON c.id = o.user_id
            WHERE o.created_at BETWEEN TIMESTAMP '2018-04-13 10:00:00'
                AND TIMESTAMP '2018-04-13 13:59:59.999'
                AND NOT o.is_deleted AND o.status <> 'returned'
                AND NOT COALESCE(c.is_test, FALSE)
        )
        SELECT COUNT(*), COUNT(*) FILTER (WHERE p.id IS NOT NULL)
        FROM gap_orders g LEFT JOIN main.payments p ON p.order_id = g.id
        """
    )[0]
    print(f'Finance reconciliation analysis\n  db: {args.db.name}\n')
    print('1. Totals (orders created 2018-04-10..16)')
    print(
        f'  rows: finance={f_n} mart={m_n}; orders: finance={f_o} '
        f'mart={m_o} (delta {m_o - f_o}); amount: finance={f_a} '
        f'mart={m_a} (delta {m_a - f_a})'
    )
    print('\n2. Differences by order_date x payment_method')
    print(
        f'  {"order_date":<10} {"payment_method":<14} {"fin_n":>5} '
        f'{"mart_n":>6} {"d_n":>4} {"fin_amt":>9} {"mart_amt":>9} {"d_amt":>9}'
    )
    for d, pm, fn, mn, fa, ma in diffs:
        print(
            f'  {str(d):<10} {pm:<14} {str(fn):>5} {str(mn):>6} '
            f'{str((mn or 0) - fn):>4} {str(fa):>9} {str(ma):>9} '
            f'{str((ma or 0) - fa):>9}'
        )
    print(
        f'  differing rows: {len(diffs)}; dates affected: '
        f'{sorted({str(d[0]) for d in diffs})}'
    )
    print('\n3. Payments CDC coverage evidence')
    print(f'  hours with zero payment CDC events: {[r[0] for r in zero]}')
    print(f'  last before gap: {first[0]}')
    print(f'  first after gap: {last[0]}')
    print(
        '\n4. Orders created inside the gap window (2018-04-13 10:00-13:59 UTC)'
    )
    print(
        f'  orders created: {all_n} (deleted={deleted}, returned={returned}, '
        f'test={test_n}, eligible={eligible})'
    )
    print(
        f'  eligible gap orders with any captured payment: '
        f'{captured} of {gap_orders}'
    )
    print('\nConclusion')
    print(
        '  The mart matches Finance on every row outside 2018-04-13. On '
        '2018-04-13 the mart is lower on all four payment methods '
        f'({len(diffs)} rows, {m_o - f_o} fewer order-method counts, '
        f'{m_a - f_a} less amount). Payments CDC has zero events for '
        '2018-04-13 10:00-13:59 UTC while order events continue normally; '
        'the missing payment events are the most likely cause.'
    )
    con.close()
    return 0


# --------------------------------------------------------------- CDC health
STREAMS = {'cdc_orders': 'stg_cdc_orders', 'cdc_payments': 'stg_cdc_payments'}
GAP_SQL = """
WITH active_days AS (
    SELECT CAST(source_ts AS DATE) AS d FROM main.{table}
    GROUP BY 1 HAVING COUNT(*) >= {min_daily}
),
hours AS (
    SELECT h, CAST(h AS DATE) AS d FROM (
        SELECT UNNEST(GENERATE_SERIES(
            DATE_TRUNC('hour', (SELECT MIN(source_ts) FROM main.{table})),
            DATE_TRUNC('hour', (SELECT MAX(source_ts) FROM main.{table})),
            INTERVAL 1 HOUR)) AS h)),
counts AS (
    SELECT DATE_TRUNC('hour', source_ts) AS h, COUNT(*) AS n
    FROM main.{table} GROUP BY 1
)
SELECT hours.h FROM hours
INNER JOIN active_days USING (d)
LEFT JOIN counts ON counts.h = hours.h
WHERE COALESCE(counts.n, 0) = 0 ORDER BY 1
"""


def scan_gaps(db: Path, seeds: Path, as_of: date, min_daily_events: int = 100):
    con = _read_db(db)
    exceptions = con.execute(
        'SELECT stream, CAST(gap_start_utc AS TIMESTAMP), '
        'CAST(gap_end_utc AS TIMESTAMP), CAST(expires_on AS DATE) '
        'FROM read_csv(?, header=true, all_varchar=true)',
        [str(seeds)],
    ).fetchall()
    results = []
    for stream, table in STREAMS.items():
        gaps = con.execute(
            GAP_SQL.format(table=table, min_daily=min_daily_events)
        ).fetchall()
        for (hour,) in gaps:
            matches = [
                exp
                for s, start, end, exp in exceptions
                if s == stream and start <= hour <= end
            ]
            if not matches:
                status, exp = 'UNKNOWN', ''
            elif max(matches) >= as_of:
                status, exp = 'KNOWN_ACTIVE', str(max(matches))
            else:
                status, exp = 'KNOWN_EXPIRED', str(max(matches))
            results.append((stream, hour, status, exp))
    con.close()
    return results


def cmd_cdc_health(args) -> int:
    as_of = args.as_of or datetime.now(UTC).date()
    rows = scan_gaps(args.db, args.seeds, as_of, args.min_daily_events)
    if not rows:
        print('No CDC gaps detected')
        return 0
    print(f'CDC gaps (as of {as_of}):')
    for stream, hour, status, exp in rows:
        print(
            f'  {stream:<14} {hour:%Y-%m-%d %H:%M}  '
            f'{status:<13} expires={exp or "-"}'
        )
    alerts = [r for r in rows if r[2] != 'KNOWN_ACTIVE']
    if alerts:
        print(f'ALERT: {len(alerts)} unexplained/expired gap hour(s)')
        return 1
    print(f'OK: {len(rows)} gap hour(s) covered by active exceptions')
    return 0


# --------------------------------------------------------------- comparison
def cmd_compare(args) -> int:
    con = duckdb.connect()
    con.execute(f"ATTACH '{args.incremental_db}' AS inc (READ_ONLY)")
    con.execute(f"ATTACH '{args.full_refresh_db}' AS fr (READ_ONLY)")
    count = lambda sql: con.execute(sql).fetchone()[0]  # noqa: E731
    schema = lambda db, t: [  # noqa: E731
        (r[0], r[1]) for r in con.execute(f'DESCRIBE {db}.main.{t}').fetchall()
    ]
    print('Incremental vs full refresh comparison')
    print(f'  incremental db : {args.incremental_db}')
    print(f'  full refresh db: {args.full_refresh_db}\n')
    print(
        f'{"table":<24} {"inc_rows":>8} {"full_rows":>9} '
        f'{"inc_minus_full":>14} {"full_minus_inc":>14} '
        f'{"schema_match":>12} {"result":>7}'
    )
    ok = True
    for t in args.tables:
        inc = count(f'SELECT COUNT(*) FROM inc.main.{t}')
        full = count(f'SELECT COUNT(*) FROM fr.main.{t}')
        inc_only = count(
            f'SELECT COUNT(*) FROM (SELECT * FROM inc.main.{t} '
            f'EXCEPT ALL SELECT * FROM fr.main.{t})'
        )
        full_only = count(
            f'SELECT COUNT(*) FROM (SELECT * FROM fr.main.{t} '
            f'EXCEPT ALL SELECT * FROM inc.main.{t})'
        )
        same = schema('inc', t) == schema('fr', t)
        passed = inc == full and not inc_only and not full_only and same
        ok = ok and passed
        print(
            f'{t:<24} {inc:>8} {full:>9} {inc_only:>14} {full_only:>14} '
            f'{str(same):>12} {"PASS" if passed else "FAIL":>7}'
        )
    print(
        '\n'
        + (
            'RESULT: PASS - incremental build equals full refresh'
            if ok
            else 'RESULT: FAIL - differences found'
        )
    )
    con.close()
    return 0 if ok else 1


# ---------------------------------------------------------------------- CLI
def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    sub = parser.add_subparsers(dest='cmd', required=True)

    def add(name):
        p = sub.add_parser(name)
        p.add_argument('--db', type=Path, default=DB)
        return p

    p = add('load')
    p.add_argument('target', choices=[*BATCHES, 'finance'])
    p = add('backfill')
    p.add_argument(
        '--table', required=True, choices=['cdc_orders', 'cdc_payments']
    )
    p.add_argument('--file', type=Path, required=True)
    p.add_argument('--batch')
    p = add('query')
    p.add_argument('sql', nargs='?')
    p.add_argument('--table')
    p.add_argument('--limit', type=int, default=20)
    p.add_argument('--tables', action='store_true')
    add('summary')
    add('finance-report')
    p = add('cdc-health')
    p.add_argument('--seeds', type=Path, default=SEEDS)
    p.add_argument('--as-of', type=date.fromisoformat)
    p.add_argument('--min-daily-events', type=int, default=100)
    p = sub.add_parser('compare')
    p.add_argument('--incremental-db', type=Path, default=DB)
    p.add_argument('--full-refresh-db', type=Path, required=True)
    p.add_argument(
        '--tables',
        nargs='+',
        default=['orders', 'payments', 'finance_daily_revenue'],
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if args.cmd in ('load', 'backfill'):
        con = duckdb.connect(str(args.db))
        try:
            _create_tables(con)
            if args.cmd == 'load':
                if args.target == 'finance':
                    load_finance(con, DATA / FINANCE[2])
                else:
                    load_batch(con, args.target, DATA / args.target)
            else:
                batch = args.batch or f'backfill_{args.table}'
                load_backfill(con, args.table, args.file, batch)
            print_summary(con)
        finally:
            con.close()
        return 0
    return {
        'query': cmd_query,
        'summary': cmd_summary,
        'finance-report': cmd_finance_report,
        'cdc-health': cmd_cdc_health,
        'compare': cmd_compare,
    }[args.cmd](args)


if __name__ == '__main__':
    sys.exit(main())
