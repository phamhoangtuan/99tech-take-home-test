#!/usr/bin/env python3
"""Compare model tables between an incremental build and a full refresh.

Usage:
    uv run python scripts/compare_incremental_vs_full_refresh.py \\
        --incremental-db jaffle_shop.duckdb \\
        --full-refresh-db /path/to/full_refresh/jaffle_shop.duckdb

For each table it compares row counts, column schema (name, type, order) and
the full contents with EXCEPT ALL in both directions (multiset semantics).
Exits non-zero if anything differs.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_INCREMENTAL_DB = REPO_ROOT / 'jaffle_shop.duckdb'
DEFAULT_TABLES = ('orders', 'payments', 'finance_daily_revenue')


def _schema(
    con: duckdb.DuckDBPyConnection, alias: str, table: str
) -> list[tuple]:
    rows = con.execute(f'DESCRIBE {alias}.main.{table}').fetchall()
    return [(row[0], row[1]) for row in rows]


def _scalar(con: duckdb.DuckDBPyConnection, sql: str) -> int:
    return con.execute(sql).fetchone()[0]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        '--incremental-db', type=Path, default=DEFAULT_INCREMENTAL_DB
    )
    parser.add_argument('--full-refresh-db', type=Path, required=True)
    parser.add_argument('--tables', nargs='+', default=list(DEFAULT_TABLES))
    args = parser.parse_args()

    con = duckdb.connect()
    con.execute(f"ATTACH '{args.incremental_db}' AS inc (READ_ONLY)")
    con.execute(f"ATTACH '{args.full_refresh_db}' AS full_refresh (READ_ONLY)")

    print('Incremental vs full refresh comparison')
    print(f'  incremental db : {args.incremental_db}')
    print(f'  full refresh db: {args.full_refresh_db}')
    print()
    print(
        f'{"table":<24} {"inc_rows":>8} {"full_rows":>9} '
        f'{"inc_minus_full":>14} {"full_minus_inc":>14} '
        f'{"schema_match":>12} {"result":>7}'
    )

    all_ok = True
    for table in args.tables:
        inc_rows = _scalar(con, f'SELECT COUNT(*) FROM inc.main.{table}')
        full_rows = _scalar(
            con, f'SELECT COUNT(*) FROM full_refresh.main.{table}'
        )
        inc_minus_full = _scalar(
            con,
            f'SELECT COUNT(*) FROM ('
            f'SELECT * FROM inc.main.{table} '
            f'EXCEPT ALL '
            f'SELECT * FROM full_refresh.main.{table})',
        )
        full_minus_inc = _scalar(
            con,
            f'SELECT COUNT(*) FROM ('
            f'SELECT * FROM full_refresh.main.{table} '
            f'EXCEPT ALL '
            f'SELECT * FROM inc.main.{table})',
        )
        schema_match = _schema(con, 'inc', table) == _schema(
            con, 'full_refresh', table
        )
        ok = (
            inc_rows == full_rows
            and inc_minus_full == 0
            and full_minus_inc == 0
            and schema_match
        )
        all_ok = all_ok and ok
        print(
            f'{table:<24} {inc_rows:>8} {full_rows:>9} '
            f'{inc_minus_full:>14} {full_minus_inc:>14} '
            f'{str(schema_match):>12} '
            f'{"PASS" if ok else "FAIL":>7}'
        )

    print()
    if all_ok:
        print('RESULT: PASS - incremental build equals full refresh')
    else:
        print('RESULT: FAIL - differences found')
    con.close()
    return 0 if all_ok else 1


if __name__ == '__main__':
    raise SystemExit(main())
