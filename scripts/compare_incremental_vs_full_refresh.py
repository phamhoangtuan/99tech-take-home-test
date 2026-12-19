#!/usr/bin/env python3
"""Compare incremental vs full-refresh tables (counts, schema, EXCEPT ALL)."""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb

TABLES = ('orders', 'payments', 'finance_daily_revenue')


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        '--incremental-db',
        type=Path,
        default=Path(__file__).resolve().parents[1] / 'jaffle_shop.duckdb',
    )
    parser.add_argument('--full-refresh-db', type=Path, required=True)
    parser.add_argument('--tables', nargs='+', default=list(TABLES))
    args = parser.parse_args()

    con = duckdb.connect()
    con.execute(f"ATTACH '{args.incremental_db}' AS inc (READ_ONLY)")
    con.execute(f"ATTACH '{args.full_refresh_db}' AS fr (READ_ONLY)")

    def count(sql: str) -> int:
        return con.execute(sql).fetchone()[0]

    def schema(db: str, table: str) -> list[tuple]:
        rows = con.execute(f'DESCRIBE {db}.main.{table}').fetchall()
        return [(row[0], row[1]) for row in rows]

    def diff(a: str, b: str, table: str) -> int:
        return count(
            f'SELECT COUNT(*) FROM ('
            f'SELECT * FROM {a}.main.{table} EXCEPT ALL '
            f'SELECT * FROM {b}.main.{table})'
        )

    print('Incremental vs full refresh comparison')
    print(f'  incremental db : {args.incremental_db}')
    print(f'  full refresh db: {args.full_refresh_db}')
    print()
    print(
        f'{"table":<24} {"inc_rows":>8} {"full_rows":>9} '
        f'{"inc_minus_full":>14} {"full_minus_inc":>14} '
        f'{"schema_match":>12} {"result":>7}'
    )

    ok = True
    for table in args.tables:
        inc_rows = count(f'SELECT COUNT(*) FROM inc.main.{table}')
        full_rows = count(f'SELECT COUNT(*) FROM fr.main.{table}')
        inc_only = diff('inc', 'fr', table)
        full_only = diff('fr', 'inc', table)
        same_schema = schema('inc', table) == schema('fr', table)
        passed = (
            inc_rows == full_rows
            and inc_only == 0
            and full_only == 0
            and same_schema
        )
        ok = ok and passed
        print(
            f'{table:<24} {inc_rows:>8} {full_rows:>9} '
            f'{inc_only:>14} {full_only:>14} '
            f'{str(same_schema):>12} {"PASS" if passed else "FAIL":>7}'
        )

    print()
    print(
        'RESULT: PASS - incremental build equals full refresh'
        if ok
        else 'RESULT: FAIL - differences found'
    )
    con.close()
    return 0 if ok else 1


if __name__ == '__main__':
    raise SystemExit(main())
