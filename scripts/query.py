#!/usr/bin/env python3
"""Read-only query helper for the local DuckDB warehouse.

Examples:
    uv run python scripts/query.py --tables
    uv run python scripts/query.py "SELECT * FROM main.orders LIMIT 10"
    uv run python scripts/query.py --table finance_daily_revenue --limit 5
"""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb

DEFAULT_DB = Path(__file__).resolve().parents[1] / 'jaffle_shop.duckdb'


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('sql', nargs='?', help='read-only SQL query to run')
    parser.add_argument('--db', type=Path, default=DEFAULT_DB)
    parser.add_argument('--table', help='table or view to preview')
    parser.add_argument('--limit', type=int, default=20)
    parser.add_argument(
        '--tables', action='store_true', help='list tables and views'
    )
    args = parser.parse_args()

    con = duckdb.connect(str(args.db), read_only=True)
    if args.tables:
        con.sql(
            'SELECT table_schema, table_name, table_type '
            'FROM information_schema.tables '
            "WHERE table_schema NOT IN ('information_schema', 'pg_catalog') "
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
        parser.print_help()
        return 1
    con.close()
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
