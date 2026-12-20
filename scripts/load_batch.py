#!/usr/bin/env python3
"""Load the raw Jaffle Shop CSVs into the DuckDB warehouse `raw` schema.

Usage:
    uv run python scripts/load_batch.py batch_1
    uv run python scripts/load_batch.py batch_2   # after batch 1 build
    uv run python scripts/load_batch.py finance   # Finance's reference revenue
    uv run python scripts/load_batch.py backfill --table cdc_payments \
        --file path/to/missing_events.csv [--batch label]

Raw columns land as VARCHAR; re-running a batch replaces only that batch's
rows in a transaction (`_batch`, `_loaded_at` tags). Missing optional columns
(e.g. `gateway` before batch 2) are filled with NULL.
"""

from __future__ import annotations

import argparse
import sys
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / 'data'
DEFAULT_DB = ROOT / 'jaffle_shop.duckdb'

CDC_PREFIX = (
    'event_id',
    'kafka_offset',
    'op',
    'lsn',
    'source_ts',
    'ingested_at',
)
TABLES = {
    'cdc_orders': (
        CDC_PREFIX + ('id', 'user_id', 'status', 'created_at', 'updated_at'),
        set(),
        'cdc_orders.csv',
    ),
    'cdc_payments': (
        CDC_PREFIX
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
BATCHES = ('batch_1', 'batch_2')


def _quote(columns: tuple[str, ...]) -> str:
    return ', '.join(f'"{column}"' for column in columns)


def _display(path: Path) -> str:
    try:
        return str(path.relative_to(ROOT))
    except ValueError:
        return str(path)


def _csv_columns(con: duckdb.DuckDBPyConnection, path: Path) -> list[str]:
    rows = con.execute(
        'DESCRIBE SELECT * FROM read_csv(?, header=true, all_varchar=true)',
        [str(path)],
    ).fetchall()
    return [row[0] for row in rows]


def _select_list(
    columns: list[str],
    expected: tuple[str, ...],
    optional: set[str],
    path: Path,
) -> str:
    """Validate the CSV header; NULL-fill expected columns absent upstream."""
    missing = [c for c in expected if c not in columns and c not in optional]
    unexpected = [c for c in columns if c not in expected]
    if missing or unexpected:
        raise ValueError(
            f'{path.name}: unexpected header. '
            f'missing={missing}, unexpected={unexpected}'
        )
    return ', '.join(
        f'"{c}"' if c in columns else f'CAST(NULL AS VARCHAR) AS "{c}"'
        for c in expected
    )


@contextmanager
def _transaction(con: duckdb.DuckDBPyConnection):
    con.execute('BEGIN TRANSACTION')
    try:
        yield
        con.execute('COMMIT')
    except Exception:
        con.execute('ROLLBACK')
        raise


def _create_tables(con: duckdb.DuckDBPyConnection) -> None:
    con.execute('CREATE SCHEMA IF NOT EXISTS raw')
    for table, (columns, _, _) in TABLES.items():
        defs = ', '.join(f'"{column}" VARCHAR' for column in columns)
        con.execute(
            f'CREATE TABLE IF NOT EXISTS raw.{table} '
            '(_batch VARCHAR NOT NULL, _loaded_at TIMESTAMPTZ NOT NULL, '
            f'{defs})'
        )
    defs = ', '.join(f'"{column}" VARCHAR' for column in FINANCE[1])
    con.execute(f'CREATE TABLE IF NOT EXISTS raw.{FINANCE[0]} ({defs})')


def _batch_table(
    con: duckdb.DuckDBPyConnection,
    table: str,
    path: Path,
    batch: str,
    loaded_at: datetime,
) -> None:
    if not path.exists():
        raise FileNotFoundError(path)
    expected, optional, _ = TABLES[table]
    columns = _csv_columns(con, path)
    select_list = _select_list(columns, expected, optional, path)
    con.execute(f'DELETE FROM raw.{table} WHERE _batch = ?', [batch])
    con.execute(
        f'INSERT INTO raw.{table} (_batch, _loaded_at, {_quote(expected)}) '
        f'SELECT ?, ?, {select_list} '
        'FROM read_csv(?, header=true, all_varchar=true)',
        [batch, loaded_at, str(path)],
    )
    rows = con.execute(
        f'SELECT count(*) FROM raw.{table} WHERE _batch = ?', [batch]
    ).fetchone()[0]
    skipped = [c for c in expected if c not in columns]
    suffix = (
        f' (filled NULL for new column(s): {", ".join(skipped)})'
        if skipped
        else ''
    )
    print(f'  raw.{table:<22} +{rows:>5} rows from {_display(path)}{suffix}')


def load_batch(
    con: duckdb.DuckDBPyConnection, batch: str, batch_dir: Path
) -> None:
    if batch == 'batch_2':
        prior = con.execute(
            "SELECT count(*) FROM raw.cdc_orders WHERE _batch = 'batch_1'"
        ).fetchone()[0]
        if prior == 0:
            raise RuntimeError(
                'Refusing to load batch_2 before batch_1: load batch_1 '
                'and build the dbt models on it first.'
            )
    loaded_at = datetime.now(UTC)
    print(
        f'Loading {batch} from {_display(batch_dir)} at {loaded_at.isoformat()}'
    )
    with _transaction(con):
        for table, (_, _, filename) in TABLES.items():
            _batch_table(con, table, batch_dir / filename, batch, loaded_at)


def load_backfill(
    con: duckdb.DuckDBPyConnection, table: str, path: Path, batch: str
) -> None:
    """Append late/missing CDC events; picked up by the next dbt build."""
    if table not in ('cdc_orders', 'cdc_payments'):
        raise ValueError(
            f'Backfill supports cdc_orders or cdc_payments, got {table}'
        )
    loaded_at = datetime.now(UTC)
    print(f'Backfilling raw.{table} from {_display(path)} as {batch}')
    with _transaction(con):
        _batch_table(con, table, path, batch, loaded_at)


def load_finance(con: duckdb.DuckDBPyConnection, path: Path) -> None:
    loaded_at = datetime.now(UTC)
    print(f'Loading Finance reference from {_display(path)}')
    table, expected, _ = FINANCE
    columns = _csv_columns(con, path)
    select_list = _select_list(columns, expected, set(), path)
    with _transaction(con):
        con.execute(f'DELETE FROM raw.{table}')
        con.execute(
            f'INSERT INTO raw.{table} ({_quote(expected)}) '
            f'SELECT {select_list} '
            'FROM read_csv(?, header=true, all_varchar=true)',
            [str(path)],
        )
    rows = con.execute(f'SELECT count(*) FROM raw.{table}').fetchone()[0]
    print(f'  raw.{table} {rows:>5} rows (loaded {loaded_at.isoformat()})')


def print_summary(con: duckdb.DuckDBPyConnection) -> None:
    print('\nRaw schema summary:')
    for table in TABLES:
        rows = con.execute(
            f'SELECT _batch, _loaded_at, count(*) FROM raw.{table} '
            'GROUP BY ALL ORDER BY 1'
        ).fetchall()
        for batch, loaded_at, n in rows:
            print(
                f'  raw.{table:<18} {batch:<8} {n:>5} rows  '
                f'(loaded_at {loaded_at})'
            )
    n = con.execute(
        'SELECT count(*) FROM raw.finance_daily_revenue'
    ).fetchone()[0]
    if n:
        print(f'  raw.finance_daily_revenue      {n:>5} rows')


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        'target',
        choices=[*BATCHES, 'finance', 'backfill'],
        help="batch to load, 'finance', or 'backfill' (with --table/--file)",
    )
    parser.add_argument('--db', type=Path, default=DEFAULT_DB)
    parser.add_argument('--table', choices=['cdc_orders', 'cdc_payments'])
    parser.add_argument('--file', type=Path, help='backfill CSV path')
    parser.add_argument('--batch', help='backfill batch label')
    args = parser.parse_args()

    if args.target == 'backfill' and not (args.table and args.file):
        parser.error('backfill requires --table and --file')

    con = duckdb.connect(str(args.db))
    try:
        _create_tables(con)
        if args.target == 'backfill':
            batch = args.batch or f'backfill_{args.table}'
            load_backfill(con, args.table, args.file, batch)
        elif args.target == 'finance':
            load_finance(con, DATA / FINANCE[2])
        else:
            load_batch(con, args.target, DATA / args.target)
        print_summary(con)
    finally:
        con.close()
    return 0


if __name__ == '__main__':
    sys.exit(main())
