#!/usr/bin/env python3
"""Load the raw Jaffle Shop CSVs into the DuckDB warehouse `raw` schema.

Usage:
    uv run python scripts/load_batch.py batch_1
    uv run python scripts/load_batch.py batch_2   # after batch 1 build
    uv run python scripts/load_batch.py finance   # Finance's reference revenue

Design notes
------------
* Raw tables keep every source column as VARCHAR (as-landed); typing and
  business rules live in the dbt staging models.
* CDC events and customer exports are tagged with `_batch` and `_loaded_at`.
  Raw rows are appended across batches, never overwritten.
* Re-running a batch deletes and re-inserts only that batch's rows, so loads
  are idempotent.
* `raw.customer_exports` keeps each daily export separate instead of replacing
  the previous one, so customer history can be reconstructed later.
* `raw.cdc_payments.gateway` is nullable because the source added it in batch 2.
"""

from __future__ import annotations

import argparse
import sys
from datetime import UTC, datetime
from pathlib import Path

import duckdb

REPO_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = REPO_ROOT / 'data'
DEFAULT_DB = REPO_ROOT / 'jaffle_shop.duckdb'

ORDERS_COLUMNS = [
    'event_id',
    'kafka_offset',
    'op',
    'lsn',
    'source_ts',
    'ingested_at',
    'id',
    'user_id',
    'status',
    'created_at',
    'updated_at',
]
PAYMENTS_COLUMNS = [
    'event_id',
    'kafka_offset',
    'op',
    'lsn',
    'source_ts',
    'ingested_at',
    'id',
    'order_id',
    'payment_method',
    'amount',
    'status',
    'created_at',
    'updated_at',
    'gateway',
]
CUSTOMER_COLUMNS = [
    'id',
    'first_name',
    'last_name',
    'email',
    'phone',
    'created_at',
    'updated_at',
    'is_test',
]
FINANCE_COLUMNS = ['order_date', 'payment_method', 'order_count', 'amount']

# Columns the source may omit in an earlier batch. They are filled with NULL
# so the raw schema stays stable when the source team adds columns.
OPTIONAL_CDC_COLUMNS = {
    'cdc_orders': set(),
    'cdc_payments': {'gateway'},
    'customer_exports': set(),
    'finance_daily_revenue': set(),
}

BATCH_TARGETS = ('batch_1', 'batch_2')


def _csv_columns(con: duckdb.DuckDBPyConnection, path: Path) -> list[str]:
    rows = con.execute(
        'DESCRIBE SELECT * FROM read_csv(?, header=true, all_varchar=true)',
        [str(path)],
    ).fetchall()
    return [row[0] for row in rows]


def _select_list(
    table: str,
    csv_columns: list[str],
    expected_columns: list[str],
    path: Path,
) -> str:
    """Validate the CSV header and build a SELECT list with NULLs for drift."""
    optional = OPTIONAL_CDC_COLUMNS[table]
    missing = [
        c
        for c in expected_columns
        if c not in csv_columns and c not in optional
    ]
    unexpected = [c for c in csv_columns if c not in expected_columns]
    if missing or unexpected:
        raise ValueError(
            f'{path.name}: unexpected header. '
            f'missing={missing}, unexpected={unexpected}'
        )
    return ', '.join(
        f'"{c}"' if c in csv_columns else f'CAST(NULL AS VARCHAR) AS "{c}"'
        for c in expected_columns
    )


def _create_tables(con: duckdb.DuckDBPyConnection) -> None:
    con.execute('CREATE SCHEMA IF NOT EXISTS raw')
    for table, columns in (
        ('cdc_orders', ORDERS_COLUMNS),
        ('cdc_payments', PAYMENTS_COLUMNS),
        ('customer_exports', CUSTOMER_COLUMNS),
    ):
        col_defs = ', '.join(f'"{c}" VARCHAR' for c in columns)
        con.execute(
            f"""
            CREATE TABLE IF NOT EXISTS raw.{table} (
                _batch VARCHAR NOT NULL,
                _loaded_at TIMESTAMPTZ NOT NULL,
                {col_defs}
            )
            """
        )
    fin_defs = ', '.join(f'"{c}" VARCHAR' for c in FINANCE_COLUMNS)
    con.execute(
        f'CREATE TABLE IF NOT EXISTS raw.finance_daily_revenue ({fin_defs})'
    )


def _load_table(
    con: duckdb.DuckDBPyConnection,
    table: str,
    path: Path,
    expected_columns: list[str],
    batch: str,
    loaded_at: datetime,
) -> int:
    if not path.exists():
        raise FileNotFoundError(path)

    csv_columns = _csv_columns(con, path)
    select_list = _select_list(table, csv_columns, expected_columns, path)
    col_names = ', '.join(f'"{c}"' for c in expected_columns)

    con.execute(f'DELETE FROM raw.{table} WHERE _batch = ?', [batch])
    con.execute(
        f"""
        INSERT INTO raw.{table} (_batch, _loaded_at, {col_names})
        SELECT ?, ?, {select_list}
        FROM read_csv(?, header=true, all_varchar=true)
        """,
        [batch, loaded_at, str(path)],
    )
    rows = con.execute(
        f'SELECT count(*) FROM raw.{table} WHERE _batch = ?', [batch]
    ).fetchone()[0]
    skipped = [c for c in expected_columns if c not in csv_columns]
    suffix = (
        f' (filled NULL for new column(s): {", ".join(skipped)})'
        if skipped
        else ''
    )
    print(
        f'  raw.{table:<22} +{rows:>5} rows from '
        f'{path.relative_to(REPO_ROOT)}{suffix}'
    )
    return rows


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
        f'Loading {batch} from {batch_dir.relative_to(REPO_ROOT)} '
        f'at {loaded_at.isoformat()}'
    )
    con.execute('BEGIN TRANSACTION')
    try:
        _load_table(
            con,
            'cdc_orders',
            batch_dir / 'cdc_orders.csv',
            ORDERS_COLUMNS,
            batch,
            loaded_at,
        )
        _load_table(
            con,
            'cdc_payments',
            batch_dir / 'cdc_payments.csv',
            PAYMENTS_COLUMNS,
            batch,
            loaded_at,
        )
        _load_table(
            con,
            'customer_exports',
            batch_dir / 'customers.csv',
            CUSTOMER_COLUMNS,
            batch,
            loaded_at,
        )
        con.execute('COMMIT')
    except Exception:
        con.execute('ROLLBACK')
        raise


def load_finance(con: duckdb.DuckDBPyConnection, path: Path) -> None:
    loaded_at = datetime.now(UTC)
    print(f'Loading Finance reference from {path.relative_to(REPO_ROOT)}')
    csv_columns = _csv_columns(con, path)
    select_list = _select_list(
        'finance_daily_revenue', csv_columns, FINANCE_COLUMNS, path
    )
    col_names = ', '.join(f'"{c}"' for c in FINANCE_COLUMNS)
    con.execute('BEGIN TRANSACTION')
    try:
        con.execute('DELETE FROM raw.finance_daily_revenue')
        con.execute(
            f"""
            INSERT INTO raw.finance_daily_revenue ({col_names})
            SELECT {select_list}
            FROM read_csv(?, header=true, all_varchar=true)
            """,
            [str(path)],
        )
        con.execute('COMMIT')
    except Exception:
        con.execute('ROLLBACK')
        raise
    rows = con.execute(
        'SELECT count(*) FROM raw.finance_daily_revenue'
    ).fetchone()[0]
    print(
        f'  raw.finance_daily_revenue {rows:>5} rows '
        f'(loaded {loaded_at.isoformat()})'
    )


def print_summary(con: duckdb.DuckDBPyConnection) -> None:
    print('\nRaw schema summary:')
    for table in ('cdc_orders', 'cdc_payments', 'customer_exports'):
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
        choices=[*BATCH_TARGETS, 'finance'],
        help="batch to load, or 'finance' for the reference revenue CSV",
    )
    parser.add_argument(
        '--db',
        type=Path,
        default=DEFAULT_DB,
        help=f'DuckDB database path (default: {DEFAULT_DB.name})',
    )
    args = parser.parse_args()

    con = duckdb.connect(str(args.db))
    try:
        _create_tables(con)
        if args.target == 'finance':
            load_finance(con, DATA_DIR / 'finance_daily_revenue.csv')
        else:
            load_batch(con, args.target, DATA_DIR / args.target)
        print_summary(con)
    finally:
        con.close()
    return 0


if __name__ == '__main__':
    sys.exit(main())
