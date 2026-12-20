"""Unit tests for the ops CLI: loader/backfill and CDC gap monitoring."""

from __future__ import annotations

import shutil
from datetime import date, datetime
from pathlib import Path

import duckdb
import pytest

from scripts import ops

SEEDS = Path(__file__).resolve().parents[1] / 'seeds' / 'known_cdc_gaps.csv'

DATA = Path(__file__).resolve().parents[1] / 'data'
BACKFILL_HEADER = (
    'event_id,kafka_offset,op,lsn,source_ts,ingested_at,id,order_id,'
    'payment_method,amount,status,created_at,updated_at,gateway'
)
BACKFILL_ROW = (
    'B0000001,9999,c,50999999,2018-04-13T10:30:00.000Z,'
    '2018-04-13T15:00:00.000Z,9999,9998,credit_card,1200,success,'
    '2018-04-13T10:30:00.000Z,2018-04-13T10:30:00.000Z,stripe'
)


def _con(tmp_path: Path) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(str(tmp_path / 'test.duckdb'))
    ops._create_tables(con)
    return con


def test_batch2_guard(tmp_path: Path) -> None:
    con = _con(tmp_path)
    with pytest.raises(RuntimeError, match='Refusing to load batch_2'):
        ops.load_batch(con, 'batch_2', DATA / 'batch_2')
    count = con.execute('SELECT COUNT(*) FROM raw.cdc_orders').fetchone()[0]
    assert count == 0
    con.close()


def test_batch_idempotent_and_gateway_drift(tmp_path: Path) -> None:
    con = _con(tmp_path)
    ops.load_batch(con, 'batch_1', DATA / 'batch_1')
    ops.load_batch(con, 'batch_1', DATA / 'batch_1')
    assert con.execute(
        'SELECT COUNT(*), COUNT(gateway) FROM raw.cdc_payments'
    ).fetchone() == (3948, 0)
    ops.load_batch(con, 'batch_2', DATA / 'batch_2')
    assert (
        con.execute(
            "SELECT COUNT(*) FROM raw.cdc_orders WHERE _batch = 'batch_2'"
        ).fetchone()[0]
        == 5729
    )
    assert con.execute(
        'SELECT COUNT(gateway), COUNT(*) FROM raw.cdc_payments '
        "WHERE _batch = 'batch_2'"
    ).fetchone() == (3087, 3102)
    con.close()


def test_header_validation_and_null_fill(tmp_path: Path) -> None:
    path = tmp_path / 'bad.csv'
    path.write_text('event_id,unexpected\n1,2\n')
    expected, optional, _ = ops.TABLES['cdc_orders']
    with pytest.raises(ValueError, match='unexpected header'):
        ops._select_list(['event_id', 'unexpected'], expected, optional, path)
    with pytest.raises(ValueError, match='missing='):
        ops._select_list(['event_id'], expected, optional, path)
    select = ops._select_list(
        ['event_id'], ('event_id', 'gateway'), {'gateway'}, path
    )
    assert '"event_id"' in select
    assert 'CAST(NULL AS VARCHAR) AS "gateway"' in select


def test_missing_file_rolls_back_whole_batch(tmp_path: Path) -> None:
    batch_dir = tmp_path / 'batch_partial'
    batch_dir.mkdir()
    shutil.copy(
        DATA / 'batch_1' / 'cdc_orders.csv', batch_dir / 'cdc_orders.csv'
    )
    shutil.copy(
        DATA / 'batch_1' / 'cdc_payments.csv', batch_dir / 'cdc_payments.csv'
    )
    con = _con(tmp_path)
    with pytest.raises(FileNotFoundError):
        ops.load_batch(con, 'batch_1', batch_dir)
    for table in ('cdc_orders', 'cdc_payments', 'customer_exports'):
        count = con.execute(f'SELECT COUNT(*) FROM raw.{table}').fetchone()[0]
        assert count == 0
    con.close()


def test_backfill_idempotent_and_validates_table(tmp_path: Path) -> None:
    csv_path = tmp_path / 'backfill_payments.csv'
    csv_path.write_text(f'{BACKFILL_HEADER}\n{BACKFILL_ROW}\n')
    con = _con(tmp_path)
    ops.load_backfill(con, 'cdc_payments', csv_path, 'backfill_test')
    ops.load_backfill(con, 'cdc_payments', csv_path, 'backfill_test')
    rows = con.execute(
        "SELECT COUNT(*) FROM raw.cdc_payments WHERE _batch = 'backfill_test'"
    ).fetchone()[0]
    assert rows == 1
    with pytest.raises(ValueError, match='Backfill supports'):
        ops.load_backfill(con, 'customer_exports', csv_path, 'x')
    con.close()


# --- CDC gap health ---
def _db(tmp_path: Path, payment_hours: list[str], order_hours: list[str]):
    con = duckdb.connect(str(tmp_path / 'gap.duckdb'))
    con.execute('CREATE TABLE main.stg_cdc_payments (source_ts TIMESTAMP)')
    con.execute('CREATE TABLE main.stg_cdc_orders (source_ts TIMESTAMP)')
    for hour in payment_hours:
        con.execute(
            'INSERT INTO main.stg_cdc_payments VALUES (CAST(? AS TIMESTAMP))',
            [f'2018-04-13 {hour}:00:00'],
        )
    for hour in order_hours:
        con.execute(
            'INSERT INTO main.stg_cdc_orders VALUES (CAST(? AS TIMESTAMP))',
            [f'2018-04-13 {hour}:00:00'],
        )
    con.close()
    return tmp_path / 'gap.duckdb'


def test_known_active_then_expired_gap(tmp_path: Path) -> None:
    db = _db(
        tmp_path,
        ['09', '14'],
        ['09', '10', '11', '12', '13', '14'],
    )
    active = ops.scan_gaps(db, SEEDS, date(2026, 12, 20), min_daily_events=1)
    assert [(row[0], row[1].hour, row[2]) for row in active] == [
        ('cdc_payments', hour, 'KNOWN_ACTIVE') for hour in (10, 11, 12, 13)
    ]
    expired = ops.scan_gaps(db, SEEDS, date(2028, 1, 1), min_daily_events=1)
    assert {row[2] for row in expired} == {'KNOWN_EXPIRED'}


def test_partial_backfill_removes_only_filled_hour(tmp_path: Path) -> None:
    db = _db(
        tmp_path,
        ['09', '10', '14'],
        ['09', '10', '11', '12', '13', '14'],
    )
    rows = ops.scan_gaps(db, SEEDS, date(2026, 12, 20), min_daily_events=1)
    assert [row[1].hour for row in rows] == [11, 12, 13]


def test_unknown_gap_and_cli_exit_codes(tmp_path: Path, capsys) -> None:
    db = tmp_path / 'unknown_gap.duckdb'
    con = duckdb.connect(str(db))
    con.execute('CREATE TABLE main.stg_cdc_payments (source_ts TIMESTAMP)')
    con.execute('CREATE TABLE main.stg_cdc_orders (source_ts TIMESTAMP)')
    for hour in range(9, 13):
        stamp = f'2018-04-14 {hour:02d}:00:00'
        con.execute(
            'INSERT INTO main.stg_cdc_orders VALUES (CAST(? AS TIMESTAMP))',
            [stamp],
        )
        if hour != 10:
            con.execute(
                'INSERT INTO main.stg_cdc_payments '
                'VALUES (CAST(? AS TIMESTAMP))',
                [stamp],
            )
    con.close()
    rows = ops.scan_gaps(db, SEEDS, date(2026, 12, 20), min_daily_events=1)
    unknown = [row for row in rows if row[2] == 'UNKNOWN']
    assert len(rows) == 1
    assert len(unknown) == 1
    assert unknown[0][0] == 'cdc_payments'
    assert unknown[0][1] == datetime(2018, 4, 14, 10)

    assert (
        ops.main(
            [
                'cdc-health',
                '--db',
                str(db),
                '--seeds',
                str(SEEDS),
                '--as-of',
                '2026-12-20',
                '--min-daily-events',
                '1',
            ]
        )
        == 1
    )
    assert 'ALERT' in capsys.readouterr().out
