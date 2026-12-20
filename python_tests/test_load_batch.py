"""Unit tests for raw loader/backfill edge cases."""

from __future__ import annotations

import shutil
from pathlib import Path

import duckdb
import pytest

from scripts import load_batch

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
    load_batch._create_tables(con)
    return con


def test_batch2_guard(tmp_path: Path) -> None:
    con = _con(tmp_path)
    with pytest.raises(RuntimeError, match='Refusing to load batch_2'):
        load_batch.load_batch(con, 'batch_2', DATA / 'batch_2')
    count = con.execute('SELECT COUNT(*) FROM raw.cdc_orders').fetchone()[0]
    assert count == 0
    con.close()


def test_batch_idempotent_and_gateway_drift(tmp_path: Path) -> None:
    con = _con(tmp_path)
    load_batch.load_batch(con, 'batch_1', DATA / 'batch_1')
    load_batch.load_batch(con, 'batch_1', DATA / 'batch_1')
    assert con.execute(
        'SELECT COUNT(*), COUNT(gateway) FROM raw.cdc_payments'
    ).fetchone() == (3948, 0)
    load_batch.load_batch(con, 'batch_2', DATA / 'batch_2')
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
    expected, optional, _ = load_batch.TABLES['cdc_orders']
    with pytest.raises(ValueError, match='unexpected header'):
        load_batch._select_list(
            ['event_id', 'unexpected'], expected, optional, path
        )
    with pytest.raises(ValueError, match='missing='):
        load_batch._select_list(['event_id'], expected, optional, path)
    select = load_batch._select_list(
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
        load_batch.load_batch(con, 'batch_1', batch_dir)
    for table in ('cdc_orders', 'cdc_payments', 'customer_exports'):
        count = con.execute(f'SELECT COUNT(*) FROM raw.{table}').fetchone()[0]
        assert count == 0
    con.close()


def test_backfill_idempotent_and_validates_table(tmp_path: Path) -> None:
    csv_path = tmp_path / 'backfill_payments.csv'
    csv_path.write_text(f'{BACKFILL_HEADER}\n{BACKFILL_ROW}\n')
    con = _con(tmp_path)
    load_batch.load_backfill(con, 'cdc_payments', csv_path, 'backfill_test')
    load_batch.load_backfill(con, 'cdc_payments', csv_path, 'backfill_test')
    rows = con.execute(
        "SELECT COUNT(*) FROM raw.cdc_payments WHERE _batch = 'backfill_test'"
    ).fetchone()[0]
    assert rows == 1
    with pytest.raises(ValueError, match='Backfill supports'):
        load_batch.load_backfill(con, 'customer_exports', csv_path, 'x')
    con.close()
