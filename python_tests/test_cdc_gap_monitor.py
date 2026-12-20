"""Unit tests for CDC gap monitoring and expiring exceptions."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import duckdb

from scripts import cdc_gap_monitor as monitor

SEEDS = Path(__file__).resolve().parents[1] / 'seeds' / 'known_cdc_gaps.csv'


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
    active = monitor.scan(db, SEEDS, date(2026, 12, 20), min_daily_events=1)
    assert [(row[0], row[1].hour, row[2]) for row in active] == [
        ('cdc_payments', hour, 'KNOWN_ACTIVE') for hour in (10, 11, 12, 13)
    ]
    expired = monitor.scan(db, SEEDS, date(2028, 1, 1), min_daily_events=1)
    assert {row[2] for row in expired} == {'KNOWN_EXPIRED'}


def test_partial_backfill_removes_only_filled_hour(tmp_path: Path) -> None:
    db = _db(
        tmp_path,
        ['09', '10', '14'],
        ['09', '10', '11', '12', '13', '14'],
    )
    rows = monitor.scan(db, SEEDS, date(2026, 12, 20), min_daily_events=1)
    assert [row[1].hour for row in rows] == [11, 12, 13]


def test_unknown_gap_and_cli_exit_codes(
    tmp_path: Path, capsys, monkeypatch
) -> None:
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
    rows = monitor.scan(db, SEEDS, date(2026, 12, 20), min_daily_events=1)
    unknown = [row for row in rows if row[2] == 'UNKNOWN']
    assert len(rows) == 1
    assert len(unknown) == 1
    assert unknown[0][0] == 'cdc_payments'
    assert unknown[0][1] == datetime(2018, 4, 14, 10)

    monkeypatch.setattr(
        'sys.argv',
        [
            'cdc_gap_monitor.py',
            '--db',
            str(db),
            '--seeds',
            str(SEEDS),
            '--as-of',
            '2026-12-20',
            '--min-daily-events',
            '1',
        ],
    )
    assert monitor.main() == 1
    assert 'ALERT' in capsys.readouterr().out
