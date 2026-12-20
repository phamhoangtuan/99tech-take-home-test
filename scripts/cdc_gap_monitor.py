#!/usr/bin/env python3
"""Detect zero-event hours in CDC streams and compare to known gap exceptions.

Usage:
    uv run python scripts/cdc_gap_monitor.py
    uv run python scripts/cdc_gap_monitor.py --as-of 2028-01-01
    uv run python scripts/cdc_gap_monitor.py --db path/to/jaffle_shop.duckdb

Exits non-zero if any zero-event hour is UNKNOWN or matches an EXPIRED
exception. KNOWN_ACTIVE hours (unexpired, matching seeds/known_cdc_gaps.csv)
exit 0; backfilling the gap removes the hour and therefore the exception.
"""

from __future__ import annotations

import argparse
import sys
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DB = ROOT / 'jaffle_shop.duckdb'
DEFAULT_SEEDS = ROOT / 'seeds' / 'known_cdc_gaps.csv'
STREAMS = {'cdc_orders': 'stg_cdc_orders', 'cdc_payments': 'stg_cdc_payments'}
GAP_SQL = """
WITH active_days AS (
    SELECT CAST(source_ts AS DATE) AS d
    FROM main.{table}
    GROUP BY 1
    HAVING COUNT(*) >= {min_daily}
),
bounds AS (
    SELECT DATE_TRUNC('hour', MIN(source_ts)) AS s,
           DATE_TRUNC('hour', MAX(source_ts)) AS e
    FROM main.{table}
),
hours AS (
    SELECT h, CAST(h AS DATE) AS d
    FROM (
        SELECT UNNEST(GENERATE_SERIES(s, e, INTERVAL 1 HOUR)) AS h
        FROM bounds
    )
),
counts AS (
    SELECT DATE_TRUNC('hour', source_ts) AS h, COUNT(*) AS n
    FROM main.{table}
    GROUP BY 1
)
SELECT hours.h
FROM hours
INNER JOIN active_days USING (d)
LEFT JOIN counts ON counts.h = hours.h
WHERE COALESCE(counts.n, 0) = 0
ORDER BY 1
"""


def scan(
    db: Path, seeds: Path, as_of: date, min_daily_events: int = 100
) -> list[tuple[str, datetime, str, str]]:
    """Return (stream, gap_hour, status, expires) for zero-event hours."""
    con = duckdb.connect(str(db), read_only=True)
    exceptions = con.execute(
        """
        SELECT stream, CAST(gap_start_utc AS TIMESTAMP),
               CAST(gap_end_utc AS TIMESTAMP), CAST(expires_on AS DATE)
        FROM read_csv(?, header=true, all_varchar=true)
        """,
        [str(seeds)],
    ).fetchall()
    results: list[tuple[str, datetime, str, str]] = []
    for stream, table in STREAMS.items():
        sql = GAP_SQL.format(table=table, min_daily=min_daily_events)
        gaps = con.execute(sql).fetchall()
        for (gap_hour,) in gaps:
            matching = [
                exp
                for s, start, end, exp in exceptions
                if s == stream and start <= gap_hour <= end
            ]
            if not matching:
                status, expires = 'UNKNOWN', ''
            elif max(matching) >= as_of:
                status, expires = 'KNOWN_ACTIVE', str(max(matching))
            else:
                status, expires = 'KNOWN_EXPIRED', str(max(matching))
            results.append((stream, gap_hour, status, expires))
    con.close()
    return results


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db', type=Path, default=DEFAULT_DB)
    parser.add_argument('--seeds', type=Path, default=DEFAULT_SEEDS)
    parser.add_argument('--as-of', type=date.fromisoformat)
    parser.add_argument('--min-daily-events', type=int, default=100)
    args = parser.parse_args()
    as_of = args.as_of or datetime.now(UTC).date()

    rows = scan(args.db, args.seeds, as_of, args.min_daily_events)
    if not rows:
        print('No CDC gaps detected')
        return 0
    print(f'CDC gaps (as of {as_of}):')
    for stream, gap_hour, status, expires in rows:
        print(
            f'  {stream:<14} {gap_hour:%Y-%m-%d %H:%M}  '
            f'{status:<13} expires={expires or "-"}'
        )
    alerts = [row for row in rows if row[2] != 'KNOWN_ACTIVE']
    if alerts:
        print(f'ALERT: {len(alerts)} unexplained/expired gap hour(s)')
        return 1
    print(f'OK: {len(rows)} gap hour(s) covered by active exceptions')
    return 0


if __name__ == '__main__':
    sys.exit(main())
