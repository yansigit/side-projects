"""Lake-ingest ranking and the retry hook, without MinIO or Airflow.

The design requires the curated slice for a day to be idempotent: latest
change per key wins, a delete drops the key, and replaying the same log
does not change the checksum. `--fail-on-try` must exit before any write.
"""
from datetime import datetime, timezone

import duckdb

from dataplatform.orchestration.lake_ingest import curate_select, main


def test_fail_on_try_exits_before_storage():
    rc = main(["--date", "2026-12-03", "--try-number", "1", "--fail-on-try", "1"])
    assert rc == 75


def test_unknown_table_is_rejected():
    try:
        curate_select("nope")
    except KeyError:
        return
    raise AssertionError("curate_select accepted an unknown table")


def _log():
    con = duckdb.connect()
    con.execute("CREATE SCHEMA raw")
    con.execute("""
        CREATE TABLE raw.orders (
            order_id BIGINT, status VARCHAR, currency VARCHAR, total_amount DOUBLE,
            created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ,
            _op VARCHAR, _lsn BIGINT, _kafka_offset BIGINT, date DATE)
    """)
    day = datetime(2026, 12, 1, tzinfo=timezone.utc)
    other = datetime(2026, 12, 2, tzinfo=timezone.utc)
    rows = [
        # order 1: update wins over the insert
        (1, "placed", "USD", 10.0, day, day, "c", 1, 1, day.date()),
        (1, "paid", "USD", 12.0, day, day, "u", 2, 2, day.date()),
        # order 2: delete is the latest change, so the key is gone
        (2, "placed", "EUR", 5.0, day, day, "c", 1, 3, day.date()),
        (2, "placed", "EUR", 5.0, day, day, "d", 4, 4, day.date()),
        # order 3: other business day, excluded from 2026-12-01
        (3, "placed", "USD", 7.0, other, other, "c", 1, 5, other.date()),
        # replay of order 1's winning row at a lower offset: must not change the slice
        (1, "paid", "USD", 12.0, day, day, "u", 2, 0, day.date()),
    ]
    con.executemany("INSERT INTO raw.orders VALUES (?,?,?,?,?,?,?,?,?,?)", rows)
    return con


def _slice(con, day):
    from datetime import timedelta
    start = datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
    con.execute(
        f"CREATE OR REPLACE TEMP TABLE cur AS {curate_select('orders')}",
        [start, start + timedelta(days=1)],
    )
    rows = con.execute("SELECT order_id, status, total_amount FROM cur ORDER BY order_id").fetchall()
    checksum = con.execute("SELECT coalesce(bit_xor(hash(cur)), 0)::UBIGINT::VARCHAR FROM cur").fetchone()[0]
    return rows, checksum


def test_ranking_is_idempotent_and_drops_deletes():
    con = _log()
    rows, checksum = _slice(con, datetime(2026, 12, 1, tzinfo=timezone.utc))
    assert rows == [(1, "paid", 12.0)]
    # A second pass over the same log, which is what a backfill re-run does.
    again, checksum2 = _slice(con, datetime(2026, 12, 1, tzinfo=timezone.utc))
    assert again == rows
    assert checksum2 == checksum
    # The other day is its own slice.
    other, _ = _slice(con, datetime(2026, 12, 2, tzinfo=timezone.utc))
    assert other == [(3, "placed", 7.0)]
