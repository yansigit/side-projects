"""The dbt mart and the Spark job claim the same aggregation.

Spark itself is not installed here (the scale run needs spark-operator).
This test executes the dbt model's SQL, with the jinja refs substituted,
on a hand-checked change log, and checks that the Spark source still
contains the same filters. A drift in either file fails the test. It does
not re-run the 47.2M-row cross-check; that evidence stays in SCALE-REPORT.md.
"""
import re
from datetime import datetime, timezone
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]


def _sql(path: Path) -> str:
    return path.read_text()


def test_spark_job_uses_the_same_rules_as_the_mart():
    src = _sql(ROOT / "batch-processing/jobs/mart_daily_revenue.py")
    for needle in (
        "_op <> 'd'",
        'F.col("p.status") == "captured"',
        'F.col("p.status") == "refunded"',
        'F.col("p.status") == "failed"',
        'F.col("p.risk_score") >= 80',
        'date_trunc("day"',
        'F.col("o.total_amount")',
        'F.col("p.order_id") == F.col("o.order_id")',
    ):
        assert needle in src, needle
    # latest() is the staging rule: highest LSN, then Kafka offset, deletes dropped.
    assert '_lsn").desc_nulls_last()' in src
    assert '_kafka_offset").desc()' in src


def test_dbt_mart_sql_matches_a_hand_checked_change_log():
    con = duckdb.connect()
    con.execute("CREATE SCHEMA raw")
    con.execute("""
        CREATE TABLE raw.orders (
            order_id BIGINT, customer_id BIGINT, status VARCHAR, currency VARCHAR,
            total_amount DECIMAL(12,2), created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ,
            _op VARCHAR, _lsn BIGINT, _tx_id BIGINT, _snapshot BOOLEAN,
            _kafka_partition INTEGER, _kafka_offset BIGINT, _landed_at_ms BIGINT,
            _source_ts_ms BIGINT, date DATE)
    """)
    con.execute("""
        CREATE TABLE raw.payments (
            payment_id BIGINT, order_id BIGINT, method VARCHAR, card_last4 VARCHAR,
            amount DECIMAL(12,2), status VARCHAR, risk_score SMALLINT,
            created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ,
            _op VARCHAR, _lsn BIGINT, _tx_id BIGINT, _snapshot BOOLEAN,
            _kafka_partition INTEGER, _kafka_offset BIGINT, _landed_at_ms BIGINT,
            _source_ts_ms BIGINT, date DATE)
    """)
    d1 = datetime(2026, 12, 1, 8, tzinfo=timezone.utc)
    d2 = datetime(2026, 12, 2, 8, tzinfo=timezone.utc)
    # order 1 updated (amount 10 -> 12, payment risk 10 -> 90, still captured)
    # order 2 deleted
    # order 4 refunded, same day, other currency
    # order 3 next day
    orders = [
        (1, 1, "placed", "USD", "10.00", d1, d1, "c", 1, 1, False, 0, 1, 0, 0, d1.date()),
        (1, 1, "paid", "USD", "12.00", d1, d1, "u", 2, 1, False, 0, 2, 0, 0, d1.date()),
        (2, 1, "placed", "EUR", "5.00", d1, d1, "c", 1, 1, False, 0, 3, 0, 0, d1.date()),
        (2, 1, "placed", "EUR", "5.00", d1, d1, "d", 3, 1, False, 0, 4, 0, 0, d1.date()),
        (4, 1, "refunded", "EUR", "8.00", d1, d1, "c", 1, 1, False, 0, 6, 0, 0, d1.date()),
        (3, 1, "paid", "USD", "7.50", d2, d2, "c", 1, 1, False, 0, 5, 0, 0, d2.date()),
    ]
    pays = [
        (11, 1, "card", "4242", "10.00", "captured", 10, d1, d1, "c", 1, 1, False, 0, 1, 0, 0, d1.date()),
        (11, 1, "card", "4242", "12.00", "captured", 90, d1, d1, "u", 2, 1, False, 0, 2, 0, 0, d1.date()),
        (12, 2, "card", None, "5.00", "captured", 0, d1, d1, "c", 1, 1, False, 0, 3, 0, 0, d1.date()),
        (14, 4, "bank_transfer", None, "8.00", "refunded", 0, d1, d1, "c", 1, 1, False, 0, 6, 0, 0, d1.date()),
        (13, 3, "wallet", None, "7.50", "captured", 10, d2, d2, "c", 1, 1, False, 0, 5, 0, 0, d2.date()),
    ]
    con.executemany("INSERT INTO raw.orders VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", orders)
    con.executemany("INSERT INTO raw.payments VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", pays)

    def staging(name, table):
        sql = _sql(ROOT / f"dbt/models/staging/stg_{table}.sql")
        sql = re.sub(r"\{\{\s*source\('raw',\s*'(\w+)'\)\s*\}\}", r"raw.\1", sql)
        con.execute(f"CREATE OR REPLACE VIEW stg_{table} AS {sql}")

    staging("orders", "orders")
    staging("payments", "payments")
    mart = _sql(ROOT / "dbt/models/marts/mart_daily_revenue.sql")
    mart = mart.replace("{{ ref('stg_orders') }}", "stg_orders").replace("{{ ref('stg_payments') }}", "stg_payments")
    got = con.execute(f"""
        SELECT order_date::VARCHAR, currency::VARCHAR, orders, captured_revenue::DOUBLE,
               refunded_amount::DOUBLE, failed_payments, high_risk_payments, avg_order_value::DOUBLE
        FROM ({mart}) m ORDER BY 1, 2
    """).fetchall()
    assert got == [
        ("2026-12-01", "EUR", 1, 0.0, 8.0, 0, 0, 8.0),
        ("2026-12-01", "USD", 1, 12.0, 0.0, 0, 1, 12.0),
        ("2026-12-02", "USD", 1, 7.5, 0.0, 0, 0, 7.5),
    ]
