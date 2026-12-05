"""Curate the CDC landing zone into the date-partitioned curated layout.

    python -m dataplatform.orchestration.lake_ingest --date 2026-12-01 [--try-number N --fail-on-try 1]

The landing zone (raw/<table>/date=<landing day>/) is the sink's change log,
partitioned by the day a file *landed*. The curated layer reorganizes it by
**business date**: curated/<table>/date=<D>/data.parquet holds the current
state (latest change per key by LSN, then Kafka offset; deletes dropped) of
every record whose created_at falls on day D (UTC).

Idempotent per data interval: the run for day D rebuilds that one object
from the full change log and overwrites it, so re-running or backfilling a
day always yields the same content. A manifest next to it records row
counts and a content checksum for that interval (run report evidence).

--fail-on-try lets the retry demonstration fail the first attempt on
purpose (Airflow passes ti.try_number); it never triggers otherwise.
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import sys
import time
from datetime import date, datetime, timedelta, timezone

from minio import Minio

from dataplatform import lineage
from dataplatform.config import settings
from dataplatform.warehouse.duck import connect, init_raw

KEYS = {"customers": "customer_id", "orders": "order_id", "payments": "payment_id"}


def curate_select(table: str) -> str:
    """Rebuild one business-date slice from the full change log.

    Latest change per key wins (`_lsn`, then `_kafka_offset`). A delete as
    the latest change drops the key. The two bound parameters are the UTC
    interval [start, end). Re-running the statement is idempotent: it reads
    the whole log and the caller overwrites that day's object.
    """
    key = KEYS[table]
    return f"""
            WITH ranked AS (
                SELECT *, row_number() OVER (PARTITION BY {key}
                         ORDER BY _lsn DESC NULLS LAST, _kafka_offset DESC) AS _rn
                FROM raw.{table})
            SELECT * EXCLUDE (_rn, date) FROM ranked
            WHERE _rn = 1 AND _op <> 'd'
              AND created_at >= ?::timestamptz AND created_at < ?::timestamptz
            ORDER BY {key}"""


def curate(day: date, tables: list[str] | None = None) -> dict:
    s = settings()
    con = connect(":memory:")
    init_raw(con)
    lo = datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
    hi = lo + timedelta(days=1)
    s3 = Minio(s.s3_host, access_key=s.s3_access_key, secret_key=s.s3_secret_key, secure=s.s3_secure)
    out = {"interval_start": lo.isoformat(), "interval_end": hi.isoformat(), "tables": {}}
    for table in tables or s.tables:
        cur_sql = curate_select(table)
        con.execute(f"CREATE OR REPLACE TEMP TABLE cur AS {cur_sql}", [lo, hi])
        rows = con.execute("SELECT count(*) FROM cur").fetchone()[0]
        # Content checksum independent of file encoding: order-insensitive hash of rows.
        checksum = con.execute("SELECT coalesce(bit_xor(hash(cur)), 0)::UBIGINT::VARCHAR FROM cur").fetchone()[0]
        target = f"s3://{s.lake_bucket}/curated/{table}/date={day.isoformat()}/data.parquet"
        con.execute(f"COPY cur TO '{target}' (FORMAT parquet, COMPRESSION zstd)")
        out["tables"][table] = {"rows": rows, "checksum": checksum, "object": target}
    manifest = json.dumps(out, indent=2).encode()
    s3.put_object(s.lake_bucket, f"curated/_manifests/date={day.isoformat()}.json", io.BytesIO(manifest),
                  len(manifest), content_type="application/json")
    return out


def emit_lineage(day: date, result: dict, started: float) -> None:
    s = settings()
    parent = os.environ.get("OPENLINEAGE_PARENT_ID", "")  # "<namespace>/<job>/<run id>" from Airflow
    facets = {}
    if parent.count("/") >= 2:
        ns, rest = parent.split("/", 1)
        job, run = rest.rsplit("/", 1)
        facets["parent"] = lineage._facet("ParentRunFacet", job={"namespace": ns, "name": job}, run={"runId": run})
    for table, t in result["tables"].items():
        run_id = lineage.new_run_id()  # one run per job: a shared id would merge the three jobs' runs
        inp = {"namespace": lineage.lake_ns(s), "name": f"raw/{table}"}
        out = {"namespace": lineage.lake_ns(s), "name": f"curated/{table}"}
        for ev, ts in (("START", started), ("COMPLETE", time.time())):
            lineage.emit(s.openlineage_url, ev, s.lineage_namespace, f"lake_ingest.curate.{table}", run_id, ts,
                         [inp], [out], run_facets=facets)


def main(argv=None) -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--date", required=True, help="data interval start (YYYY-MM-DD, UTC)")
    p.add_argument("--table", action="append")
    p.add_argument("--try-number", type=int, default=1)
    p.add_argument("--fail-on-try", type=int, default=0, help="demo: fail when try number equals this")
    a = p.parse_args(argv)
    if a.fail_on_try and a.try_number == a.fail_on_try:
        print(f"injected transient failure on try {a.try_number} (retry demonstration)", file=sys.stderr)
        return 75
    started = time.time()
    day = date.fromisoformat(a.date)
    result = curate(day, a.table)
    emit_lineage(day, result, started)
    print(json.dumps({"curated": result, "seconds": round(time.time() - started, 2)}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
