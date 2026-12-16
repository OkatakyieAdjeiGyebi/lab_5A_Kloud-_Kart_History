#!/usr/bin/env python3
"""Maintain Kloud Kart Iceberg tables with measured, conservative operations.

Defaults to a metadata report and dry-run orphan scan. Compaction and snapshot
expiration require explicit flags; orphan deletion is separately opt-in.
"""
from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import SparkSession

from atomic_io import atomic_write_text

CATALOG = "lake.kloudkart"
TABLES = ["shopper_events", "event_replays", "order_line_versions", "order_lines",
          "products", "promotions", "finance_corrections", "promotion_performance"]


def ident(name: str) -> str:
    if name not in TABLES:
        raise ValueError(f"Unknown table: {name}")
    return f"{CATALOG}.{name}"


def call(spark, proc: str, table: str, extra: str = ""):
    full = ident(table)
    sql = f"CALL lake.system.{proc}(table => '{full}'{extra})"
    return [r.asDict(recursive=True) for r in spark.sql(sql).collect()]


def inspect_and_maintain(spark, name: str, args) -> dict:
    full = ident(name)
    if not spark.catalog.tableExists(full):
        return {"status": "table_missing"}

    entry = {
        "files_before": spark.sql(f"SELECT count(*) n FROM {full}.files").first()["n"],
        "snapshots_before": spark.sql(f"SELECT count(*) n FROM {full}.snapshots").first()["n"],
    }
    cutoff = (datetime.now(timezone.utc).replace(microsecond=0) - timedelta(days=30))
    cutoff_sql = cutoff.strftime("%Y-%m-%d %H:%M:%S")

    if args.compact:
        entry["rewrite"] = call(
            spark,
            "rewrite_data_files",
            name,
            ", strategy => 'binpack', options => "
            "map('target-file-size-bytes','134217728','min-input-files','5')",
        )
    if args.expire_snapshots:
        entry["expire_snapshots"] = call(
            spark,
            "expire_snapshots",
            name,
            f", older_than => TIMESTAMP '{cutoff_sql}', retain_last => 10",
        )
    if args.scan_orphans:
        dry_run = "false" if args.remove_orphans else "true"
        entry["orphan_scan"] = call(
            spark,
            "remove_orphan_files",
            name,
            f", older_than => TIMESTAMP '{cutoff_sql}', dry_run => {dry_run}",
        )

    entry["files_after"] = spark.sql(f"SELECT count(*) n FROM {full}.files").first()["n"]
    entry["snapshots_after"] = spark.sql(f"SELECT count(*) n FROM {full}.snapshots").first()["n"]
    return entry


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--tables", nargs="+", choices=TABLES, default=TABLES)
    p.add_argument("--compact", action="store_true", help="bin-pack files below 128 MiB")
    p.add_argument(
        "--expire-snapshots",
        action="store_true",
        help="retain 30 days and at least 10 snapshots",
    )
    p.add_argument(
        "--scan-orphans",
        action="store_true",
        help="run an orphan-file dry run (does not delete files)",
    )
    p.add_argument(
        "--remove-orphans",
        action="store_true",
        help="delete files orphaned for at least 30 days; requires --scan-orphans",
    )
    p.add_argument(
        "--summary",
        type=Path,
        default=Path("/home/jovyan/work/maintenance_summary.json"),
    )
    args = p.parse_args()
    if args.remove_orphans and not args.scan_orphans:
        p.error("--remove-orphans requires --scan-orphans")
    spark = (SparkSession.builder.appName("kloudkart-iceberg-maintenance")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    started = time.time()
    out = {"started_utc": datetime.now(timezone.utc).isoformat(), "tables": {}}
    try:
        for name in args.tables:
            out["tables"][name] = inspect_and_maintain(spark, name, args)
    finally:
        spark.stop()
    out["elapsed_seconds"] = round(time.time() - started, 1)
    atomic_write_text(args.summary, json.dumps(out, indent=2, default=str))
    print(json.dumps(out, indent=2, default=str))


if __name__ == "__main__":
    main()
