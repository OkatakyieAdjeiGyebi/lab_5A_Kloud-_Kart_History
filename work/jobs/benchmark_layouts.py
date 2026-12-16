#!/usr/bin/env python3
"""Compare small Iceberg file layouts on a deterministic 1% curated-event sample."""
from __future__ import annotations

import json
import time
from datetime import timedelta
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T

SOURCE = "lake.kloudkart.shopper_events"
CATALOG = "layoutbench"
WAREHOUSE = "file:///tmp/kk_layout_benchmark_20261216"
TARGET_BYTES = 32 * 1024 * 1024


def size_for(path: str, spark) -> int:
    fs_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = fs_path.getFileSystem(spark._jsc.hadoopConfiguration())
    return int(fs.getFileStatus(fs_path).getLen())


def main():
    spark = (SparkSession.builder.appName("kloudkart-layout-benchmark")
             .config(f"spark.sql.catalog.{CATALOG}",
                     "org.apache.iceberg.spark.SparkCatalog")
             .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
             .config(f"spark.sql.catalog.{CATALOG}.warehouse", WAREHOUSE)
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.bench")
    sample = (spark.table(SOURCE)
              .filter(F.pmod(F.hash("event_id"), F.lit(100)) == 0)
              .persist())
    sample_rows = sample.count()
    bounds = sample.agg(F.max("event_date").alias("end")).first()
    end = bounds["end"]
    start = end - timedelta(days=89)
    start_month = start.replace(day=1)
    end_month = end.replace(day=1)
    variants = [
        ("monthly_zstd", True, "zstd"),
        ("unpartitioned_zstd", False, "zstd"),
        ("monthly_snappy", True, "snappy"),
    ]
    results = []
    for name, monthly, codec in variants:
        table = f"{CATALOG}.bench.{name}"
        writer = (sample.writeTo(table).using("iceberg")
                  .tableProperty("write.parquet.compression-codec", codec)
                  .tableProperty("write.target-file-size-bytes", str(TARGET_BYTES)))
        if monthly:
            writer = writer.partitionedBy(F.months("event_month"))
        started = time.perf_counter()
        writer.createOrReplace()
        write_seconds = round(time.perf_counter() - started, 2)

        metadata = spark.table(table + ".files")
        if monthly:
            files = metadata.select("file_path", "file_size_in_bytes", "partition").collect()
            start_month_index = (start_month.year - 1970) * 12 + start_month.month - 1
            end_month_index = (end_month.year - 1970) * 12 + end_month.month - 1
            planned_files = [r for r in files
                             if start_month_index <= r["partition"].asDict().get("event_month_month", -1)
                             <= end_month_index]
        else:
            files = metadata.select("file_path", "file_size_in_bytes").collect()
            planned_files = files
        size_map = {r["file_path"]: int(r["file_size_in_bytes"]) for r in files}
        query = (spark.table(table)
                 .filter((F.col("event_date") >= F.lit(start)) &
                         (F.col("event_date") <= F.lit(end)) &
                         (F.col("event_month") >= F.lit(start_month)) &
                         (F.col("event_month") <= F.lit(end_month)))
                 .groupBy("event_date").count())
        planned_bytes = sum(int(r["file_size_in_bytes"]) for r in planned_files)
        expected_days = query.count()  # warm the query path once before timing
        query_times = []
        output_rows = expected_days
        for _ in range(3):
            started = time.perf_counter()
            output_rows = query.count()
            query_times.append(round(time.perf_counter() - started, 2))
            if output_rows != expected_days:
                raise RuntimeError(f"Layout result changed for {table}")
        query_seconds = round(sorted(query_times)[1], 2)
        results.append({
            "table": table,
            "partitioning": "month(event_month)" if monthly else "unpartitioned",
            "compression": codec,
            "target_file_bytes": TARGET_BYTES,
            "sample_rows": sample_rows,
            "file_count": len(files),
            "total_file_bytes": sum(size_map.values()),
            "average_file_bytes": round(sum(size_map.values()) / max(1, len(files))),
            "90_day_query_output_days": output_rows,
            "90_day_query_planned_file_count": len(planned_files),
            "90_day_query_planned_file_bytes": planned_bytes,
            "write_seconds": write_seconds,
            "90_day_query_seconds_runs": query_times,
            "90_day_query_seconds_median": query_seconds,
        })
        spark.catalog.clearCache()
    report = {
        "source_table": SOURCE,
        "sample_rule": "pmod(hash(event_id),100)=0; deterministic; all months",
        "sample_rows": sample_rows,
        "query_window": {"start": str(start), "end": str(end)},
        "timing_method": "one warm-up query then median of three measured actions per layout",
        "query_bytes_definition": "total physical bytes of Iceberg data files eligible after partition pruning; an upper bound before row-group and column pruning",
        "variants": results,
        "runtime": {"spark": spark.version, "cores": 4, "memory_gib": 6},
    }
    out = Path("/home/jovyan/work/file_layout_benchmark.json")
    out.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))
    sample.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
