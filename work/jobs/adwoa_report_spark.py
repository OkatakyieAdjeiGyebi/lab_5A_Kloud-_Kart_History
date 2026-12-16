#!/usr/bin/env python3
"""Spark equivalent of Adwoa's original report over raw exports.

This preserves the original report definitions: no event deduplication,
Finance corrections, or app timestamp correction, and only cancelled orders
are excluded. It is a benchmark/compatibility report, not the curated result.
"""
from __future__ import annotations

import argparse
import csv
import json
import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from atomic_io import atomic_output_path, atomic_write_text


LEGACY_EVENT = StructType([
    StructField("event_type", StringType()),
    StructField("event_ts", TimestampType()),
    StructField("product_id", IntegerType()),
])
PLATFORM_EVENT = StructType([
    StructField("event_type", StringType()),
    StructField("event_ts", TimestampType()),
    StructField("product_id", IntegerType()),
])
LEGACY_ORDER = StructType([
    StructField("order_id", StringType()),
    StructField("product_id", IntegerType()),
    StructField("quantity", IntegerType()),
    StructField("unit_price_ghs", DecimalType(12, 2)),
    StructField("discount_ghs", DecimalType(12, 2)),
    StructField("order_ts", TimestampType()),
    StructField("status", StringType()),
])
PLATFORM_ORDER = LEGACY_ORDER
PRODUCTS = StructType([
    StructField("product_id", IntegerType()),
    StructField("category", StringType()),
])
PROMOS = StructType([
    StructField("promo_code", StringType()),
    StructField("promo_name", StringType()),
    StructField("category", StringType()),
    StructField("hero_product_id", IntegerType()),
    StructField("discount_pct", IntegerType()),
    StructField("starts_at_local", StringType()),
    StructField("ends_at_local", StringType()),
])
CSV_COLUMNS = [
    "promo_code", "category", "starts_at", "views", "cart_adds",
    "purchases", "orders", "revenue_ghs", "view_to_buy",
]


def read_raw(spark, root: Path):
    clickstream = root / "clickstream"
    legacy_event_dirs = sorted({
        str(path.parent)
        for path in clickstream.glob("year=*/month=*/*.parquet")
    })
    platform_event_dirs = sorted({
        str(path.parent)
        for path in clickstream.glob("ingest_date=*/*.parquet")
    })

    event_parts = []
    if legacy_event_dirs:
        event_parts.append(
            spark.read.schema(LEGACY_EVENT).parquet(*legacy_event_dirs)
        )
    if platform_event_dirs:
        event_parts.append(
            spark.read.schema(PLATFORM_EVENT).parquet(*platform_event_dirs)
        )
    if not event_parts:
        raise RuntimeError(f"No raw clickstream exports found under {clickstream}")
    events = event_parts[0]
    for part in event_parts[1:]:
        events = events.unionByName(part)

    order_files = sorted((root / "orders").glob("export_date=*/*.parquet"))
    old_dirs = sorted({
        str(path.parent)
        for path in order_files
        if path.parent.name.split("=", 1)[-1] < "2025-08-02"
    })
    new_dirs = sorted({
        str(path.parent)
        for path in order_files
        if path.parent.name.split("=", 1)[-1] >= "2025-08-02"
    })

    order_parts = []
    if old_dirs:
        order_parts.append(spark.read.schema(LEGACY_ORDER).parquet(*old_dirs))
    if new_dirs:
        order_parts.append(spark.read.schema(PLATFORM_ORDER).parquet(*new_dirs))
    if not order_parts:
        raise RuntimeError(f"No raw order exports found under {root / 'orders'}")
    orders = order_parts[0]
    for part in order_parts[1:]:
        orders = orders.unionByName(part)

    products_path = root / "reference" / "products.parquet"
    promotions_path = root / "reference" / "promotions.csv"
    if not products_path.is_file() or not promotions_path.is_file():
        raise FileNotFoundError(
            f"Expected product and promotion references under {root / 'reference'}"
        )
    products = spark.read.schema(PRODUCTS).parquet(str(products_path))
    promos = (
        spark.read.option("header", True).schema(PROMOS).csv(str(promotions_path))
        .withColumn("starts_at", F.to_timestamp("starts_at_local", "yyyy-MM-dd HH:mm"))
        .withColumn("ends_at", F.to_timestamp("ends_at_local", "yyyy-MM-dd HH:mm"))
        .withColumn("window_date", F.to_date("starts_at"))
    )
    return events, orders, products, promos


def hourly_metrics(spark, events, orders, products):
    event_source = (
        events.join(F.broadcast(products), "product_id", "left")
        .withColumn("metric_hour", F.date_trunc("hour", F.col("event_ts")))
    )
    event_expressions = [
        F.sum(F.when(F.col("event_type") == source_name, 1).otherwise(0))
        .cast("long").alias(output_name)
        for source_name, output_name in [
            ("page_view", "views"),
            ("cart_add", "cart_adds"),
            ("purchase", "purchases"),
        ]
    ]
    events_by_category = event_source.groupBy("metric_hour", "category").agg(
        *event_expressions
    )
    events_all_categories = (
        event_source.groupBy("metric_hour").agg(*event_expressions)
        .withColumn("category", F.lit("ALL"))
    )
    event_hourly = events_by_category.unionByName(events_all_categories)

    order_source = (
        orders.join(F.broadcast(products), "product_id", "left")
        .filter(F.col("status").isNull() | (F.col("status") != "cancelled"))
        .withColumn("metric_hour", F.date_trunc("hour", F.col("order_ts")))
        .withColumn(
            "revenue",
            F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs"),
        )
    )
    orders_by_category = order_source.groupBy("metric_hour", "category").agg(
        F.countDistinct("order_id").cast("long").alias("orders"),
        F.sum("revenue").cast("decimal(20,2)").alias("revenue_ghs"),
    )
    orders_all_categories = (
        order_source.groupBy("metric_hour").agg(
            F.countDistinct("order_id").cast("long").alias("orders"),
            F.sum("revenue").cast("decimal(20,2)").alias("revenue_ghs"),
        )
        .withColumn("category", F.lit("ALL"))
    )
    return event_hourly, orders_by_category.unionByName(orders_all_categories)


def build_report(spark, events, orders, products, promos):
    windows = (
        promos.withColumn("start_hour", F.hour("starts_at"))
        .withColumn(
            "duration_seconds",
            F.unix_timestamp("ends_at") - F.unix_timestamp("starts_at"),
        )
        .withColumn(
            "end_hour",
            F.hour("starts_at") + (F.col("duration_seconds") / 3600).cast("int"),
        )
    )
    invalid = windows.filter(
        F.col("starts_at").isNull()
        | F.col("ends_at").isNull()
        | (F.minute("starts_at") != 0)
        | (F.second("starts_at") != 0)
        | (F.minute("ends_at") != 0)
        | (F.second("ends_at") != 0)
        | (~F.col("duration_seconds").isin(7200, 86400))
    )
    if invalid.limit(1).count():
        raise ValueError(
            "Promotion window is null or unsupported; hourly aggregation "
            "would change Adwoa's results"
        )

    event_hourly, order_hourly = hourly_metrics(spark, events, orders, products)
    promo_windows = windows.alias("w")
    event_hours = F.broadcast(event_hourly).alias("h")
    event_condition = (
        (F.col("h.metric_hour") >= F.col("w.starts_at"))
        & (F.col("h.metric_hour") < F.col("w.ends_at"))
        & (F.col("h.category") == F.col("w.category"))
    )
    event_metrics = (
        promo_windows.join(event_hours, event_condition, "left")
        .groupBy("w.promo_code")
        .agg(*[
            F.coalesce(F.sum(F.col(f"h.{column}")), F.lit(0))
            .cast("long").alias(column)
            for column in ("views", "cart_adds", "purchases")
        ])
    )

    order_hours = F.broadcast(order_hourly).alias("h")
    order_condition = (
        (F.col("h.metric_hour") >= F.col("w.starts_at"))
        & (F.col("h.metric_hour") < F.col("w.ends_at"))
        & (F.col("h.category") == F.col("w.category"))
    )
    order_metrics = (
        promo_windows.join(order_hours, order_condition, "left")
        .groupBy("w.promo_code")
        .agg(
            F.coalesce(F.sum(F.col("h.orders")), F.lit(0))
            .cast("long").alias("orders"),
            F.coalesce(
                F.sum(F.col("h.revenue_ghs")),
                F.lit(0).cast("decimal(20,2)"),
            ).alias("revenue_ghs"),
        )
    )

    return (
        promos.select("promo_code", "category", "starts_at")
        .join(event_metrics, "promo_code")
        .join(order_metrics, "promo_code")
        .withColumn(
            "view_to_buy",
            F.when(F.col("views") != 0, F.round(F.col("purchases") / F.col("views"), 4)),
        )
        .select(
            "promo_code", "category", "starts_at", "views", "cart_adds",
            "purchases", "orders", F.round("revenue_ghs", 2).alias("revenue_ghs"),
            "view_to_buy",
        )
        .orderBy("promo_code")
    )


def write_csv(rows, path: Path) -> None:
    with atomic_output_path(path) as temporary:
        with temporary.open("w", newline="", encoding="utf-8") as output:
            writer = csv.writer(output)
            writer.writerow(CSV_COLUMNS)
            for row in rows:
                values = row.asDict()
                starts_at = values["starts_at"]
                timestamp = starts_at.strftime("%Y-%m-%d %H:%M:%S") if starts_at else ""
                revenue = values["revenue_ghs"]
                writer.writerow([
                    values["promo_code"],
                    values["category"],
                    timestamp,
                    values["views"],
                    values["cart_adds"],
                    values["purchases"],
                    values["orders"],
                    f"{float(revenue):.2f}",
                    values["view_to_buy"] if values["view_to_buy"] is not None else "",
                ])


def compare(rows, baseline: Path) -> dict:
    if not baseline.exists():
        return {"status": "baseline_csv_missing", "path": str(baseline)}

    with baseline.open(encoding="utf-8-sig", newline="") as source:
        baseline_rows = {
            row["promo_code"]: row for row in csv.DictReader(source)
        }
    spark_rows = {row["promo_code"]: row.asDict() for row in rows}
    if baseline_rows.keys() != spark_rows.keys():
        return {
            "status": "promotion_key_mismatch",
            "pandas_rows": len(baseline_rows),
            "spark_rows": len(spark_rows),
        }

    mismatches = []
    for code, baseline_row in baseline_rows.items():
        spark_row = spark_rows[code]
        for column in ("views", "cart_adds", "purchases", "orders"):
            if int(baseline_row[column]) != int(spark_row[column]):
                mismatches.append({
                    "promo_code": code,
                    "field": column,
                    "pandas": baseline_row[column],
                    "spark": spark_row[column],
                })
        if abs(float(baseline_row["revenue_ghs"]) - float(spark_row["revenue_ghs"])) > 0.011:
            mismatches.append({
                "promo_code": code,
                "field": "revenue_ghs",
                "pandas": baseline_row["revenue_ghs"],
                "spark": str(spark_row["revenue_ghs"]),
            })
        pandas_ratio = baseline_row.get("view_to_buy", "")
        spark_ratio = spark_row.get("view_to_buy")
        ratio_mismatch = (
            (pandas_ratio == "") != (spark_ratio is None)
            or (
                pandas_ratio != ""
                and abs(float(pandas_ratio) - float(spark_ratio)) > 0.00011
            )
        )
        if ratio_mismatch:
            mismatches.append({
                "promo_code": code,
                "field": "view_to_buy",
                "pandas": pandas_ratio,
                "spark": spark_ratio,
            })

    return {
        "status": "match" if not mismatches else "mismatch",
        "promotions": len(baseline_rows),
        "mismatch_count": len(mismatches),
        "examples": mismatches[:20],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", default="/home/jovyan/data/history")
    parser.add_argument("--out", default="/home/jovyan/work/adwoa/adwoa_spark_report.csv")
    parser.add_argument("--summary", default="/home/jovyan/work/adwoa/adwoa_spark_report_summary.json")
    parser.add_argument("--compare-csv", help="Pandas report CSV from the same input dataset")
    parser.add_argument("--shuffle-partitions", type=int, default=200)
    parser.add_argument(
        "--adaptive-query-execution",
        choices=("true", "false"),
        default="true",
    )
    args = parser.parse_args()
    if args.shuffle_partitions < 1:
        parser.error("--shuffle-partitions must be a positive integer")

    root = Path(args.data_root)
    if not root.is_dir():
        parser.error(f"Data root does not exist or is not a directory: {root}")

    spark = (
        SparkSession.builder.appName("adwoa-raw-spark-report")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
        .config("spark.sql.adaptive.enabled", args.adaptive_query_execution)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    started = time.time()
    summary = {
        "input": str(root),
        "definitions": (
            "Adwoa Pandas raw-report logic; no deduplication, Finance "
            "corrections, or app time correction"
        ),
        "spark_version": spark.version,
        "shuffle_partitions": args.shuffle_partitions,
        "adaptive_query_execution": args.adaptive_query_execution,
    }
    try:
        events, orders, products, promos = read_raw(spark, root)
        summary["promotions"] = promos.count()
        report = build_report(spark, events, orders, products, promos)
        rows = report.collect()
        write_csv(rows, Path(args.out))
        summary["output_rows"] = len(rows)
        if args.compare_csv:
            summary["pandas_comparison"] = compare(rows, Path(args.compare_csv))
    finally:
        spark.stop()

    summary["elapsed_seconds"] = round(time.time() - started, 1)
    atomic_write_text(args.summary, json.dumps(summary, indent=2, default=str))
    print(json.dumps(summary, indent=2, default=str))


if __name__ == "__main__":
    main()
