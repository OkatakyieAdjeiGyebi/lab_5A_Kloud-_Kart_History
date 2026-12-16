#!/usr/bin/env python3
"""Re-run and record the 90-day Adwoa improvement query with table snapshots."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from atomic_io import atomic_write_text

TABLES = (
    "lake.kloudkart.shopper_events",
    "lake.kloudkart.order_lines",
)


def current_snapshot(spark: SparkSession, table: str) -> str:
    row = spark.sql(
        f"SELECT snapshot_id FROM {table}.snapshots "
        "ORDER BY committed_at DESC LIMIT 1"
    ).first()
    if row is None:
        raise RuntimeError(f"No committed Iceberg snapshot found for {table}")
    return str(row["snapshot_id"])


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--sql",
        type=Path,
        default=Path("/home/jovyan/work/adwoa/analyst_improvement.sql"),
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=Path("/home/jovyan/work/adwoa/improvement_validation.json"),
    )
    args = parser.parse_args()
    query_text = args.sql.read_text(encoding="utf-8")

    spark = (
        SparkSession.builder.appName("validate-adwoa-improvement")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        result_frame = spark.sql(query_text)
        row = result_frame.agg(
            F.count("*").alias("daily_category_rows"),
            F.min("business_date").alias("start_date"),
            F.max("business_date").alias("end_date"),
            F.sum("views").alias("views"),
            F.sum("cart_adds").alias("cart_adds"),
            F.sum("purchase_events").alias("purchase_events"),
            F.sum("orders").alias("category_orders_sum"),
            F.sum("net_revenue_ghs").alias("net_revenue_ghs"),
        ).first().asDict()

        start_date, end_date = row["start_date"], row["end_date"]
        orders = spark.table(TABLES[1]).filter(
            (F.col("order_date") >= F.lit(start_date))
            & (F.col("order_date") <= F.lit(end_date))
            & (F.col("order_month") >= F.trunc(F.lit(start_date), "month"))
            & (F.col("order_month") <= F.trunc(F.lit(end_date), "month"))
            & (F.col("status").isNull() | (F.col("status") != "cancelled"))
        )
        distinct_orders = orders.agg(
            F.countDistinct("order_id").alias("distinct_orders")
        ).first()["distinct_orders"]

        result = {
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "cohort": os.environ.get("COHORT"),
            "spark_version": spark.version,
            "sql_path": str(args.sql),
            "sql_sha256": hashlib.sha256(args.sql.read_bytes()).hexdigest(),
            "table_snapshots": {
                table: current_snapshot(spark, table) for table in TABLES
            },
            "daily_category_rows": row["daily_category_rows"],
            "start_date": str(start_date),
            "end_date": str(end_date),
            "views": row["views"],
            "cart_adds": row["cart_adds"],
            "purchase_events": row["purchase_events"],
            "category_orders_sum": row["category_orders_sum"],
            "distinct_orders_window": distinct_orders,
            "orders_measure_note": (
                "category_orders_sum adds distinct day/category counts; an order "
                "with lines in multiple categories is counted in each category. "
                "Use distinct_orders_window for the period-wide unique order count."
            ),
            "net_revenue_ghs": float(row["net_revenue_ghs"]),
        }
    finally:
        spark.stop()

    text = json.dumps(result, indent=2, sort_keys=True)
    atomic_write_text(args.out, text)
    print(text)


if __name__ == "__main__":
    main()
