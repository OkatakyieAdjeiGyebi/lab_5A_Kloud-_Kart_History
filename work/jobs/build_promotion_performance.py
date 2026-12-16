#!/usr/bin/env python3
"""Build promotion-window metrics against nearby, promotion-free control windows."""
from __future__ import annotations

import argparse
import json
import time

from pyspark.sql import SparkSession, Window, functions as F

from atomic_io import atomic_write_text

CATALOG = "lake.kloudkart"
PROMOTIONS = f"{CATALOG}.promotions"
EVENTS = f"{CATALOG}.shopper_events"
ORDERS = f"{CATALOG}.order_lines"
PRODUCTS = f"{CATALOG}.products"
OUTPUT = f"{CATALOG}.promotion_performance"
HISTORY_START = "2024-10-01"
HISTORY_END = "2026-09-30"
CONTROL_DAYS_EACH_SIDE = 56
CONTROL_WINDOWS = 8
MIN_CONTROL_WINDOWS = 4
DARK_DAYS = ["2025-07-12", "2025-07-13"]
METRICS = ["views", "cart_adds", "purchases", "orders", "net_revenue_ghs"]


def make_windows(spark):
    promos = (spark.table(PROMOTIONS)
              .select("promo_code", "promo_name", "category", "discount_pct",
                      "timezone", "starts_at", "ends_at")
              .withColumn("promo_date", F.to_date("starts_at"))
              .withColumn("duration_seconds",
                          F.unix_timestamp("ends_at") - F.unix_timestamp("starts_at"))
              .withColumn("start_hour", F.hour("starts_at"))
              .withColumn("end_hour", F.hour("starts_at") +
                          ((F.col("duration_seconds") / 3600).cast("int"))))

    invalid = promos.filter(
        (F.col("starts_at").isNull()) | (F.col("ends_at").isNull()) |
        (F.minute("starts_at") != 0) | (F.second("starts_at") != 0) |
        (F.minute("ends_at") != 0) | (F.second("ends_at") != 0) |
        (~F.col("duration_seconds").isin(7200, 86400))
    )
    if invalid.limit(1).count():
        raise ValueError("Promotion windows must be whole-hour 2-hour or 24-hour windows")

    campaign_dates = promos.select(F.col("promo_date").alias("campaign_date")).distinct()
    candidates = (promos
        .select("promo_code", "promo_date")
        .withColumn("control_date", F.explode(F.sequence(
            F.date_sub("promo_date", CONTROL_DAYS_EACH_SIDE),
            F.date_add("promo_date", CONTROL_DAYS_EACH_SIDE))))
        .filter((F.dayofweek("control_date") == F.dayofweek("promo_date")) &
                (F.col("control_date") >= F.lit(HISTORY_START).cast("date")) &
                (F.col("control_date") <= F.lit(HISTORY_END).cast("date")) &
                (F.col("control_date") != F.col("promo_date")))
        .join(campaign_dates,
              F.col("control_date") == F.col("campaign_date"), "left_anti")
        .filter(~F.col("control_date").isin(DARK_DAYS))
        .withColumn("distance_days", F.abs(F.datediff("control_date", "promo_date")))
        .withColumn("control_rank", F.row_number().over(
            Window.partitionBy("promo_code").orderBy("distance_days", "control_date")))
        .filter(F.col("control_rank") <= CONTROL_WINDOWS)
        .select("promo_code", "control_date"))

    actual = (promos
        .withColumn("window_type", F.lit("promotion"))
        .withColumn("control_date", F.lit(None).cast("date"))
        .withColumn("window_date", F.col("promo_date"))
        .withColumn("window_start", F.col("starts_at")))
    controls = (promos.join(candidates, "promo_code")
        .withColumn("window_type", F.lit("control"))
        .withColumn("window_date", F.col("control_date"))
        .withColumn("window_start", F.to_timestamp(F.concat_ws(
            " ", F.date_format("control_date", "yyyy-MM-dd"),
            F.date_format("starts_at", "HH:mm:ss")))))
    windows = actual.unionByName(controls, allowMissingColumns=True)
    return (windows
        .withColumn("window_id", F.concat_ws("::", "promo_code", "window_type",
                    F.coalesce(F.date_format("control_date", "yyyy-MM-dd"),
                               F.lit("actual"))))
        .select("window_id", "promo_code", "promo_name", "category", "discount_pct",
                "timezone", "window_type", "control_date", "window_date",
                "window_start", "start_hour", "end_hour"))


def event_window_metrics(spark, windows):
    products = F.broadcast(spark.table(PRODUCTS).select("product_id", "category"))
    source = (spark.table(EVENTS)
        .join(products, "product_id", "left")
        .withColumn("metric_date", F.to_date("event_ts"))
        .withColumn("metric_hour", F.hour("event_ts")))
    measures = [
        F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0))
         .cast("long").alias("views"),
        F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0))
         .cast("long").alias("cart_adds"),
        F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0))
         .cast("long").alias("purchases"),
    ]
    by_category = source.groupBy("metric_date", "metric_hour", "category").agg(*measures)
    all_categories = (source.groupBy("metric_date", "metric_hour").agg(*measures)
                      .withColumn("category", F.lit("ALL")))
    hourly = by_category.unionByName(all_categories)
    w, h = windows.alias("w"), F.broadcast(hourly).alias("h")
    condition = ((F.col("w.window_date") == F.col("h.metric_date")) &
                 (F.col("h.metric_hour") >= F.col("w.start_hour")) &
                 (F.col("h.metric_hour") < F.col("w.end_hour")) &
                 (F.col("w.category") == F.col("h.category")))
    return (w.join(h, condition, "left")
        .groupBy("w.window_id")
        .agg(*[F.coalesce(F.sum(F.col(f"h.{name}")), F.lit(0)).cast("long").alias(name)
               for name in ("views", "cart_adds", "purchases")]))


def order_window_metrics(spark, windows):
    products = F.broadcast(spark.table(PRODUCTS).select("product_id", "category"))
    source = (spark.table(ORDERS)
        .filter(F.col("status") != "cancelled")
        .join(products, "product_id", "left")
        .withColumn("metric_date", F.to_date("order_ts_corrected"))
        .withColumn("metric_hour", F.hour("order_ts_corrected")))
    by_category = (source.groupBy("metric_date", "metric_hour", "category")
        .agg(F.countDistinct("order_id").cast("long").alias("orders"),
             F.sum("net_revenue_corrected_ghs").alias("net_revenue_ghs")))
    all_categories = (source.groupBy("metric_date", "metric_hour")
        .agg(F.countDistinct("order_id").cast("long").alias("orders"),
             F.sum("net_revenue_corrected_ghs").alias("net_revenue_ghs"))
        .withColumn("category", F.lit("ALL")))
    hourly = by_category.unionByName(all_categories)
    w, h = windows.alias("w"), F.broadcast(hourly).alias("h")
    condition = ((F.col("w.window_date") == F.col("h.metric_date")) &
                 (F.col("h.metric_hour") >= F.col("w.start_hour")) &
                 (F.col("h.metric_hour") < F.col("w.end_hour")) &
                 (F.col("w.category") == F.col("h.category")))
    return (w.join(h, condition, "left")
        .groupBy("w.window_id")
        .agg(F.coalesce(F.sum(F.col("h.orders")), F.lit(0)).cast("long").alias("orders"),
             F.coalesce(F.sum(F.col("h.net_revenue_ghs")),
                        F.lit(0).cast("decimal(20,2)")).alias("net_revenue_ghs")))


def build(spark):
    windows = make_windows(spark)
    events = event_window_metrics(spark, windows)
    orders = order_window_metrics(spark, windows)
    values = (windows.join(events, "window_id", "left")
              .join(orders, "window_id", "left")
              .fillna(0, subset=["views", "cart_adds", "purchases", "orders",
                                 "net_revenue_ghs"]))

    actual = (values.filter(F.col("window_type") == "promotion")
        .select("promo_code", "promo_name", "category", "discount_pct", "timezone",
                F.col("window_start").alias("starts_at"), "window_date",
                F.col("views").alias("promotion_views"),
                F.col("cart_adds").alias("promotion_cart_adds"),
                F.col("purchases").alias("promotion_purchases"),
                F.col("orders").alias("promotion_orders"),
                F.col("net_revenue_ghs").alias("promotion_net_revenue_ghs")))
    controls = (values.filter(F.col("window_type") == "control")
        .groupBy("promo_code")
        .agg(F.count("*").alias("control_window_count"),
             F.sort_array(F.collect_list("control_date")).alias("control_dates"),
             *[F.avg(name).alias(f"baseline_avg_{name}") for name in METRICS]))
    result = actual.join(controls, "promo_code", "left")
    result = result.withColumn("comparison_rule", F.lit(
        "Nearest 8 non-promotion dates within +/-56 days; same weekday, category, "
        "start time and duration; July 12-13 2025 excluded"))
    result = result.withColumn("baseline_status",
        F.when(F.col("control_window_count") >= MIN_CONTROL_WINDOWS, "sufficient")
         .otherwise("insufficient_control_windows"))

    for metric in METRICS:
        promo_col = f"promotion_{metric}"
        baseline_col = f"baseline_avg_{metric}"
        result = result.withColumn(f"{metric}_lift",
            F.when(F.col("baseline_status") == "sufficient",
                   F.col(promo_col) - F.col(baseline_col)))
        result = result.withColumn(f"{metric}_lift_pct",
            F.when((F.col("baseline_status") == "sufficient") &
                   (F.col(baseline_col) != 0),
                   (F.col(promo_col).cast("double") - F.col(baseline_col).cast("double"))
                    / F.col(baseline_col).cast("double") * 100.0))

    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--summary", default="/home/jovyan/work/promotion_performance_summary.json")
    args = parser.parse_args()
    spark = (SparkSession.builder.appName("kloudkart-promotion-performance")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    started = time.time()
    try:
        result = build(spark)
        expected = spark.table(PROMOTIONS).count()
        (result.writeTo(OUTPUT).using("iceberg")
         .tableProperty("write.parquet.compression-codec", "zstd")
         .createOrReplace())
        committed = spark.table(OUTPUT)
        rows, insufficient = committed.agg(
            F.count("*").alias("promotions"),
            F.count_if(F.col("baseline_status") != "sufficient").alias("insufficient_baselines")
        ).first()
        if rows != expected:
            raise RuntimeError(f"Wrote {rows} promotion rows; expected {expected}")
        summary = {"table": OUTPUT, "promotions": rows,
                   "insufficient_baselines": insufficient,
                   "elapsed_seconds": round(time.time() - started, 1),
                   "comparison_rule": (
                       "nearest 8 promotion-free same-weekday windows within +/-56 days; "
                       "same category, start time and duration; at least 4 required for lift"
                   )}
    finally:
        spark.stop()
    atomic_write_text(args.summary, json.dumps(summary, indent=2))
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
