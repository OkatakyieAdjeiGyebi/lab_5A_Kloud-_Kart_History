#!/usr/bin/env python3
"""Read-only source reconciliation for the Kloud Kart history exports.

All raw Parquet and CSV inputs are read with explicit schemas. The job writes
only a compact JSON summary to the report path; it never modifies raw exports
or creates curated tables.
"""
from __future__ import annotations

import argparse
import glob
import json
import re
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T

from jobs.atomic_io import atomic_write_text


def click_schema(platform: bool) -> T.StructType:
    fields = [
        T.StructField("event_id", T.StringType(), True),
        T.StructField("session_id", T.StringType(), True),
        T.StructField("customer_id", T.LongType(), True),
        T.StructField("product_id", T.IntegerType(), True),
        T.StructField("event_type", T.StringType(), True),
        T.StructField("event_ts", T.TimestampType(), True),
    ]
    if platform:
        fields.append(T.StructField("price_pesewas", T.LongType(), True))
    else:
        fields.append(T.StructField("price_ghs", T.DoubleType(), True))
    fields += [
        T.StructField("device", T.StringType(), True),
        T.StructField("city", T.StringType(), True),
        T.StructField("referrer", T.StringType(), True),
        T.StructField("order_id", T.StringType(), True),
    ]
    if platform:
        fields.append(T.StructField("app_version", T.StringType(), True))
    return T.StructType(fields)


def order_schema(customer_type: T.DataType) -> T.StructType:
    return T.StructType([
        T.StructField("order_id", T.StringType(), True),
        T.StructField("line_no", T.IntegerType(), True),
        T.StructField("customer_id", customer_type, True),
        T.StructField("product_id", T.IntegerType(), True),
        T.StructField("quantity", T.IntegerType(), True),
        T.StructField("unit_price_ghs", T.DecimalType(12, 2), True),
        T.StructField("discount_ghs", T.DecimalType(12, 2), True),
        T.StructField("promo_code", T.StringType(), True),
        T.StructField("order_ts", T.TimestampType(), True),
        T.StructField("channel", T.StringType(), True),
        T.StructField("city", T.StringType(), True),
        T.StructField("status", T.StringType(), True),
        T.StructField("exported_at", T.TimestampType(), True),
    ])


def number(row, name):
    value = row[name]
    return int(value) if value is not None else 0


def reconcile_clickstream(spark, root: Path, result: dict):
    # Storefront generations are read separately; there is no schema inference
    # or schema merge on raw files.
    click_root = root / "clickstream"
    old_click = (spark.read.schema(click_schema(False))
                 .option("recursiveFileLookup", "true")
                 .parquet(str(click_root / "year=*")))
    new_click = (spark.read.schema(click_schema(True))
                 .option("recursiveFileLookup", "true")
                 .parquet(str(click_root / "ingest_date=*")))
    old_rows = old_click.count()
    new_rows = new_click.count()
    result["raw"]["clickstream_legacy_rows"] = old_rows
    result["raw"]["clickstream_platform_rows"] = new_rows
    result["raw"]["clickstream_rows"] = old_rows + new_rows

    # Compare event IDs across the complete clickstream. JSON signatures make
    # equality checks exact for the duplicated keys and are built-in Spark SQL.
    old_sig = old_click.select(
        "event_id", F.to_json(F.struct(*[F.col(c) for c in old_click.columns]),
                              {"ignoreNullFields": "false"}).alias("payload"))
    new_sig = new_click.select(
        "event_id", F.to_json(F.struct(*[F.col(c) for c in new_click.columns]),
                              {"ignoreNullFields": "false"}).alias("payload"))
    event_versions = (old_sig.unionByName(new_sig)
                      .groupBy("event_id")
                      .agg(F.count(F.lit(1)).alias("copies"),
                           F.min("payload").alias("min_payload"),
                           F.max("payload").alias("max_payload")))
    duplicate_summary = event_versions.filter(F.col("copies") > 1).agg(
        F.count(F.lit(1)).alias("duplicate_ids"),
        F.sum(F.col("copies") - 1).alias("duplicate_rows"),
        F.sum(F.when(F.col("min_payload") != F.col("max_payload"), 1)
              .otherwise(0)).alias("conflicting_duplicate_ids"),
    ).first()
    result["events"].update({
        "distinct_duplicate_event_ids": number(duplicate_summary, "duplicate_ids"),
        "duplicate_raw_rows": number(duplicate_summary, "duplicate_rows"),
        "duplicate_ids_with_conflicting_payload": number(
            duplicate_summary, "conflicting_duplicate_ids"),
        "expected_unique_event_rows": (old_rows + new_rows
                                       - number(duplicate_summary, "duplicate_rows")),
    })
    return old_click, new_click


def read_order_exports(spark, root: Path, result: dict):
    """Read old and new order schemas and record raw export row counts."""
    order_dirs = glob.glob(str(root / "orders" / "export_date=*"))
    order_files = [str(p) for d in order_dirs for p in Path(d).glob("*.parquet")]
    old_files, new_files = [], []
    for path in order_files:
        match = re.search(r"export_date=(\d{4}-\d{2}-\d{2})", path)
        if not match:
            raise ValueError(f"Cannot identify order export date in path: {path}")
        (old_files if match.group(1) < "2025-08-02" else new_files).append(path)
    if not old_files or not new_files:
        raise ValueError(
            "Expected both legacy and platform order exports under "
            f"{root / 'orders'}"
        )

    def read_orders(files, customer_type):
        frame = spark.read.schema(order_schema(customer_type)).parquet(*files)
        return frame.withColumn(
            "export_date",
            F.regexp_extract(F.input_file_name(), r"export_date=(\d{4}-\d{2}-\d{2})", 1),
        ).withColumn("customer_id", F.col("customer_id").cast("string"))

    orders_old = read_orders(old_files, T.LongType())
    orders_new = read_orders(new_files, T.StringType())
    orders = orders_old.unionByName(orders_new)
    old_order_rows, new_order_rows = orders_old.count(), orders_new.count()
    total_order_rows = old_order_rows + new_order_rows
    result["raw"].update({
        "order_legacy_schema_rows": old_order_rows,
        "order_platform_schema_rows": new_order_rows,
        "order_rows": total_order_rows,
        "order_export_files": len(order_files),
    })
    return orders


def reconcile_order_versions(orders, result: dict) -> None:
    """Count canonical line keys and compare the November status re-export."""
    # Count raw versions and canonical line keys. The November re-export is
    # compared on every business field except status and exported_at.
    versions = (orders.groupBy("order_id", "line_no")
                .agg(F.count(F.lit(1)).alias("copies")))
    version_summary = versions.agg(
        F.count(F.lit(1)).alias("unique_line_keys"),
        F.sum(F.col("copies") - 1).alias("superseded_rows"),
    ).first()
    result["orders"].update({
        "unique_order_line_keys": number(version_summary, "unique_line_keys"),
        "superseded_export_rows": number(version_summary, "superseded_rows"),
    })

    nov_old = orders.filter(F.col("export_date") == "2025-12-02").alias("a")
    nov_new = orders.filter(F.col("export_date") == "2026-01-05").alias("b")
    keys = ["order_id", "line_no"]
    compared = nov_old.join(nov_new, keys, "inner")
    business_fields = ["customer_id", "product_id", "quantity", "unit_price_ghs",
                       "discount_ghs", "promo_code", "order_ts", "channel", "city"]
    a_sig = F.to_json(F.struct(*[F.col(f"a.{c}") for c in business_fields]),
                      {"ignoreNullFields": "false"})
    b_sig = F.to_json(F.struct(*[F.col(f"b.{c}") for c in business_fields]),
                      {"ignoreNullFields": "false"})
    reexport_summary = compared.agg(
        F.count(F.lit(1)).alias("matched_keys"),
        F.sum(F.when(F.col("a.status") != F.col("b.status"), 1)
              .otherwise(0)).alias("status_changes"),
        F.sum(F.when(a_sig != b_sig, 1).otherwise(0)).alias("other_business_field_changes"),
    ).first()
    result["orders"].update({
        "november_original_rows": nov_old.count(),
        "november_reexport_rows": nov_new.count(),
        "november_reexport_matching_keys": number(reexport_summary, "matched_keys"),
        "november_status_changes": number(reexport_summary, "status_changes"),
        "november_other_business_field_changes": number(
            reexport_summary, "other_business_field_changes"),
    })

    # Status evidence for Black Friday 2024 (no later re-export exists for it).
    black_friday = orders.filter(
        (F.col("order_ts") >= F.lit("2024-11-29 00:00:00").cast("timestamp"))
        & (F.col("order_ts") < F.lit("2024-11-30 00:00:00").cast("timestamp"))
    )
    result["orders"]["black_friday_2024_status_rows"] = {
        row["status"]: int(row["count"])
        for row in black_friday.groupBy("status").count().collect()
    }


def reconcile_corrections(spark, root: Path, orders, result: dict) -> None:
    """Count Finance correction duplicates, conflicts, and matching order lines."""
    keys = ["order_id", "line_no"]
    # Finance correction rows are kept separate from order lines. Exact
    # duplicates are counted; unmatched correction keys remain unresolved.
    correction_schema = T.StructType([
        T.StructField("order_id", T.StringType(), True),
        T.StructField("line_no", T.IntegerType(), True),
        T.StructField("correct_discount_ghs", T.DecimalType(12, 2), True),
        T.StructField("reason", T.StringType(), True),
        T.StructField("raised_on", T.StringType(), True),
    ])
    correction_path = str(root / "corrections" / "finance_corrections.csv")
    corrections = (spark.read.schema(correction_schema).option("header", "true")
                   .option("mode", "FAILFAST").csv(correction_path))
    correction_cols = ["order_id", "line_no", "correct_discount_ghs", "reason", "raised_on"]
    correction_rows = corrections.count()
    exact_counts = corrections.groupBy(*correction_cols).count()
    exact_summary = exact_counts.agg(
        F.count(F.lit(1)).alias("distinct_rows"),
        F.sum(F.when(F.col("count") > 1, F.col("count") - 1)
              .otherwise(0)).alias("duplicate_rows"),
    ).first()
    unique_corrections = corrections.dropDuplicates(correction_cols)
    key_conflicts = (unique_corrections.groupBy("order_id", "line_no")
                     .agg(F.countDistinct("correct_discount_ghs", "reason", "raised_on")
                          .alias("variants"))
                     .filter(F.col("variants") > 1).count())
    correction_keys = unique_corrections.select("order_id", "line_no")
    matched_lines = (orders.select("order_id", "line_no", "discount_ghs")
                     .join(F.broadcast(correction_keys), keys, "inner"))
    matched_keys = matched_lines.select(*keys).dropDuplicates(keys)
    matched_count = matched_keys.count()
    total_unique_keys = correction_keys.dropDuplicates(keys).count()
    zero_discount_count = (matched_lines.filter(F.col("discount_ghs") == F.lit(0))
                           .select(*keys).dropDuplicates(keys).count())
    reason_counts = {r["reason"]: int(r["count"])
                     for r in corrections.groupBy("reason").count().collect()}
    result["corrections"].update({
        "raw_rows": correction_rows,
        "distinct_full_rows": number(exact_summary, "distinct_rows"),
        "exact_duplicate_rows": number(exact_summary, "duplicate_rows"),
        "unique_keys": total_unique_keys,
        "conflicting_keys": key_conflicts,
        "matched_unique_keys": matched_count,
        "unmatched_unique_keys": total_unique_keys - matched_count,
        "matched_lines_with_zero_current_discount": zero_discount_count,
        "raw_rows_by_reason": reason_counts,
    })


def reconcile_order_time_shifts(spark, old_click, new_click, orders, result: dict) -> None:
    """Compare app order timestamps with linked purchase-event times."""
    # Event-gap evidence for app lines, using purchase events matched by order
    # and product. Aggregate events first so a many-event join cannot multiply
    # order lines. The wide time range includes unshifted May 2026 edge cases;
    # the gap, not the date, is the correction criterion.
    old_purchase = old_click.filter(F.col("event_type") == "purchase").select(
        "order_id", "product_id", "event_ts")
    new_purchase = new_click.filter(F.col("event_type") == "purchase").select(
        "order_id", "product_id", "event_ts")
    purchase_latest = (old_purchase.unionByName(new_purchase)
                       .filter(F.col("order_id").isNotNull() & F.col("product_id").isNotNull())
                       .groupBy("order_id", "product_id")
                       .agg(F.max("event_ts").alias("purchase_ts")))
    line_orders = (orders.select("order_id", "line_no", "product_id", "order_ts", "channel")
                   .dropDuplicates(["order_id", "line_no"])
                   .filter((F.col("channel") == "app")
                           & (F.col("order_ts") >= F.lit("2025-02-28 00:00:00").cast("timestamp"))
                           & (F.col("order_ts") < F.lit("2026-05-02 00:00:00").cast("timestamp")))
                   .alias("o"))
    time_matches = line_orders.join(purchase_latest.alias("p"), ["order_id", "product_id"], "left")
    time_matches = time_matches.withColumn(
        "gap_seconds", F.unix_timestamp("order_ts") - F.unix_timestamp("purchase_ts"))
    time_summary = time_matches.agg(
        F.count(F.lit(1)).alias("app_lines_in_check_range"),
        F.sum(F.when(F.col("purchase_ts").isNotNull(), 1).otherwise(0)).alias("matched_lines"),
        F.sum(F.when(F.col("gap_seconds").between(3600, 3660), 1).otherwise(0))
         .alias("one_hour_shift_candidates"),
        F.sum(F.when(F.col("gap_seconds").between(0, 120), 1).otherwise(0))
         .alias("normal_short_gap_lines"),
        F.sum(F.when(F.col("purchase_ts").isNull(), 1).otherwise(0)).alias("unmatched_lines"),
    ).first()
    result["time_shift_evidence"] = {
        "app_lines_in_check_range": number(time_summary, "app_lines_in_check_range"),
        "matched_lines": number(time_summary, "matched_lines"),
        "one_hour_shift_candidates": number(time_summary, "one_hour_shift_candidates"),
        "normal_short_gap_lines": number(time_summary, "normal_short_gap_lines"),
        "unmatched_lines": number(time_summary, "unmatched_lines"),
        "rule_under_review": (
            "app channel and purchase gap 3600..3660 seconds; "
            "no date-only correction"
        ),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", default="/home/jovyan/data/history")
    parser.add_argument("--report", default="/home/jovyan/work/reconciliation_summary.json")
    args = parser.parse_args()
    root = Path(args.data_root)
    report_path = Path(args.report)
    if not root.is_dir():
        parser.error(f"Data root does not exist or is not a directory: {root}")

    spark = (
        SparkSession.builder.appName("kloud-kart-source-reconciliation")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    result = {
        "data_root": str(root),
        "session_timezone": spark.conf.get("spark.sql.session.timeZone"),
        "raw": {},
        "events": {},
        "orders": {},
        "corrections": {},
        "time_shift_evidence": {},
    }
    try:
        old_click, new_click = reconcile_clickstream(spark, root, result)
        orders = read_order_exports(spark, root, result)
        reconcile_order_versions(orders, result)
        reconcile_corrections(spark, root, orders, result)
        reconcile_order_time_shifts(
            spark, old_click, new_click, orders, result
        )
    finally:
        spark.stop()

    atomic_write_text(report_path, json.dumps(result, indent=2, sort_keys=True))
    print(json.dumps(result, indent=2, sort_keys=True))
    print(f"Wrote summary: {report_path}")


if __name__ == "__main__":
    main()
