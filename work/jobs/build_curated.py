#!/usr/bin/env python3
"""Build or reprocess Kloud Kart's curated Iceberg history.

    spark-submit build_curated.py --mode full
    spark-submit build_curated.py --mode month --month 2026-02

Raw exports are never modified. All timestamps are UTC (Ghana local time).

Why it is fast:
  * row counts and time ranges come from Parquet footers, not from Spark scans;
  * only event_id is shuffled to find replays, never the full event rows;
  * events are written without an extra repartitioning shuffle;
  * small results that are reused are persisted once.

Run --mode full once before the first --mode month run.
"""
from __future__ import annotations

import argparse
import csv
import json
import time
from datetime import datetime, timedelta
from pathlib import Path

import pyarrow.parquet as pq
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from atomic_io import atomic_write_text

CATALOG = "lake.kloudkart"
EVENTS = f"{CATALOG}.shopper_events"
EVENT_REPLAYS = f"{CATALOG}.event_replays"
ORDER_VERSIONS = f"{CATALOG}.order_line_versions"
ORDER_LINES = f"{CATALOG}.order_lines"
PRODUCTS = f"{CATALOG}.products"
PROMOTIONS = f"{CATALOG}.promotions"
CORRECTIONS = f"{CATALOG}.finance_corrections"

LINE_KEY = ["order_id", "line_no"]
MONEY = "decimal(12,2)"

# ---------------------------------------------------------------- data contracts
# Column -> Arrow type, exactly as exported. Any difference stops the run.
LEGACY_EVENT = {
    "event_id": "string", "session_id": "string", "customer_id": "int64",
    "product_id": "int32", "event_type": "string", "event_ts": "timestamp[us]",
    "price_ghs": "double", "device": "string", "city": "string",
    "referrer": "string", "order_id": "string",
}
PLATFORM_EVENT = {
    **{k: v for k, v in LEGACY_EVENT.items() if k != "price_ghs"},
    "event_ts": "timestamp[us, tz=UTC]", "price_pesewas": "int64",
    "app_version": "string",
}
LEGACY_ORDER = {
    "order_id": "string", "line_no": "int32", "customer_id": "int64",
    "product_id": "int32", "quantity": "int32",
    "unit_price_ghs": "decimal128(12, 2)", "discount_ghs": "decimal128(12, 2)",
    "promo_code": "string", "order_ts": "timestamp[us]", "channel": "string",
    "city": "string", "status": "string", "exported_at": "timestamp[us]",
}
PLATFORM_ORDER = {**LEGACY_ORDER, "customer_id": "string"}
PRODUCT = {
    "product_id": "int32", "product_name": "string", "category": "string",
    "subcategory": "string", "brand": "string",
    "list_price_ghs": "decimal128(12, 2)", "launched_on": "date32[day]",
}
SPARK_TYPES = {
    "string": "string", "int32": "int", "int64": "bigint", "double": "double",
    "decimal128(12, 2)": MONEY, "date32[day]": "date",
    "timestamp[us]": "timestamp", "timestamp[us, tz=UTC]": "timestamp",
}

# Source event name -> common name. Anything else stops the run.
EVENT_TYPES = {
    "page_view": "view", "view": "view", "cart_add": "add_to_cart",
    "add_to_cart": "add_to_cart", "search": "search", "wishlist": "wishlist",
    "purchase": "purchase",
}

FILE_CHECK_CACHE: dict[tuple, tuple] = {}


def ddl(columns: dict) -> str:
    return ", ".join(f"{name} {SPARK_TYPES[kind]}" for name, kind in columns.items())


# ---------------------------------------------------------------- source files
def check_file(path: Path, columns: dict, time_column: str | None = None):
    """Validate one file's schema. Return (rows, earliest, latest) from its footer."""
    cache_key = (str(path), tuple(columns.items()), time_column)
    if cache_key in FILE_CHECK_CACHE:
        return FILE_CHECK_CACHE[cache_key]

    footer = pq.ParquetFile(path)
    actual = {f.name: str(f.type) for f in footer.schema_arrow}
    if actual != columns:
        raise ValueError(f"Unexpected schema in {path}: expected {columns}, got {actual}")
    meta = footer.metadata
    if time_column is None:
        result = (meta.num_rows, None, None)
    else:
        index = footer.schema_arrow.get_field_index(time_column)
        stats = [
            meta.row_group(i).column(index).statistics
            for i in range(meta.num_row_groups)
        ]
        if not stats or any(s is None or not s.has_min_max for s in stats):
            result = (meta.num_rows, datetime.min, datetime.max)
        else:
            result = (
                meta.num_rows,
                min(s.min for s in stats).replace(tzinfo=None),
                max(s.max for s in stats).replace(tzinfo=None),
            )
    FILE_CHECK_CACHE[cache_key] = result
    return result


def check_csv_header(path: Path, expected: list[str]) -> None:
    with path.open(encoding="utf-8", newline="") as source:
        actual = next(csv.reader(source), None)
    if actual != expected:
        raise ValueError(
            f"Unexpected columns in {path}: expected {expected}, got {actual}"
        )


def validate_source_schemas(root: Path) -> None:
    """Check every source contract before the first curated table is written."""
    clickstream = root / "clickstream"
    event_families = (
        ("legacy", LEGACY_EVENT, clickstream.glob("year=*/month=*/*.parquet")),
        ("platform", PLATFORM_EVENT, clickstream.glob("ingest_date=*/*.parquet")),
    )
    for family, columns, paths in event_families:
        files = list(paths)
        if not files:
            raise ValueError(f"No {family} clickstream files found under {clickstream}")
        for path in files:
            check_file(path, columns, "event_ts")

    orders_root = root / "orders"
    order_families = {"legacy": [], "platform": []}
    for path in orders_root.glob("export_date=*/*.parquet"):
        export_date = path.parent.name.removeprefix("export_date=")
        family = "legacy" if export_date < "2025-08-02" else "platform"
        order_families[family].append(path)
    for family, columns in (
        ("legacy", LEGACY_ORDER),
        ("platform", PLATFORM_ORDER),
    ):
        files = order_families[family]
        if not files:
            raise ValueError(f"No {family} order exports found under {orders_root}")
        for path in files:
            check_file(path, columns, "order_ts")

    check_file(root / "reference" / "products.parquet", PRODUCT)
    check_csv_header(
        root / "corrections" / "finance_corrections.csv",
        ["order_id", "line_no", "correct_discount_ghs", "reason", "raised_on"],
    )
    check_csv_header(
        root / "reference" / "promotions.csv",
        ["promo_code", "promo_name", "category", "hero_product_id",
         "discount_pct", "starts_at_local", "ends_at_local"],
    )


def select_files(paths, columns, time_column, window):
    """Check every file; keep those whose time range overlaps the window."""
    files, rows = [], 0
    for path in sorted(paths):
        count, earliest, latest = check_file(path, columns, time_column)
        if window is None or (latest >= window[0] and earliest < window[1]):
            files.append(str(path))
            rows += count
    return files, rows


def month_window(month: str):
    start = datetime.strptime(month, "%Y-%m")
    return start, (start + timedelta(days=32)).replace(day=1)


def between(column: str, window):
    """Spark condition: window start <= column < window end."""
    start, end = (F.lit(str(t)).cast("timestamp") for t in window)
    return (F.col(column) >= start) & (F.col(column) < end)


# ---------------------------------------------------------------- transforms
def normalize_customer(column: str):
    """'C0000042' and 42 both become '42'; anonymous (null or 0) becomes null."""
    digits = F.regexp_replace(F.col(column).cast("string"), r"^C?0*", "")
    return F.when(digits != "", digits)


def read_events(spark, files, columns, generation: str) -> DataFrame:
    # Pass folders, not thousands of files: Spark lists every path it is given.
    folders = sorted({str(Path(f).parent) for f in files})
    raw = spark.read.schema(ddl(columns)).parquet(*folders)
    if generation == "platform":
        price = F.col("price_pesewas") / 100
        app_version = F.col("app_version")
        partition_pattern = r"(ingest_date=\d{4}-\d{2}-\d{2})"
    else:
        price = F.round("price_ghs", 2)
        app_version = F.lit(None).cast("string")
        partition_pattern = r"(year=\d{4}/month=\d{2})"
    event_type = F.create_map(*[F.lit(x) for pair in EVENT_TYPES.items() for x in pair])
    return raw.select(
        "event_id", "session_id",
        normalize_customer("customer_id").alias("customer_id"),
        F.col("customer_id").cast("string").alias("customer_id_raw"),
        "product_id",
        F.col("event_type").alias("event_type_raw"),
        event_type[F.col("event_type")].alias("event_type"),
        "event_ts",
        F.to_date("event_ts").alias("event_date"),
        F.trunc(F.to_date("event_ts"), "month").alias("event_month"),
        price.cast(MONEY).alias("price_ghs"),
        "device", "city", "referrer", "order_id",
        app_version.alias("app_version"),
        F.lit(generation).alias("source_generation"),
        F.regexp_extract(F.input_file_name(), partition_pattern, 1).alias("source_partition"),
        F.input_file_name().alias("source_file"),
    )


def split_replays(events: DataFrame):
    """Return (accepted, replays). The first file to deliver an event_id wins."""
    repeated = (events.groupBy("event_id").count().filter("count > 1")
                .select("event_id").persist(StorageLevel.DISK_ONLY))
    ids = F.broadcast(repeated)

    copies = events.join(ids, "event_id", "left_semi").persist(StorageLevel.DISK_ONLY)
    payload = [c for c in events.columns
               if c not in ("source_file", "source_partition")]
    # Shuffle a compact SHA-256 signature instead of every wide event payload.
    # Only perform the exact payload comparison if signatures disagree.
    signatures = (copies.select(
        "event_id",
        F.sha2(F.to_json(F.struct(*[F.col(c) for c in payload]),
                         {"ignoreNullFields": "false"}), 256).alias("_payload_hash"),
    ).groupBy("event_id")
     .agg(F.countDistinct("_payload_hash").alias("_payload_versions"))
     .filter("_payload_versions > 1")
     .select("event_id")
     .persist(StorageLevel.DISK_ONLY))
    if signatures.limit(1).count():
        exact_versions = (copies.join(F.broadcast(signatures), "event_id", "left_semi")
                          .select("event_id", *payload).distinct().count())
        if exact_versions != signatures.count():
            raise ValueError("Events sharing an event_id have different contents")

    order = Window.partitionBy("event_id").orderBy("source_file")
    ranked = copies.withColumn("_rank", F.row_number().over(order))
    first = ranked.filter("_rank = 1").drop("_rank")
    replays = (ranked.filter("_rank > 1").drop("_rank")
               .withColumn("disposition_reason", F.lit("duplicate_event_id")))
    accepted = events.join(ids, "event_id", "left_anti").unionByName(first)
    return accepted, replays


def latest_versions(orders: DataFrame) -> DataFrame:
    order = Window.partitionBy(*LINE_KEY).orderBy(F.col("exported_at").desc(), "source_file")
    return (orders.withColumn("version_rank", F.row_number().over(order))
            .withColumn("is_latest", F.col("version_rank") == 1)
            .withColumn("superseded_reason",
                        F.when(~F.col("is_latest"), "superseded_order_export")))


def correct_order_times(lines: DataFrame, purchases: DataFrame) -> DataFrame:
    """Remove the app's one-hour shift, proven line by line with purchase events."""
    purchase_ts = (purchases.groupBy("order_id", "product_id")
                   .agg(F.max("event_ts").alias("purchase_ts")))
    gap = F.col("purchase_gap_seconds")
    shifted = (F.col("channel") == "app") & gap.between(3600, 3660)
    return (lines.join(purchase_ts, ["order_id", "product_id"], "left")
            .withColumn("purchase_gap_seconds",
                        F.unix_timestamp("order_ts") - F.unix_timestamp("purchase_ts"))
            .withColumn("time_status",
                        F.when(shifted, "shift_corrected")
                        .when(gap.between(0, 60), "confirmed")
                        .otherwise("unverified"))
            .withColumn("order_ts_corrected",
                        F.when(shifted, F.col("order_ts") - F.expr("INTERVAL 1 HOUR"))
                        .otherwise(F.col("order_ts")))
            .withColumn("order_date", F.to_date("order_ts_corrected"))
            .withColumn("order_month", F.trunc("order_date", "month")))


def apply_corrections(lines: DataFrame, corrections: DataFrame) -> DataFrame:
    """Set (never add) Finance's discount, then calculate revenue."""
    fixes = (corrections.dropDuplicates()
             .select(*LINE_KEY, "correct_discount_ghs",
                     F.col("reason").alias("correction_reason"),
                     F.col("raised_on").alias("correction_raised_on")))
    gross = (F.col("unit_price_ghs") * F.col("quantity")).cast(MONEY)
    return (lines.join(F.broadcast(fixes), LINE_KEY, "left")
            .withColumn("gross_line_value_ghs", gross)
            .withColumn("discount_ghs_corrected",
                        F.coalesce("correct_discount_ghs", "discount_ghs"))
            .withColumn("correction_applied", F.col("correct_discount_ghs").isNotNull())
            .withColumn("net_revenue_raw_ghs",
                        (gross - F.col("discount_ghs")).cast(MONEY))
            .withColumn("net_revenue_corrected_ghs",
                        (gross - F.col("discount_ghs_corrected")).cast(MONEY)))


# ---------------------------------------------------------------- writing
def write_table(df: DataFrame, table: str, partition=None, replace_where=None,
                properties=None):
    """Replace the whole table, or only the rows matching replace_where."""
    if replace_where is not None:
        df.writeTo(table).overwrite(replace_where)
        return
    writer = (df.writeTo(table).using("iceberg")
              .tableProperty("write.parquet.compression-codec", "zstd"))
    for key, value in (properties or {}).items():
        writer = writer.tableProperty(key, value)
    if partition:
        writer = writer.partitionedBy(F.months(partition))
    writer.createOrReplace()


# ---------------------------------------------------------------- pipeline steps
def build_events(spark, root: Path, window) -> dict:
    base = root / "clickstream"
    sources = [("legacy", LEGACY_EVENT, base.glob("year=*/month=*/*.parquet")),
               ("platform", PLATFORM_EVENT, base.glob("ingest_date=*/*.parquet"))]
    parts, footer_rows, file_count = [], 0, 0
    for generation, columns, paths in sources:
        files, rows = select_files(paths, columns, "event_ts", window)
        if files:
            parts.append(read_events(spark, files, columns, generation))
            footer_rows += rows
            file_count += len(files)
    if not parts:
        raise ValueError("No clickstream files found")
    events = parts[0]
    for part in parts[1:]:
        events = events.unionByName(part)
    if window:
        events = events.filter(between("event_ts", window))

    # One pass for both the row count and the data checks.
    raw_rows, bad_rows = events.agg(
        F.count("*"),
        F.count_if(F.expr("event_id IS NULL OR event_ts IS NULL OR event_type IS NULL")),
    ).first()
    if bad_rows:
        raise ValueError(f"{bad_rows} events have a null event_id/event_ts or an unknown "
                         "event_type; nothing written")
    if window is None and raw_rows != footer_rows:
        raise RuntimeError(f"Spark read {raw_rows} events; footers say {footer_rows}")
    accepted, replays = split_replays(events)

    scope = between("event_month", window) if window else None
    # Skip Iceberg's repartitioning shuffle for the one large table.
    write_table(accepted, EVENTS, "event_month", scope,
                {"write.distribution-mode": "none",
                 "write.spark.fanout.enabled": "true",
                 "write.target-file-size-bytes": "134217728"})
    write_table(replays, EVENT_REPLAYS, "event_month", scope)

    counts = {}
    for name, table in (("accepted_rows", EVENTS), ("replay_rows", EVENT_REPLAYS)):
        df = spark.table(table)
        counts[name] = (df.filter(scope) if window else df).count()
    if raw_rows != sum(counts.values()):
        raise RuntimeError(f"Events do not reconcile: {raw_rows} raw, {counts}")
    spark.catalog.clearCache()
    return {"raw_rows": raw_rows, "source_files": file_count, **counts}


def read_orders(spark, root: Path, window) -> DataFrame:
    # Recorded times can be one hour late, so look slightly past the month end.
    search = (window[0], window[1] + timedelta(hours=1)) if window else None
    groups = {"legacy": [], "platform": []}
    for path in (root / "orders").glob("export_date=*/*.parquet"):
        exported = path.parent.name.split("=")[1]
        groups["legacy" if exported < "2025-08-02" else "platform"].append(path)

    parts = []
    for generation, columns in (("legacy", LEGACY_ORDER), ("platform", PLATFORM_ORDER)):
        files, _ = select_files(groups[generation], columns, "order_ts", search)
        if files:
            raw = spark.read.schema(ddl(columns)).parquet(*files)
            parts.append(raw.select(
                "*",
                F.col("customer_id").cast("string").alias("customer_id_raw"),
                F.input_file_name().alias("source_file"),
            ).withColumn("customer_id", normalize_customer("customer_id")))
    if not parts:
        raise ValueError("No order files found")
    orders = parts[0]
    for part in parts[1:]:
        orders = orders.unionByName(part)
    if search:
        orders = orders.filter(between("order_ts", search))
    return orders.withColumn(
        "export_date", F.regexp_extract("source_file", r"export_date=([\d-]+)", 1))


def read_corrections(spark, path: Path) -> DataFrame:
    check_csv_header(
        path, ["order_id", "line_no", "correct_discount_ghs", "reason", "raised_on"]
    )
    corrections = (spark.read.option("header", True).option("mode", "FAILFAST")
                   .schema(f"order_id string, line_no int, correct_discount_ghs {MONEY}, "
                           "reason string, raised_on date")
                   .csv(str(path)))
    conflicts = corrections.dropDuplicates().groupBy(LINE_KEY).count().filter("count > 1")
    if conflicts.limit(1).count():
        raise ValueError("One order line has conflicting Finance corrections")
    return corrections


def build_orders(spark, root: Path, window):
    orders = read_orders(spark, root, window)
    versions = latest_versions(orders).persist(StorageLevel.MEMORY_AND_DISK)

    purchases = spark.table(EVENTS).filter("event_type = 'purchase'")
    if window:
        # A purchase event can fall just before midnight of the previous month.
        purchases = purchases.filter(
            between("event_ts", (window[0] - timedelta(days=1), window[1])))
    corrections = read_corrections(spark, root / "corrections" / "finance_corrections.csv")

    latest = versions.filter("is_latest")
    lines = apply_corrections(correct_order_times(latest, purchases), corrections)
    if window:
        lines = lines.filter(between("order_ts_corrected", window))
        versions_out = versions.filter(between("order_ts", window))
    else:
        versions_out = versions
    lines = lines.persist(StorageLevel.MEMORY_AND_DISK)

    stats = lines.agg(
        F.count("*").alias("lines"),
        F.count_if(F.col("time_status") == "shift_corrected").alias("shift_corrected"),
        F.count_if(F.col("time_status") == "unverified").alias("time_unverified"),
        F.count_if("correction_applied").alias("discounts_corrected"),
        F.sum("net_revenue_raw_ghs").alias("net_raw_all_statuses_ghs"),
        F.sum("net_revenue_corrected_ghs").alias("net_corrected_all_statuses_ghs"),
    ).first().asDict()

    version_rows = versions_out.count()
    latest_rows = versions_out.filter("is_latest").count()
    if window is None and stats["lines"] != latest_rows:
        raise RuntimeError(f"{latest_rows} unique lines, but {stats['lines']} after joins")

    write_table(versions_out, ORDER_VERSIONS, "order_ts",
                between("order_ts", window) if window else None)
    line_scope = between("order_month", window) if window else None
    write_table(lines, ORDER_LINES, "order_month", line_scope)

    committed = spark.table(ORDER_LINES)
    committed_rows = (committed.filter(line_scope) if window else committed).count()
    if committed_rows != stats["lines"]:
        raise RuntimeError(f"Committed {committed_rows} lines, expected {stats['lines']}")

    stats.update(version_rows=version_rows, superseded_rows=version_rows - latest_rows)
    return stats, latest.select(LINE_KEY), corrections


def build_reference_tables(spark, root: Path, line_keys, corrections):
    """Full runs only: Finance audit trail, products and promotions."""
    copy_order = Window.partitionBy(*corrections.columns).orderBy(F.lit(1))
    audit = (corrections
             .withColumn("exact_duplicate_rank", F.row_number().over(copy_order))
             .withColumn("is_exact_duplicate", F.col("exact_duplicate_rank") > 1)
             .join(line_keys.withColumn("target_exists", F.lit(True)), LINE_KEY, "left")
             .fillna(False, ["target_exists"])
             .withColumn("is_applied",
                         ~F.col("is_exact_duplicate") & F.col("target_exists"))
             .withColumn("disposition_reason",
                         F.when(F.col("is_exact_duplicate"), "exact_duplicate")
                         .when(~F.col("target_exists"), "order_line_not_found")
                         .otherwise("applied")))
    write_table(audit, CORRECTIONS)

    products_path = root / "reference" / "products.parquet"
    check_file(products_path, PRODUCT)
    write_table(spark.read.schema(ddl(PRODUCT)).parquet(str(products_path)), PRODUCTS)

    promo_path = root / "reference" / "promotions.csv"
    check_csv_header(
        promo_path,
        ["promo_code", "promo_name", "category", "hero_product_id",
         "discount_pct", "starts_at_local", "ends_at_local"],
    )
    promotions = (spark.read.option("header", True).option("mode", "FAILFAST")
                  .schema("promo_code string, promo_name string, category string, "
                          "hero_product_id int, discount_pct int, "
                          "starts_at_local string, ends_at_local string")
                  .csv(str(promo_path))
                  .withColumn("starts_at", F.to_timestamp("starts_at_local", "yyyy-MM-dd HH:mm"))
                  .withColumn("ends_at", F.to_timestamp("ends_at_local", "yyyy-MM-dd HH:mm"))
                  .withColumn("timezone", F.lit("Africa/Accra")))
    write_table(promotions, PROMOTIONS)


def run(spark, root: Path, month: str | None) -> dict:
    window = month_window(month) if month else None
    if month and not spark.catalog.tableExists(ORDER_LINES):
        raise RuntimeError("Run --mode full before reprocessing a month")
    validate_source_schemas(root)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}")

    summary = {"mode": "month" if month else "full", "month": month, "seconds": {}}
    started = time.time()
    summary["events"] = build_events(spark, root, window)
    summary["seconds"]["events"] = round(time.time() - started, 1)

    started = time.time()
    summary["orders"], line_keys, corrections = build_orders(spark, root, window)
    if window is None:
        build_reference_tables(spark, root, line_keys, corrections)
    summary["seconds"]["orders_and_reference"] = round(time.time() - started, 1)
    spark.catalog.clearCache()
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--mode", choices=["full", "month"], default="full")
    parser.add_argument("--month", help="YYYY-MM; required with --mode month")
    parser.add_argument("--data-root", default="/home/jovyan/data/history")
    parser.add_argument("--summary", help="JSON summary output path")
    parser.add_argument(
        "--validate-sources-only",
        action="store_true",
        help="check every source schema and required CSV header without writing tables",
    )
    args = parser.parse_args()
    if (args.mode == "month") != bool(args.month):
        parser.error("use --month with --mode month, and only then")
    if args.validate_sources_only:
        try:
            validate_source_schemas(Path(args.data_root))
        except (OSError, ValueError) as error:
            parser.error(str(error))
        print(f"All source schemas and CSV headers validated under {args.data_root}")
        return

    spark = (SparkSession.builder.appName("kloudkart-curation")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "200")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        summary = run(spark, Path(args.data_root), args.month)
    finally:
        spark.stop()

    text = json.dumps(summary, indent=2, default=str)
    out = Path(args.summary or f"/home/jovyan/work/build_summary_{args.month or 'full'}.json")
    atomic_write_text(out, text)
    print(text)


if __name__ == "__main__":
    main()
