#!/usr/bin/env python3
"""Spark equivalent of Adwoa's original Pandas report over raw exports.

This deliberately preserves the original report definitions (including old
page_view/cart_add labels, raw order timestamps, no dedup/corrections, and
excluding only cancelled orders). It is a benchmark/compatibility report, not
the corrected curated promotion analysis.
"""
from __future__ import annotations
import argparse, csv, json, time
from pathlib import Path
from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import (StructType, StructField, StringType, IntegerType,
                               LongType, DoubleType, DecimalType, TimestampType)

LEGACY_EVENT = StructType([
    StructField("event_type", StringType()), StructField("event_ts", TimestampType()),
    StructField("product_id", IntegerType())])
PLATFORM_EVENT = StructType([
    StructField("event_type", StringType()), StructField("event_ts", TimestampType()),
    StructField("product_id", IntegerType())])
LEGACY_ORDER = StructType([
    StructField("order_id", StringType()), StructField("product_id", IntegerType()),
    StructField("quantity", IntegerType()), StructField("unit_price_ghs", DecimalType(12,2)),
    StructField("discount_ghs", DecimalType(12,2)), StructField("order_ts", TimestampType()),
    StructField("status", StringType())])
PLATFORM_ORDER = LEGACY_ORDER
PRODUCTS = StructType([StructField("product_id", IntegerType()), StructField("category", StringType())])
PROMOS = StructType([
    StructField("promo_code", StringType()), StructField("promo_name", StringType()),
    StructField("category", StringType()), StructField("hero_product_id", IntegerType()),
    StructField("discount_pct", IntegerType()), StructField("starts_at_local", StringType()),
    StructField("ends_at_local", StringType())])

def folders(root: Path, subdir: str, first: str, last: str, field: str) -> list[str]:
    files = sorted((root/subdir).rglob("*.parquet"))
    return sorted({str(f.parent) for f in files if first <= f.parent.name.split("=",1)[-1] <= last})

def read_raw(spark, root: Path):
    legacy_event_dirs = sorted({str(f.parent) for f in (root/"clickstream").glob("year=*/month=*/*.parquet")})
    platform_event_dirs = sorted({str(f.parent) for f in (root/"clickstream").glob("ingest_date=*/*.parquet")})
    event_parts=[]
    if legacy_event_dirs:
        event_parts.append(spark.read.schema(LEGACY_EVENT).parquet(*legacy_event_dirs))
    if platform_event_dirs:
        event_parts.append(spark.read.schema(PLATFORM_EVENT).parquet(*platform_event_dirs))
    if not event_parts: raise RuntimeError("No raw clickstream exports found")
    events=event_parts[0]
    for part in event_parts[1:]: events=events.unionByName(part)

    order_files=sorted((root/"orders").glob("export_date=*/*.parquet"))
    old_dirs=sorted({str(f.parent) for f in order_files if f.parent.name.split("=",1)[-1] < "2025-08-02"})
    new_dirs=sorted({str(f.parent) for f in order_files if f.parent.name.split("=",1)[-1] >= "2025-08-02"})
    order_parts=[]
    if old_dirs: order_parts.append(spark.read.schema(LEGACY_ORDER).parquet(*old_dirs))
    if new_dirs: order_parts.append(spark.read.schema(PLATFORM_ORDER).parquet(*new_dirs))
    if not order_parts: raise RuntimeError("No raw order exports found")
    orders=order_parts[0]
    for part in order_parts[1:]: orders=orders.unionByName(part)
    products=spark.read.schema(PRODUCTS).parquet(str(root/"reference"/"products.parquet"))
    promos=(spark.read.option("header",True).schema(PROMOS).csv(str(root/"reference"/"promotions.csv"))
        .withColumn("starts_at",F.to_timestamp("starts_at_local","yyyy-MM-dd HH:mm"))
        .withColumn("ends_at",F.to_timestamp("ends_at_local","yyyy-MM-dd HH:mm"))
        .withColumn("window_date",F.to_date("starts_at")))
    return events, orders, products, promos

def hourly_metrics(spark, events, orders, products):
    event_source=(events.join(F.broadcast(products),"product_id","left")
        .withColumn("metric_hour",F.date_trunc("hour",F.col("event_ts"))))
    event_expr=[F.sum(F.when(F.col("event_type")==name,1).otherwise(0)).cast("long").alias(alias)
                for name,alias in [("page_view","views"),("cart_add","cart_adds"),("purchase","purchases")]]
    ecat=event_source.groupBy("metric_hour","category").agg(*event_expr)
    eall=event_source.groupBy("metric_hour").agg(*event_expr).withColumn("category",F.lit("ALL"))
    event_hourly=ecat.unionByName(eall)

    order_source=(orders.join(F.broadcast(products),"product_id","left")
        .filter(F.col("status").isNull() | (F.col("status")!="cancelled"))
        .withColumn("metric_hour",F.date_trunc("hour",F.col("order_ts")))
        .withColumn("revenue",F.col("quantity")*F.col("unit_price_ghs")-F.col("discount_ghs")))
    oc=order_source.groupBy("metric_hour","category").agg(
        F.countDistinct("order_id").cast("long").alias("orders"),
        F.sum("revenue").cast("decimal(20,2)").alias("revenue_ghs"))
    oa=order_source.groupBy("metric_hour").agg(
        F.countDistinct("order_id").cast("long").alias("orders"),
        F.sum("revenue").cast("decimal(20,2)").alias("revenue_ghs")).withColumn("category",F.lit("ALL"))
    return event_hourly,oc.unionByName(oa)

def build_report(spark, events, orders, products, promos):
    # All source promotion windows in this assignment have whole-hour bounds.
    windows=promos.withColumn("start_hour",F.hour("starts_at")).withColumn("end_hour",
        F.hour("starts_at") + ((F.unix_timestamp("ends_at")-F.unix_timestamp("starts_at"))/3600).cast("int"))
    invalid=windows.filter((F.minute("starts_at")!=0)|(F.second("starts_at")!=0)|
                           (F.minute("ends_at")!=0)|(F.second("ends_at")!=0))
    if invalid.limit(1).count(): raise ValueError("Non-hour promotion window; hourly aggregation would change Adwoa's results")
    evh,odh=hourly_metrics(spark,events,orders,products)
    w=windows.alias("w")
    eh=F.broadcast(evh).alias("h")
    ec=((F.col("h.metric_hour")>=F.col("w.starts_at")) & (F.col("h.metric_hour")<F.col("w.ends_at")) &
        (F.col("h.category")==F.col("w.category")))
    em=(w.join(eh,ec,"left").groupBy("w.promo_code")
        .agg(*[F.coalesce(F.sum(F.col("h."+c)),F.lit(0)).cast("long").alias(c)
               for c in ["views","cart_adds","purchases"]]))
    oh=F.broadcast(odh).alias("h")
    oc=((F.col("h.metric_hour")>=F.col("w.starts_at")) & (F.col("h.metric_hour")<F.col("w.ends_at")) &
        (F.col("h.category")==F.col("w.category")))
    om=(w.join(oh,oc,"left").groupBy("w.promo_code")
        .agg(F.coalesce(F.sum(F.col("h.orders")),F.lit(0)).cast("long").alias("orders"),
             F.coalesce(F.sum(F.col("h.revenue_ghs")),F.lit(0).cast("decimal(20,2)")).alias("revenue_ghs")))
    out=(promos.select("promo_code","category","starts_at").join(em,"promo_code").join(om,"promo_code")
        .withColumn("view_to_buy",F.when(F.col("views")!=0,F.round(F.col("purchases")/F.col("views"),4)))
        .select("promo_code","category","starts_at","views","cart_adds","purchases","orders",
                F.round("revenue_ghs",2).alias("revenue_ghs"),"view_to_buy").orderBy("promo_code"))
    return out

def write_csv(rows, path: Path):
    path.parent.mkdir(parents=True,exist_ok=True)
    with path.open("w",newline="",encoding="utf-8") as f:
        w=csv.writer(f); w.writerow(["promo_code","category","starts_at","views","cart_adds","purchases","orders","revenue_ghs","view_to_buy"])
        for r in rows:
            d=r.asDict(); ts=d["starts_at"].strftime("%Y-%m-%d %H:%M:%S") if d["starts_at"] else ""
            w.writerow([d["promo_code"],d["category"],ts,d["views"],d["cart_adds"],d["purchases"],d["orders"],f'{float(d["revenue_ghs"]):.2f}',d["view_to_buy"] if d["view_to_buy"] is not None else ""])

def compare(rows, baseline: Path):
    if not baseline.exists(): return {"status":"baseline_csv_missing","path":str(baseline)}
    base={r["promo_code"]:r for r in csv.DictReader(baseline.open(encoding="utf-8-sig",newline=""))}
    fields=["views","cart_adds","purchases","orders"]
    mismatches=[]
    spark={r["promo_code"]:r.asDict() for r in rows}
    if base.keys()!=spark.keys(): return {"status":"promotion_key_mismatch","pandas_rows":len(base),"spark_rows":len(spark)}
    for code,b in base.items():
        s=spark[code]
        for c in fields:
            if int(b[c])!=int(s[c]): mismatches.append({"promo_code":code,"field":c,"pandas":b[c],"spark":s[c]})
        if abs(float(b["revenue_ghs"])-float(s["revenue_ghs"]))>0.011:
            mismatches.append({"promo_code":code,"field":"revenue_ghs","pandas":b["revenue_ghs"],"spark":str(s["revenue_ghs"])})
        pb=b.get("view_to_buy","")
        sb=s.get("view_to_buy")
        if (pb=="") != (sb is None) or (pb!="" and abs(float(pb)-float(sb))>0.00011):
            mismatches.append({"promo_code":code,"field":"view_to_buy","pandas":pb,"spark":sb})
    return {"status":"match" if not mismatches else "mismatch","promotions":len(base),"mismatch_count":len(mismatches),"examples":mismatches[:20]}

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--data-root",default="/home/jovyan/data/history")
    p.add_argument("--out",default="/home/jovyan/work/adwoa_spark_report.csv")
    p.add_argument("--summary",default="/home/jovyan/work/adwoa_spark_report_summary.json")
    p.add_argument("--compare-csv",default=None,help="optional Pandas report CSV with same input dataset")
    p.add_argument("--shuffle-partitions",type=int,default=200)
    p.add_argument("--adaptive-query-execution",choices=("true","false"),default="true")
    a=p.parse_args(); root=Path(a.data_root)
    spark=(SparkSession.builder.appName("adwoa-raw-spark-report")
        .config("spark.sql.session.timeZone","UTC").config("spark.sql.shuffle.partitions",str(a.shuffle_partitions))
        .config("spark.sql.adaptive.enabled",a.adaptive_query_execution).getOrCreate())
    spark.sparkContext.setLogLevel("WARN"); started=time.time(); summary={"input":str(root),"definitions":"Adwoa Pandas raw-report logic; no deduplication, Finance corrections, or app time correction","spark_version":spark.version,"shuffle_partitions":a.shuffle_partitions,"adaptive_query_execution":a.adaptive_query_execution}
    try:
        events,orders,products,promos=read_raw(spark,root)
        summary["promotions"]=promos.count()
        report=build_report(spark,events,orders,products,promos)
        rows=report.collect(); write_csv(rows,Path(a.out))
        summary["output_rows"]=len(rows)
        if a.compare_csv: summary["pandas_comparison"]=compare(rows,Path(a.compare_csv))
    finally: spark.stop()
    summary["elapsed_seconds"]=round(time.time()-started,1)
    Path(a.summary).write_text(json.dumps(summary,indent=2,default=str),encoding="utf-8")
    print(json.dumps(summary,indent=2,default=str))
if __name__=="__main__": main()
