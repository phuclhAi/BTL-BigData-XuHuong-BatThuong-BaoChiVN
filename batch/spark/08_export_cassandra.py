"""Bước 8 batch layer: đẩy batch view (HDFS /news/views) sang Cassandra (serving layer, đề xuất mục 6.3).

  term_hourly      <- views/term_hourly (từng báo) + views/term_hourly_all (source = '_all')
  top_terms        <- top-N từ khóa mỗi giờ từ term_hourly_all (n_articles giảm dần, n_sources, term)
  batch_watermark  <- giờ cuối cùng batch view phủ tới

Ghi đè theo khóa chính (Cassandra upsert): chạy lại không sinh bản trùng.

    spark-submit --packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 \\
        /opt/project/batch/spark/08_export_cassandra.py [--months 2026-12] [--top-n 20]
"""
from __future__ import annotations

import argparse
import json
import os
import time
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

VN = timezone(timedelta(hours=7))
CASSANDRA_PKG = "com.datastax.spark:spark-cassandra-connector_2.12:3.5.1"


def write(df, table: str, keyspace: str = "news") -> tuple[int, float]:
    df = df.cache()
    n = df.count()                      # đọc HDFS + tính trước, để thời gian dưới đây chỉ là thời gian ghi (E9)
    t = time.perf_counter()
    df.write.format("org.apache.spark.sql.cassandra").mode("append").options(keyspace=keyspace, table=table).save()
    sec = round(time.perf_counter() - t, 1)
    df.unpersist()
    return n, sec


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--hdfs", default="hdfs://namenode:8020")
    ap.add_argument("--views", default="/news/views")
    ap.add_argument("--months", nargs="*", help="chỉ đẩy các tháng này (mặc định: tất cả)")
    ap.add_argument("--top-n", type=int, default=20)
    ap.add_argument("--host", default="cassandra1,cassandra2,cassandra3")
    ap.add_argument("--report", default="/opt/project/batch/reports/export_cassandra_latest.json")
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("08-export-cassandra")
             .config("spark.cassandra.connection.host", args.host)
             .config("spark.cassandra.output.consistency.level", "LOCAL_QUORUM")
             .config("spark.cassandra.output.concurrent.writes", "4")      # 16 làm cụm 3 node trên 1 máy timeout
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    t0 = time.perf_counter()

    def read(name):
        df = spark.read.parquet(f"{args.hdfs}{args.views}/{name}")
        return df.where(F.col("published_month").isin(args.months)) if args.months else df

    per_src = read("term_hourly").select(
        "term", F.col("published_month").alias("month"), "hour", "source", "n_articles",
        F.lit(1).alias("n_sources"))
    all_src = read("term_hourly_all").select(
        "term", F.col("published_month").alias("month"), "hour", F.lit("_all").alias("source"),
        "n_articles", "n_sources")
    th = per_src.unionByName(all_src).repartition(8)

    w = Window.partitionBy("hour").orderBy(F.desc("n_articles"), F.desc("n_sources"), F.asc("term"))
    top = (all_src.withColumn("rank", F.row_number().over(w)).where(F.col("rank") <= args.top_n)
           .select(F.to_date("hour").alias("day"), "hour", "rank", "term", "n_articles", "n_sources"))

    rep = {"generated_at": datetime.now(VN).isoformat(timespec="seconds"), "months": args.months or "all"}
    rep["term_hourly_rows"], rep["term_hourly_seconds"] = write(th, "term_hourly")
    rep["top_terms_rows"], rep["top_terms_seconds"] = write(top, "top_terms")
    wm = all_src.agg(F.max("hour").alias("m")).first()["m"]
    wm_df = spark.createDataFrame(
        [("term_hourly", wm + timedelta(hours=1) if wm else None, rep["term_hourly_rows"], datetime.now(VN))],
        "view_name string, watermark timestamp, rows long, updated_at timestamp")
    write(wm_df, "batch_watermark")
    rep["watermark"] = str(wm + timedelta(hours=1)) + " (giờ của tiến trình driver, UTC)" if wm else None
    rep["rows_per_second"] = round(rep["term_hourly_rows"] / max(rep["term_hourly_seconds"], 0.1))
    rep["seconds"] = round(time.perf_counter() - t0, 1)

    os.makedirs(os.path.dirname(args.report), exist_ok=True)
    with open(args.report, "w", encoding="utf-8") as f:
        json.dump(rep, f, ensure_ascii=False, indent=2)
    print("[export_cassandra] " + json.dumps(rep, ensure_ascii=False))
    spark.stop()


if __name__ == "__main__":
    main()
