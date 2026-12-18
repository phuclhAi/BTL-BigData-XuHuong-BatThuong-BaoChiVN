"""Bước 6 batch layer: đếm từ khóa theo giờ (features/tokens -> views), đề xuất bản 2 mục 7.1 và 7.3.

Dùng `tokens_ts` (tiêu đề + sapo): ngắn, nêu đúng sự kiện; một bài đếm một lần cho mỗi từ (array_distinct).
Giờ = published_ts cắt xuống giờ (giờ Việt Nam, spark.sql.session.timeZone).

  /news/views/term_hourly         (term, hour, source, n_articles)            khóa Cassandra ((term, month), hour, source)
  /news/views/term_hourly_all     (term, hour, n_articles, n_sources)          gộp mọi báo: đầu vào phát hiện bùng phát (07)
Cả hai phân vùng published_month, sắp theo (term, hour): đọc chuỗi thời gian của một từ trong tháng chỉ chạm
một phân vùng và các row group liền nhau. Bỏ từ hiếm (tổng số bài < --min-articles) để view gọn.

    spark-submit /opt/project/batch/spark/06_term_hourly.py [--min-articles 3]
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))
from common.hdfs import Hdfs  # noqa: E402

VN = timezone(timedelta(hours=7))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--hdfs", default="hdfs://namenode:8020")
    ap.add_argument("--tokens", default="/news/features/tokens")
    ap.add_argument("--views", default="/news/views")
    ap.add_argument("--min-articles", type=int, default=3)
    ap.add_argument("--report", default="/opt/project/batch/reports/term_hourly_latest.json")
    args = ap.parse_args()

    spark = SparkSession.builder.appName("06-term-hourly").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    fs = Hdfs(spark, args.hdfs)
    t0 = time.perf_counter()

    tok = (spark.read.parquet(args.hdfs + args.tokens)
           .where(F.col("published_ts").isNotNull())
           .select("article_id", "source", "published_month",
                   F.date_trunc("hour", "published_ts").alias("hour"),
                   F.explode(F.array_distinct("tokens_ts")).alias("term")))
    per_source = (tok.groupBy("published_month", "term", "hour", "source")
                  .agg(F.count(F.lit(1)).alias("n_articles"))).cache()
    keep = (per_source.groupBy("term").agg(F.sum("n_articles").alias("total"))
            .where(F.col("total") >= args.min_articles).select("term"))
    per_source = per_source.join(F.broadcast(keep), "term")
    all_sources = (per_source.groupBy("published_month", "term", "hour")
                   .agg(F.sum("n_articles").alias("n_articles"), F.count(F.lit(1)).alias("n_sources")))

    out = {}
    for name, df in [("term_hourly", per_source), ("term_hourly_all", all_sources)]:
        path = f"{args.hdfs}{args.views}/{name}"
        (df.repartition("published_month").sortWithinPartitions("term", "hour")
           .write.mode("overwrite").partitionBy("published_month").parquet(path))
        files = fs.glob(f"{path}/published_month=*/*.parquet")
        out[name] = {"rows": spark.read.parquet(path).count(), "files": len(files),
                     "mb": round(sum(s for _, s in files) / 2**20, 2)}

    ah = spark.read.parquet(f"{args.hdfs}{args.views}/term_hourly_all")
    top_hours = (ah.where(F.col("n_sources") >= 3).orderBy(F.desc("n_articles")).limit(15)
                 .select("term", F.date_format("hour", "yyyy-MM-dd HH:mm").alias("hour"), "n_articles", "n_sources")
                 .collect())
    report = {
        "generated_at": datetime.now(VN).isoformat(timespec="seconds"),
        "min_articles": args.min_articles,
        "terms_kept": keep.count(),
        "outputs": out,
        "seconds": round(time.perf_counter() - t0, 1),
        "top_term_hours": [r.asDict() for r in top_hours],
    }
    os.makedirs(os.path.dirname(args.report), exist_ok=True)
    with open(args.report, "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
    print("[term_hourly] " + json.dumps(report, ensure_ascii=False))
    spark.stop()


if __name__ == "__main__":
    main()
