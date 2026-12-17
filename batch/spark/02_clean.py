"""Bước 2 batch layer: archive (+ landing đã đóng) -> clean, Parquet (đề xuất bản 2, mục 6.2, 7.1).

Tính lại TOÀN BỘ vùng clean từ master dataset mỗi lần chạy (batch recompute của kiến trúc Lambda):
  1. Đọc JSON với schema cố định, KHÔNG đọc trường html (~98% dung lượng, không cần cho phân tích).
  2. Bỏ bản ghi trùng do giao nhận at-least-once: cùng (article_id, version_no).
  3. Mỗi bài giữ phiên bản mới nhất còn trích xuất được; ghi lại số phiên bản và cờ bị gỡ.
  4. Chuẩn hóa Unicode NFC cho title / sapo / content; ánh xạ chuyên mục về 12 nhóm.
  5. Bỏ bài không có ngày đăng; ghi Parquet (Snappy), phân vùng theo tháng hoặc ngày đăng,
     sắp xếp theo published_ts trong file để Parquet bỏ qua row group khi lọc theo thời gian.

    spark-submit ... /opt/project/batch/spark/02_clean.py
    spark-submit ... /opt/project/batch/spark/02_clean.py --partition date --output /news/clean/articles_by_date
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructType

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..")
sys.path.insert(0, ROOT)
from common.categories import map_category  # noqa: E402
from common.hdfs import Hdfs  # noqa: E402
from common.schema import ARTICLE_SCHEMA  # noqa: E402
from common.text import normalize_text  # noqa: E402

VN = timezone(timedelta(hours=7))
SCHEMA_NO_HTML = StructType([f for f in ARTICLE_SCHEMA.fields if f.name != "html"])


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--hdfs", default="hdfs://namenode:8020")
    ap.add_argument("--archive", default="/news/archive/articles")
    ap.add_argument("--landing", default="/news/landing/articles")
    ap.add_argument("--output", default="/news/clean/articles")
    ap.add_argument("--partition", choices=["month", "date"], default="month",
                    help="phân vùng theo tháng (file lớn, ít file) hoặc theo ngày đăng (nhiều file nhỏ); xem E2")
    ap.add_argument("--report", default="/opt/project/batch/reports/clean_latest.json")
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("02-clean")
             .config("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
             .config("spark.executorEnv.PYTHONPATH", "/opt/project")   # để executor import được common/
             .config("spark.sql.parquet.compression.codec", "snappy")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    fs = Hdfs(spark, args.hdfs)
    t0 = time.time()

    paths = [p for p, _ in fs.glob(f"{args.hdfs}{args.archive}/dt=*/*")]
    paths += [p for p, _ in fs.glob(f"{args.hdfs}{args.landing}/dt=*/hour=*/*")]   # file đã đóng, chưa gộp
    if not paths:
        sys.exit("Không có dữ liệu trong archive / landing.")
    raw = spark.read.schema(SCHEMA_NO_HTML).json(paths)

    df = (raw.withColumn("published_ts", F.to_timestamp("published_at"))
             .withColumn("crawled_ts", F.to_timestamp("crawled_at"))
             .drop("published_at", "crawled_at"))
    n_raw = df.count()

    # (2) trùng do at-least-once
    df = df.dropDuplicates(["article_id", "version_no"])
    n_dedup = df.count()

    # (3) thông tin theo bài: số phiên bản, đã bị gỡ chưa, lần thu thập đầu
    per_article = df.groupBy("article_id").agg(
        F.countDistinct("version_no").alias("n_versions"),
        F.max(F.col("is_removed").cast("int")).cast("boolean").alias("was_removed"),
        F.min("crawled_ts").alias("first_crawled_ts"),
    )
    w = Window.partitionBy("article_id").orderBy(F.desc("version_no"), F.desc("crawled_ts"))
    latest = (df.where(F.col("parse_ok") & ~F.coalesce(F.col("is_removed"), F.lit(False)))
                .withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn", "is_removed", "parse_ok"))

    # (4) chuẩn hóa
    norm = F.udf(normalize_text, StringType())
    cat = F.udf(map_category, StringType())
    clean = (latest.join(per_article, "article_id")
             .withColumn("title", norm("title"))
             .withColumn("sapo", norm("sapo"))
             .withColumn("content", norm("content"))
             .withColumn("category", cat("category_raw"))
             .where(F.col("published_ts").isNotNull())
             .withColumn("published_date", F.to_date("published_ts"))
             .withColumn("published_month", F.date_format("published_ts", "yyyy-MM")))

    part_col = "published_month" if args.partition == "month" else "published_date"
    cols = ["article_id", "source", "url", "title", "sapo", "content", "author", "category", "category_raw",
            "tags", "published_ts", "published_date", "published_month", "crawled_ts", "first_crawled_ts",
            "crawl_kind", "version_no", "n_versions", "was_removed", "word_count", "is_short", "media_type",
            "extract_method", "content_hash"]
    out = args.hdfs + args.output
    (clean.select(*cols)
          .repartition(part_col)
          .sortWithinPartitions("published_ts")
          .write.mode("overwrite").partitionBy(part_col).parquet(out))

    # Báo cáo
    res = spark.read.parquet(out)
    n_clean = res.count()
    parts = fs.glob(f"{out}/{part_col}=*/*.parquet")
    n_files, n_bytes = len(parts), sum(sz for _, sz in parts)
    report = {
        "generated_at": datetime.now(VN).isoformat(timespec="seconds"),
        "input_files": len(paths),
        "records_raw": n_raw,
        "records_after_dedup": n_dedup,
        "duplicates_removed": n_raw - n_dedup,
        "articles_clean": n_clean,
        "partition_by": part_col,
        "output_files": n_files,
        "output_mb": round(n_bytes / 2**20, 1),
        "seconds": round(time.time() - t0, 1),
        "by_source": {r["source"]: r["count"] for r in res.groupBy("source").count().collect()},
        "by_category": {r["category"]: r["count"] for r in res.groupBy("category").count().orderBy(F.desc("count")).collect()},
        "other_category_pct_by_source": {
            r["source"]: r["pct"] for r in res.groupBy("source").agg(
                F.round(F.avg((F.col("category") == "Khác").cast("int")) * 100, 1).alias("pct")).collect()},
        "edited_articles": res.where("n_versions > 1").count(),
        "removed_articles": res.where("was_removed").count(),
        "partitions": {r[part_col] if isinstance(r[part_col], str) else str(r[part_col]): r["count"]
                       for r in res.groupBy(part_col).count().orderBy(part_col).collect()},
    }
    os.makedirs(os.path.dirname(args.report), exist_ok=True)
    with open(args.report, "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
