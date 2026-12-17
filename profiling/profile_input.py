"""Phân tích dữ liệu đầu vào (đề xuất bản 2, mục 3.2).

Đo trên vùng landing (bản ghi thô của crawler) và ghi kết quả ra các file CSV nhỏ để đưa vào báo cáo.

Chạy trên cụm (từ thư mục gốc project):

    docker compose -f infra/docker-compose.yml exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 /opt/project/profiling/profile_input.py \
        --input hdfs://namenode:8020/news/landing/articles \
        --output /opt/project/profiling/results/latest

Thử nhanh trên file cục bộ của crawler:  --input file:///opt/project/ingestion/news-crawler/data/landing/articles
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from datetime import datetime, timedelta, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from common.schema import ARTICLE_SCHEMA  # noqa: E402


def write_csv(rows, header, path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        for r in rows:
            w.writerow([r[h] for h in header])


def save(df: DataFrame, out: str, name: str, show: bool = True):
    rows = df.collect()
    write_csv(rows, df.columns, os.path.join(out, f"{name}.csv"))
    if show:
        print(f"\n=== {name} ({len(rows)} dòng)")
        df.show(50, truncate=60)
    return rows


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True, help="thư mục landing/articles (có các phân vùng dt=/hour=)")
    ap.add_argument("--output", required=True, help="thư mục cục bộ để ghi CSV kết quả")
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("profile-input")
             .config("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    raw = (spark.read.schema(ARTICLE_SCHEMA)
           .option("recursiveFileLookup", "false")
           .json(args.input))
    # Kích thước từng phần (byte UTF-8) để biết HTML chiếm bao nhiêu dung lượng
    df = (raw
          .withColumn("published_ts", F.to_timestamp("published_at"))
          .withColumn("crawled_ts", F.to_timestamp("crawled_at"))
          .withColumn("html_bytes", F.coalesce(F.octet_length("html"), F.lit(0)))
          .withColumn("content_bytes", F.coalesce(F.octet_length("content"), F.lit(0)))
          .withColumn("text_bytes", F.coalesce(F.octet_length("title"), F.lit(0))
                      + F.coalesce(F.octet_length("sapo"), F.lit(0))
                      + F.coalesce(F.octet_length("content"), F.lit(0)))
          .withColumn("lag_min", (F.col("crawled_ts").cast("long") - F.col("published_ts").cast("long")) / 60)
          .cache())

    if df.limit(1).count() == 0:
        # File Flume đang ghi dở có tiền tố "_" nên bị bỏ qua: chờ file đóng (idleTimeout / rollInterval)
        print(f"Không có bản ghi nào trong {args.input} (file đang ghi dở bị bỏ qua).")
        spark.stop()
        sys.exit(1)

    out = args.output
    summary = {"input": args.input, "generated_at": datetime.now(timezone(timedelta(hours=7))).isoformat(timespec="seconds")}

    # ---------------------------------------------------------------- Volume
    vol = save(df.groupBy("source").agg(
        F.count("*").alias("records"),
        F.countDistinct("article_id").alias("articles"),
        F.round(F.avg("html_bytes") / 1024, 1).alias("avg_html_kb"),
        F.round(F.avg("text_bytes") / 1024, 1).alias("avg_text_kb"),
        F.round(F.sum("html_bytes") / F.sum(F.col("html_bytes") + F.col("text_bytes")) * 100, 1).alias("html_share_pct"),
        F.round(F.avg("word_count"), 0).alias("avg_words"),
    ).orderBy("source"), out, "volume_by_source")

    save(df.groupBy(F.to_date("published_ts").alias("published_date"), "source").count()
         .orderBy("published_date", "source"), out, "articles_per_day", show=False)

    tot = df.agg(F.count("*").alias("n"), F.sum("html_bytes").alias("html"), F.sum("text_bytes").alias("text")).first()
    summary["records"] = tot["n"]
    summary["html_share_pct"] = round(100 * tot["html"] / max(tot["html"] + tot["text"], 1), 1)

    # ---------------------------------------------------------------- Velocity
    save(df.groupBy(F.hour("published_ts").alias("hour_of_day")).count().orderBy("hour_of_day"),
         out, "published_by_hour")
    # Độ trễ đăng -> thu thập, chỉ với bài mới (RSS): quyết định watermark của speed layer
    save(df.where(F.col("crawl_kind") == "rss").groupBy("source").agg(
        F.count("*").alias("n"),
        F.round(F.percentile_approx("lag_min", 0.5), 1).alias("lag_p50_min"),
        F.round(F.percentile_approx("lag_min", 0.9), 1).alias("lag_p90_min"),
        F.round(F.percentile_approx("lag_min", 0.99), 1).alias("lag_p99_min"),
        F.round(F.max("lag_min"), 1).alias("lag_max_min"),
    ).orderBy("source"), out, "crawl_lag_by_source")

    # ---------------------------------------------------------------- Variety
    save(df.groupBy("source", "extract_method", "media_type").count().orderBy("source", F.desc("count")),
         out, "extract_media_by_source")
    save(df.groupBy("source").agg(F.countDistinct("category_raw").alias("distinct_categories"))
         .orderBy("source"), out, "categories_by_source")
    save(df.groupBy("source", "category_raw").count().orderBy("source", F.desc("count")),
         out, "category_values", show=False)

    # ---------------------------------------------------------------- Chất lượng
    def pct(cond):
        return F.round(F.avg(F.when(cond, 1).otherwise(0)) * 100, 1)

    save(df.groupBy("source").agg(
        F.count("*").alias("n"),
        pct(F.col("author").isNull() | (F.trim("author") == "")).alias("no_author_pct"),
        pct(F.col("tags").isNull() | (F.size("tags") == 0)).alias("no_tags_pct"),
        pct(F.col("sapo").isNull() | (F.trim("sapo") == "")).alias("no_sapo_pct"),
        pct(F.col("published_ts").isNull()).alias("no_published_pct"),
        pct(~F.col("parse_ok")).alias("parse_fail_pct"),
        pct(F.col("is_short")).alias("short_pct"),
        pct(F.col("published_ts") > F.col("crawled_ts")).alias("published_in_future_pct"),
    ).orderBy("source"), out, "quality_by_source")

    # ---------------------------------------------------------------- Thay đổi (sửa / gỡ bài)
    save(df.groupBy("source").agg(
        F.countDistinct("article_id").alias("articles"),
        F.countDistinct(F.when(F.col("version_no") > 1, F.col("article_id"))).alias("edited_articles"),
        F.countDistinct(F.when(F.col("is_removed"), F.col("article_id"))).alias("removed_articles"),
    ).orderBy("source"), out, "changes_by_source")

    # ---------------------------------------------------------------- Trùng lặp
    # (a) Cùng báo: cùng (article_id, version_no) xuất hiện > 1 lần, ví dụ do giao nhận at-least-once
    dup_same = df.groupBy("article_id", "version_no").count().where("count > 1")
    summary["duplicate_records_same_version"] = dup_same.count()
    # (b) Giữa các báo: cùng tiêu đề (đã chuẩn hóa) ở nhiều báo. Đo thô; MinHash ở batch layer đo chính xác hơn
    norm_title = F.lower(F.regexp_replace(F.trim("title"), r"\s+", " "))
    cross = (df.where(F.col("title").isNotNull())
             .groupBy(norm_title.alias("title_norm"))
             .agg(F.countDistinct("source").alias("n_sources"), F.collect_set("source").alias("sources"))
             .where("n_sources > 1"))
    summary["same_title_across_sources"] = cross.count()
    save(cross.select("title_norm", "n_sources", F.concat_ws(",", "sources").alias("sources"))
         .orderBy(F.desc("n_sources")).limit(200), out, "cross_source_same_title", show=False)

    with open(os.path.join(out, "summary.json"), "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2)
    print("\n=== summary\n" + json.dumps(summary, ensure_ascii=False, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
