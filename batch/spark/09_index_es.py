"""Bước 9: index bài đã làm sạch (+ tokens) vào Elasticsearch, index theo tháng `articles-YYYY.MM` (đề xuất mục 6.3).

Template `serving/elasticsearch/articles-template.json` phải được tạo trước (serving/elasticsearch/README.md).
_id = article_id: chạy lại thì ghi đè, không trùng. tokens ghi thành chuỗi cách nhau bởi dấu cách và phân tích
bằng whitespace -> tìm "đổ_bộ" khớp đúng từ ghép, không khớp "đổ" hay "bộ" lẻ.

Index `bursts` (một dòng một đợt bùng phát của 07_burst, _id = term|start_hour): Kibana hiển thị bùng phát cạnh bài.

    spark-submit --packages org.elasticsearch:elasticsearch-spark-30_2.12:8.15.3 \\
        /opt/project/batch/spark/09_index_es.py [--months 2026-12] [--only articles | bursts]
"""
from __future__ import annotations

import argparse
import json
import os
import time
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

VN = timezone(timedelta(hours=7))
ES_PKG = "org.elasticsearch:elasticsearch-spark-30_2.12:8.15.3"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--hdfs", default="hdfs://namenode:8020")
    ap.add_argument("--clean", default="/news/clean/articles")
    ap.add_argument("--tokens", default="/news/features/tokens")
    ap.add_argument("--months", nargs="*")
    ap.add_argument("--es", default="elasticsearch:9200")
    ap.add_argument("--batch-entries", default="2000")
    ap.add_argument("--views", default="/news/views")
    ap.add_argument("--only", nargs="*", choices=["articles", "bursts"], help="mặc định: cả hai")
    ap.add_argument("--report", default="/opt/project/batch/reports/index_es_latest.json")
    args = ap.parse_args()

    spark = SparkSession.builder.appName("09-index-es").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    t0 = time.perf_counter()
    only = set(args.only or ["articles", "bursts"])
    rep = {"generated_at": datetime.now(VN).isoformat(timespec="seconds"), "months": args.months or "all"}
    es_opts = {"es.nodes": args.es, "es.nodes.wan.only": "true", "es.write.operation": "index"}
    if "bursts" in only:
        ts = lambda c: F.date_format(c, "yyyy-MM-dd'T'HH:mm:ssXXX")  # noqa: E731
        b = (spark.read.parquet(f"{args.hdfs}{args.views}/bursts")
             .select(F.concat_ws("|", "term", ts("start_hour")).alias("doc_id"), "term", "event_id", "event_terms",
                     "event_size", ts("start_hour").alias("start_hour"), ts("end_hour").alias("end_hour"),
                     F.date_format("day", "yyyy-MM-dd").alias("day"), "n_hours", "n_articles", "n_sources",
                     "hour_total", "baseline", "zscore", "first_source", "first_title",
                     ts("first_published_at").alias("first_published_at"), "n_articles_total", "n_sources_total"))
        t = time.perf_counter()
        b.write.format("org.elasticsearch.spark.sql").mode("append").options(**es_opts) \
            .option("es.resource", "bursts").option("es.mapping.id", "doc_id").option("es.mapping.exclude", "doc_id").save()
        rep["bursts"], rep["bursts_seconds"] = b.count(), round(time.perf_counter() - t, 1)
    if "articles" not in only:
        print("[index_es] " + json.dumps(rep, ensure_ascii=False))
        spark.stop()
        return
    clean = spark.read.parquet(args.hdfs + args.clean)
    tok = spark.read.parquet(args.hdfs + args.tokens).select("article_id", "tokens", "n_tokens")
    if args.months:
        clean = clean.where(F.col("published_month").isin(args.months))
    docs = (clean.join(tok, "article_id", "left")
            .where(F.col("published_ts").isNotNull())
            .select("article_id", "source", "category", "category_raw", "url", "author", "tags", "title", "sapo",
                    "content", F.concat_ws(" ", "tokens").alias("tokens"), "n_tokens", "word_count", "version_no",
                    F.date_format("published_ts", "yyyy-MM-dd'T'HH:mm:ssXXX").alias("published_ts"),
                    F.date_format("crawled_ts", "yyyy-MM-dd'T'HH:mm:ssXXX").alias("crawled_at"),
                    F.regexp_replace("published_month", "-", ".").alias("_month"))
            .repartition(4)
            .cache())
    n = docs.count()
    t = time.perf_counter()
    (docs.write.format("org.elasticsearch.spark.sql").mode("append")
         .option("es.nodes", args.es).option("es.nodes.wan.only", "true")
         .option("es.resource", "articles-{_month}")
         .option("es.mapping.id", "article_id")
         .option("es.mapping.exclude", "_month")
         .option("es.write.operation", "index")
         .option("es.batch.size.entries", args.batch_entries)
         .option("es.batch.size.bytes", "8mb")
         .save())
    write_s = round(time.perf_counter() - t, 1)
    rep.update({"docs": n, "write_seconds": write_s, "docs_per_second": round(n / max(write_s, 0.1)),
                "seconds": round(time.perf_counter() - t0, 1)})
    os.makedirs(os.path.dirname(args.report), exist_ok=True)
    with open(args.report, "w", encoding="utf-8") as f:
        json.dump(rep, f, ensure_ascii=False, indent=2)
    print("[index_es] " + json.dumps(rep, ensure_ascii=False))
    spark.stop()


if __name__ == "__main__":
    main()
