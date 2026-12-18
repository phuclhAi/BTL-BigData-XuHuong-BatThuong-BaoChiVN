"""Bước 5 batch layer: TF-IDF bằng Spark (so với MapReduce ở E6), features/tokens -> features + views.

Định nghĩa (giống batch/mapreduce/tfidf_mr.py): tài liệu = bài viết, cột `tokens` (tiêu đề + sapo + nội dung)
  tf(t, d) = n(t, d) / sum_t n(t, d)      idf(t) = ln(N / df(t))      tfidf = tf * idf
Mỗi bài giữ top-K từ (điểm giảm dần, rồi từ tăng dần).

  --mode exact    : DataFrame (explode -> groupBy), ghi
                      /news/features/tfidf       (article_id, rank, term, tfidf, ...) phân vùng published_month
                      /news/views/term_df        (term, df, idf, n_docs)
                      /news/views/term_df_daily  (published_date, term, df) phân vùng published_month:
                        df toàn kho = tổng theo ngày (mỗi bài thuộc đúng một ngày) -> ngày mới chỉ cần cộng thêm
                        (đề xuất mục 8: "term_df cập nhật tăng dần theo ngày, không quét lại toàn kho").
  --mode hashing  : Spark ML HashingTF(2^18) + IDF, ghi vector thưa /news/features/tfidf_vec.
  --no-cache      : không cache bảng (doc, term, n) dùng 3 lần (E6: có/không cache).
  --output-root   : ghi vào thư mục khác (E6 ghi /news/tmp/e6/... để không đè bản chính).

    spark-submit /opt/project/batch/spark/05_tfidf.py [--mode exact|hashing] [--no-cache] [--no-views]
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))
from common.hdfs import Hdfs  # noqa: E402

VN = timezone(timedelta(hours=7))


def shuffle_bytes(spark) -> dict:
    """Tổng shuffle write/read của ứng dụng, lấy từ REST API của Spark UI (driver)."""
    sc = spark.sparkContext
    try:
        url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/stages?status=complete"
        stages = json.load(urllib.request.urlopen(url, timeout=10))
        w = sum(s.get("shuffleWriteBytes", 0) for s in stages)
        r = sum(s.get("shuffleReadBytes", 0) for s in stages)
        return {"shuffle_write_mb": round(w / 2**20, 1), "shuffle_read_mb": round(r / 2**20, 1),
                "stages": len(stages)}
    except Exception as e:  # noqa: BLE001 - chỉ là số đo phụ
        return {"shuffle_error": str(e)}


def run_exact(spark, fs, tok, args, out_root, rep):
    t = time.perf_counter()
    n_docs = tok.count()
    rep["n_docs"] = n_docs
    pairs = (tok.select("article_id", F.explode("tokens").alias("term"))
             .groupBy("article_id", "term").agg(F.count(F.lit(1)).alias("n")))
    if args.cache:
        pairs = pairs.cache()
    doclen = pairs.groupBy("article_id").agg(F.sum("n").alias("len"))
    dfreq = pairs.groupBy("term").agg(F.count(F.lit(1)).alias("df"))
    scored = (pairs.join(doclen, "article_id").join(dfreq, "term")
              .withColumn("tfidf", F.col("n") / F.col("len") * F.log(F.lit(float(n_docs)) / F.col("df"))))
    w = Window.partitionBy("article_id").orderBy(F.desc("tfidf"), F.asc("term"))
    top = (scored.withColumn("rank", F.row_number().over(w)).where(F.col("rank") <= args.top_k)
           .select("article_id", "rank", "term", "tfidf", "df"))
    meta = tok.select("article_id", "source", "category", "published_date", "published_month")
    out = out_root + "/features/tfidf"
    (top.join(meta, "article_id").repartition("published_month").sortWithinPartitions("article_id", "rank")
        .write.mode("overwrite").partitionBy("published_month").parquet(out))
    rep["seconds_tfidf"] = round(time.perf_counter() - t, 1)

    if args.views:
        t = time.perf_counter()
        (dfreq.withColumn("idf", F.log(F.lit(float(n_docs)) / F.col("df"))).withColumn("n_docs", F.lit(n_docs))
              .coalesce(1).sortWithinPartitions(F.desc("df"))
              .write.mode("overwrite").parquet(out_root + "/views/term_df"))
        daily = (tok.select("published_month", "published_date", F.explode(F.array_distinct("tokens")).alias("term"))
                 .groupBy("published_month", "published_date", "term").agg(F.count(F.lit(1)).alias("df")))
        (daily.repartition("published_month").sortWithinPartitions("published_date", "term")
              .write.mode("overwrite").partitionBy("published_month").parquet(out_root + "/views/term_df_daily"))
        rep["seconds_views"] = round(time.perf_counter() - t, 1)

    res = spark.read.parquet(out)
    rep["rows_tfidf"] = res.count()
    rep["vocabulary"] = spark.read.parquet(out_root + "/views/term_df").count() if args.views else None
    rep["output_mb"] = round(sum(s for _, s in fs.glob(out + "/published_month=*/*.parquet")) / 2**20, 1)
    sample = (res.where(F.col("rank") <= 8).groupBy("article_id")
              .agg(F.sort_array(F.collect_list(F.struct("rank", "term"))).alias("t")).limit(3).collect())
    rep["sample_top_terms"] = {r["article_id"]: [x["term"] for x in r["t"]] for r in sample}
    if args.cache:
        pairs.unpersist()


def run_hashing(spark, fs, tok, args, out_root, rep):
    from pyspark.ml.feature import IDF, HashingTF
    t = time.perf_counter()
    data = tok.select("article_id", "published_month", "tokens")
    if args.cache:
        data = data.cache()
    tf = HashingTF(inputCol="tokens", outputCol="tf", numFeatures=1 << 18).transform(data)
    model = IDF(inputCol="tf", outputCol="tfidf").fit(tf)
    out = out_root + "/features/tfidf_vec"
    (model.transform(tf).select("article_id", "published_month", "tfidf")
         .write.mode("overwrite").partitionBy("published_month").parquet(out))
    rep["seconds_tfidf"] = round(time.perf_counter() - t, 1)
    rep["n_docs"] = spark.read.parquet(out).count()
    rep["output_mb"] = round(sum(s for _, s in fs.glob(out + "/published_month=*/*.parquet")) / 2**20, 1)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--hdfs", default="hdfs://namenode:8020")
    ap.add_argument("--tokens", default="/news/features/tokens")
    ap.add_argument("--output-root", default="/news")
    ap.add_argument("--mode", choices=["exact", "hashing"], default="exact")
    ap.add_argument("--no-cache", dest="cache", action="store_false")
    ap.add_argument("--no-views", dest="views", action="store_false")
    ap.add_argument("--top-k", type=int, default=20)
    ap.add_argument("--report", default="/opt/project/batch/reports/tfidf_latest.json")
    args = ap.parse_args()

    spark = SparkSession.builder.appName(f"05-tfidf-{args.mode}{'' if args.cache else '-nocache'}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    fs = Hdfs(spark, args.hdfs)
    t0 = time.perf_counter()
    tok = spark.read.parquet(args.hdfs + args.tokens).where(F.size("tokens") > 0)
    rep = {"generated_at": datetime.now(VN).isoformat(timespec="seconds"), "mode": args.mode,
           "cache": args.cache, "top_k": args.top_k, "output_root": args.output_root}
    out_root = args.hdfs + args.output_root
    (run_exact if args.mode == "exact" else run_hashing)(spark, fs, tok, args, out_root, rep)
    rep["seconds_total"] = round(time.perf_counter() - t0, 1)
    rep.update(shuffle_bytes(spark))

    if args.report:
        os.makedirs(os.path.dirname(args.report), exist_ok=True)
        with open(args.report, "w", encoding="utf-8") as f:
            json.dump(rep, f, ensure_ascii=False, indent=2)
    print("[tfidf] " + json.dumps(rep, ensure_ascii=False))
    spark.stop()


if __name__ == "__main__":
    main()
