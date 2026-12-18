"""E6: kiểm tra MapReduce và Spark cho cùng kết quả TF-IDF (top-K mỗi bài).

    spark-submit /opt/project/experiments/e6_mr_vs_spark/compare_topk.py \
        --mr /news/tmp/e6/mr/top --spark /news/tmp/e6/spark/features/tfidf [--k 10]
"""
import argparse
import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--hdfs", default="hdfs://namenode:8020")
    ap.add_argument("--mr", default="/news/tmp/e6/mr/top")
    ap.add_argument("--spark", default="/news/tmp/e6/spark/features/tfidf")
    ap.add_argument("--k", type=int, default=10)
    a = ap.parse_args()
    spark = SparkSession.builder.appName("e6-compare").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    mr = (spark.read.option("sep", "\t").csv(a.hdfs + a.mr)
          .toDF("article_id", "rank", "term", "tfidf")
          .select("article_id", F.col("rank").cast("int").alias("rank"), "term", F.col("tfidf").cast("double").alias("s_mr")))
    sp = spark.read.parquet(a.hdfs + a.spark).select("article_id", "rank", "term", F.col("tfidf").alias("s_sp"))
    mr_k, sp_k = mr.where(F.col("rank") <= a.k), sp.where(F.col("rank") <= a.k)
    n_sp = sp_k.count()
    same_rank = (mr_k.withColumnRenamed("term", "t_mr")
                 .join(sp_k.withColumnRenamed("term", "t_sp"), ["article_id", "rank"])
                 .where(F.col("t_mr") == F.col("t_sp")).count())
    by_term = mr_k.join(sp_k.drop("rank"), ["article_id", "term"])
    res = {
        "k": a.k,
        "docs_mr": mr.select("article_id").distinct().count(),
        "docs_spark": sp.select("article_id").distinct().count(),
        "rows_topk_mr": mr_k.count(), "rows_topk_spark": n_sp,
        "same_term_same_rank_pct": round(100.0 * same_rank / max(1, n_sp), 3),
        "term_in_both_topk_pct": round(100.0 * by_term.count() / max(1, n_sp), 3),
        "max_abs_score_diff": by_term.agg(F.max(F.abs(F.col("s_mr") - F.col("s_sp")))).first()[0],
    }
    print("[compare] " + json.dumps(res))
    spark.stop()


if __name__ == "__main__":
    main()
