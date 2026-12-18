"""Bước 4 batch layer: tách từ tiếng Việt, clean -> features (đề xuất bản 2, mục 7.1).

Mỗi bài: tokens_ts (tiêu đề + sapo, dùng cho xu hướng / bùng phát: ngắn, nêu đúng sự kiện) và tokens
(tiêu đề + sapo + nội dung, dùng cho TF-IDF / tìm kiếm). Tách bằng pyvi trong pandas UDF (mỗi lô vài nghìn bài,
model nạp một lần mỗi tiến trình Python).

Đầu ra Parquet /news/features/tokens, phân vùng published_month (giống vùng clean, kết quả E2), sắp theo
published_ts. Tính lại toàn bộ mỗi lần (batch recompute).

    spark-submit /opt/project/batch/spark/04_tokenize.py
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf
from pyspark.sql.types import ArrayType, StringType

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))
from common.hdfs import Hdfs  # noqa: E402

VN = timezone(timedelta(hours=7))


@pandas_udf(ArrayType(StringType()))
def tokenize_udf(text: pd.Series) -> pd.Series:
    from common.tokenize_vi import tokenize
    return text.map(tokenize)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--hdfs", default="hdfs://namenode:8020")
    ap.add_argument("--clean", default="/news/clean/articles")
    ap.add_argument("--output", default="/news/features/tokens")
    ap.add_argument("--report", default="/opt/project/batch/reports/tokenize_latest.json")
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("04-tokenize")
             .config("spark.sql.execution.arrow.maxRecordsPerBatch", "2000")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    fs = Hdfs(spark, args.hdfs)
    t0 = time.time()

    clean = spark.read.parquet(args.hdfs + args.clean)
    title_sapo = F.concat_ws(". ", F.coalesce("title", F.lit("")), F.coalesce("sapo", F.lit("")))
    full = F.concat_ws(". ", title_sapo, F.coalesce("content", F.lit("")))
    feats = (clean
             .select("article_id", "source", "category", "published_ts", "published_date", "published_month",
                     title_sapo.alias("_ts"), full.alias("_full"))
             .repartition(16)                       # cân tải cho 4 lõi; mỗi task ~ vài nghìn bài
             .withColumn("tokens_ts", tokenize_udf("_ts"))
             .withColumn("tokens", tokenize_udf("_full"))
             .drop("_ts", "_full")
             .withColumn("n_tokens", F.size("tokens")))
    out = args.hdfs + args.output
    (feats.repartition("published_month").sortWithinPartitions("published_ts")
          .write.mode("overwrite").partitionBy("published_month").parquet(out))

    res = spark.read.parquet(out)
    n = res.count()
    vocab = res.select(F.explode("tokens").alias("t")).distinct().count()
    top = res.select(F.explode("tokens_ts").alias("t")).groupBy("t").count().orderBy(F.desc("count")).limit(30)
    parts = fs.glob(f"{out}/published_month=*/*.parquet")
    stats = res.agg(F.avg("n_tokens").alias("avg"), F.expr("percentile_approx(n_tokens, 0.5)").alias("p50"),
                    F.sum("n_tokens").alias("total"), F.sum(F.size("tokens_ts")).alias("total_ts")).first()
    report = {
        "generated_at": datetime.now(VN).isoformat(timespec="seconds"),
        "articles": n, "tokens_total": stats["total"], "tokens_ts_total": stats["total_ts"],
        "tokens_per_article_avg": round(stats["avg"], 1), "tokens_per_article_p50": stats["p50"],
        "vocabulary": vocab, "output_files": len(parts), "output_mb": round(sum(s for _, s in parts) / 2**20, 1),
        "seconds": round(time.time() - t0, 1),
        "top_title_sapo_terms": {r["t"]: r["count"] for r in top.collect()},
    }
    os.makedirs(os.path.dirname(args.report), exist_ok=True)
    with open(args.report, "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
