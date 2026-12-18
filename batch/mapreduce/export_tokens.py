"""Xuất features/tokens thành văn bản thuần cho Hadoop Streaming (đầu vào TF-IDF MapReduce, E6).

Mỗi dòng: `article_id \\t tok1 tok2 ...` (cột tokens). Không nén: gzip không chia nhỏ được (E2), MapReduce sẽ
chỉ có 1 map/tệp. Ghi số tài liệu N vào tệp `_N_DOCS` (tệp bắt đầu bằng "_" bị InputFormat bỏ qua).

    spark-submit /opt/project/batch/mapreduce/export_tokens.py [--files 4]
"""
from __future__ import annotations

import argparse
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))
from common.hdfs import Hdfs  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--hdfs", default="hdfs://namenode:8020")
    ap.add_argument("--tokens", default="/news/features/tokens")
    ap.add_argument("--output", default="/news/features/tokens_tsv")
    ap.add_argument("--files", type=int, default=4)
    args = ap.parse_args()

    spark = SparkSession.builder.appName("export-tokens-tsv").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    fs = Hdfs(spark, args.hdfs)
    df = (spark.read.parquet(args.hdfs + args.tokens)
          .where(F.size("tokens") > 0)
          .select(F.concat_ws("\t", "article_id", F.concat_ws(" ", "tokens")).alias("value")))
    out = args.hdfs + args.output
    df.repartition(args.files).write.mode("overwrite").text(out)
    n = spark.read.text(out).count()
    stream = fs.fs.create(fs.path(out + "/_N_DOCS"), True)
    stream.write(bytearray(str(n).encode()))
    stream.close()
    mb = sum(s for _, s in fs.glob(out + "/part-*")) / 2**20
    print(f"[export] {n} bài -> {args.output} ({args.files} tệp, {mb:.1f} MB)")
    spark.stop()


if __name__ == "__main__":
    main()
