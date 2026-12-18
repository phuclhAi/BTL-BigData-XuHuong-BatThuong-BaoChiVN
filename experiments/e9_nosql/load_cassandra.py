"""E9: nạp cùng tập bài (clean + tokens) vào Cassandra (2 bảng theo truy vấn), đo tốc độ ghi.
Phía Elasticsearch dùng batch/spark/09_index_es.py (cùng tập bài, cùng cột).

    spark-submit --packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 \\
        /opt/project/experiments/e9_nosql/load_cassandra.py
"""
import argparse
import json
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--hdfs", default="hdfs://namenode:8020")
    ap.add_argument("--host", default="cassandra1,cassandra2,cassandra3")
    a = ap.parse_args()
    spark = (SparkSession.builder.appName("e9-load-cassandra")
             .config("spark.cassandra.connection.host", a.host)
             .config("spark.cassandra.output.consistency.level", "LOCAL_QUORUM")
             .config("spark.cassandra.output.concurrent.writes", "4")   # như 08_export_cassandra
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    clean = spark.read.parquet(a.hdfs + "/news/clean/articles")
    tok = spark.read.parquet(a.hdfs + "/news/features/tokens").select("article_id", "tokens")
    docs = (clean.join(tok, "article_id", "left").where(F.col("published_ts").isNotNull())
            .select("article_id", "source", "category", "title", "sapo", "content",
                    F.concat_ws(" ", "tokens").alias("tokens"), "url", "published_ts")
            .repartition(4).cache())
    n = docs.count()
    res = {"docs": n}
    for table, cols in [("articles_by_id", docs.columns),
                        ("articles_by_source_day", ["source", "day", "published_ts", "article_id", "title", "category"])]:
        df = docs.withColumn("day", F.to_date("published_ts")).select(*cols)
        t = time.perf_counter()
        df.write.format("org.apache.spark.sql.cassandra").mode("append") \
            .options(keyspace="news", table=table).save()
        sec = time.perf_counter() - t
        res[table] = {"seconds": round(sec, 1), "rows_per_second": round(n / sec)}
    print("[e9_load] " + json.dumps(res))
    spark.stop()


if __name__ == "__main__":
    main()
