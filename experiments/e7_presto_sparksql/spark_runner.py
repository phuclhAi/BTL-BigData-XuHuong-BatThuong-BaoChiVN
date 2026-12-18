"""E7, phía Spark SQL: cùng bộ truy vấn, đọc bảng qua Hive Metastore (thay Impala, xem docs/thu-cai-impala.md).

    spark-submit --conf spark.executor.memory=1g --conf spark.cores.max=4 \\
        /opt/project/experiments/e7_presto_sparksql/spark_runner.py [--reps 3]

Một SparkSession cho cả bộ (giống Presto là server chạy sẵn); thời gian khởi động phiên ghi riêng. Mỗi truy vấn:
1 lần làm nóng + --reps lần đo, thời gian = spark.sql(...).collect(). Số file / MB đọc lấy từ metric của node
"Scan parquet" trong REST API của Spark UI (/api/v1/applications/<id>/sql).
"""
from __future__ import annotations

import argparse
import json
import os
import re
import statistics
import sys
import time
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from e7_common import HERE, append_csv, digest, parse_queries  # noqa: E402

UNITS = {"B": 1, "KiB": 2**10, "MiB": 2**20, "GiB": 2**30}


def metric_value(v: str) -> float:
    """'12' hoặc 'total (min, med, max)\\n12.3 MiB (...)' -> số (byte với metric kích thước)."""
    m = re.search(r"([\d.,]+)\s*(B|KiB|MiB|GiB)?\b", v.split("\n")[-1] if "\n" in v else v)
    if not m:
        return 0.0
    return float(m.group(1).replace(",", "")) * UNITS.get(m.group(2) or "B", 1)


def scan_metrics(ui: str, app_id: str, after_id: int) -> tuple[int, dict]:
    data = json.load(urllib.request.urlopen(f"{ui}/api/v1/applications/{app_id}/sql?details=true&length=1000"))
    files = size = 0.0
    last = after_id
    for ex in data:
        if ex["id"] <= after_id:
            continue
        last = max(last, ex["id"])
        for node in ex.get("nodes", []):
            if not node.get("nodeName", "").startswith("Scan"):
                continue
            for m in node.get("metrics", []):
                if m["name"] == "number of files read":
                    files += metric_value(m["value"])
                elif m["name"] == "size of files read":
                    size += metric_value(m["value"])
    return last, {"files_read": int(files), "mb_read": round(size / 2**20, 2)}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--queries", default=os.path.join(HERE, "queries.sql"))
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--only", nargs="*")
    ap.add_argument("--metastore", default="thrift://hive-metastore:9083")
    ap.add_argument("--csv", default="e7_presto_sparksql.csv")
    args = ap.parse_args()

    t0 = time.perf_counter()
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.appName("e7-spark-sql")
             .config("spark.sql.catalogImplementation", "hive")
             .config("spark.hadoop.hive.metastore.uris", args.metastore)
             .config("spark.sql.shuffle.partitions", "8")
             .enableHiveSupport().getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    spark.sql("SELECT 1").collect()
    startup = round(time.perf_counter() - t0, 2)
    ui, app_id = spark.sparkContext.uiWebUrl, spark.sparkContext.applicationId
    print(f"[e7-spark] phiên Spark sẵn sàng sau {startup} s; bảng: "
          f"{[r.tableName for r in spark.sql('SHOW TABLES IN news').collect()]}", flush=True)

    last_id = -1
    out = [{"engine": "spark-sql", "query": "startup", "group": "phiên", "description": "Khởi động SparkSession",
            "reps": 1, "seconds_median": startup, "seconds_min": startup, "seconds_first": startup}]
    for q in parse_queries(args.queries):
        if args.only and q["id"] not in args.only:
            continue
        try:
            t = time.perf_counter()
            spark.sql(q["sql"]).collect()                                        # làm nóng
            first = time.perf_counter() - t
            times, rows = [], []
            for i in range(args.reps):
                if i == args.reps - 1:
                    last_id, _ = scan_metrics(ui, app_id, last_id)               # chỉ đo metric của lần cuối
                t = time.perf_counter()
                df = spark.sql(q["sql"])
                ts_cols = [f.name for f in df.schema.fields if f.dataType.typeName() == "timestamp"]
                for c in ts_cols:   # timestamp -> chuỗi theo giờ phiên (VN), tránh lệch múi giờ của Python
                    df = df.withColumn(c, df[c].cast("string"))
                rows = [tuple(r) for r in df.collect()]
                times.append(time.perf_counter() - t)
            last_id, met = scan_metrics(ui, app_id, last_id)
        except Exception as e:  # noqa: BLE001
            print(f"{q['id']} lỗi: {e}", flush=True)
            out.append({"engine": "spark-sql", "query": q["id"], "group": q["group"], "description": q["desc"],
                        "note": f"lỗi: {str(e)[:150]}"})
            continue
        rec = {"engine": "spark-sql", "query": q["id"], "group": q["group"], "description": q["desc"],
               "reps": len(times), "seconds_median": round(statistics.median(times), 3),
               "seconds_min": round(min(times), 3), "seconds_first": round(first, 3), "rows": len(rows),
               "digest": digest(rows), **met}
        out.append(rec)
        print(json.dumps(rec, ensure_ascii=False), flush=True)
    print("->", append_csv(args.csv, out))
    spark.stop()


if __name__ == "__main__":
    main()
