"""E2 - Phân vùng và file nhỏ (đề xuất bản 2, mục 9; bài giảng chương 3.3).

Phần A - file nhỏ:
  A1. Hiện trạng thật trên HDFS: landing (do Flume ghi) và archive (sau compaction): số file, kích thước TB,
      số block, số đối tượng NameNode phải giữ trong RAM (file + thư mục + block, ~150 byte/đối tượng).
  A2. Cùng dữ liệu raw (JSON gzip như landing) ghi ra k file, k = 1..1024: thời gian đọc tăng thế nào khi file nhỏ đi.

Phần B - cách phân vùng vùng clean (Parquet):
  none / theo tháng đăng / theo ngày đăng / theo báo + ngày đăng.
  Đo số file, kích thước TB, thời gian ghi, và 4 truy vấn kèm số file thực sự phải đọc (partition pruning):
  1 ngày, 7 ngày gom theo báo, 1 báo trong 1 ngày, toàn bộ gom theo chuyên mục.

    spark-submit /opt/project/experiments/e2_partition_small_files/run_e2.py [--parts A1,A2,B]
"""

from __future__ import annotations

import argparse
import math
import os
import sys
import time
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, ".."))
sys.path.insert(0, os.path.join(HERE, "..", ".."))
from bench import append_csv, print_table, scan_metrics, timed  # noqa: E402
from common.hdfs import Hdfs  # noqa: E402
from common.master import master_paths, read_files  # noqa: E402
from common.schema import ARTICLE_SCHEMA  # noqa: E402

VN = timezone(timedelta(hours=7))
BLOCK = 128 * 2**20
NN_BYTES_PER_OBJECT = 150
SCHEMA_NO_HTML = StructType([f for f in ARTICLE_SCHEMA.fields if f.name != "html"])


def tree_stats(fs: Hdfs, root: str) -> dict:
    """Duyệt đệ quy: số file, thư mục, block, byte (bỏ file đang ghi / ẩn)."""
    files = dirs = blocks = size = 0
    it = fs.fs.listFiles(fs.path(root), True)
    seen_dirs = set()
    while it.hasNext():
        st = it.next()
        name = st.getPath().getName()
        if name.startswith(("_", ".")):
            continue
        files += 1
        size += st.getLen()
        blocks += max(1, math.ceil(st.getLen() / BLOCK))
        seen_dirs.add(st.getPath().getParent().toString())
    dirs = len(seen_dirs)
    objects = files + dirs + blocks
    return {"files": files, "dirs": dirs, "blocks": blocks, "size_mb": round(size / 2**20, 2),
            "avg_file_mb": round(size / files / 2**20, 3) if files else 0,
            "nn_objects": objects, "nn_mem_kb": round(objects * NN_BYTES_PER_OBJECT / 1024, 1)}


def part_a1(fs, hdfs, run_at) -> list[dict]:
    rows = []
    for zone, root in (("landing (Flume)", "/news/landing/articles"), ("archive (sau compaction)", "/news/archive/articles")):
        if fs.exists(hdfs + root):
            rows.append({"run_at": run_at, "part": "A1", "case": zone, **tree_stats(fs, hdfs + root)})
    return rows


def part_a2(spark, fs, hdfs, out, repeat, run_at) -> list[dict]:
    rows = []
    # chỉ archive: ảnh chụp cố định trong lúc Flume vẫn ghi landing; đưa về dòng JSON như Flume ghi
    src = read_files(spark, master_paths(fs, hdfs, include_landing=False), with_html=True)
    lines = src.select(F.to_json(F.struct(*src.columns)).alias("value"))
    n = lines.count()
    for k in (1, 4, 16, 64, 256, 1024):
        path = f"{hdfs}{out}/A2/k={k}"
        t0 = time.perf_counter()
        lines.repartition(k).write.mode("overwrite").option("compression", "gzip").text(path)
        write_s = round(time.perf_counter() - t0, 3)
        st = tree_stats(fs, path)
        df = spark.read.schema(SCHEMA_NO_HTML).json(path)
        q_count, cnt = timed(lambda: df.count(), repeat)
        q_group, _ = timed(lambda: df.groupBy("source").count().collect(), repeat)
        q_list, _ = timed(lambda: spark.read.text(path).inputFiles(), repeat)
        rows.append({"run_at": run_at, "part": "A2", "case": f"{k} file", **st, "records": cnt,
                     "write_s": write_s, "q_list_s": q_list, "q_count_s": q_count, "q_group_s": q_group})
        print("[E2-A]", rows[-1])
    print(f"(A2 trên {n} bản ghi raw)")
    return rows


LAYOUTS = {
    "none": [],
    "month": ["published_month"],
    "date": ["published_date"],
    "source_date": ["source", "published_date"],
}


def part_b(spark, fs, hdfs, out, repeat, run_at) -> list[dict]:
    clean = spark.read.parquet(f"{hdfs}/news/clean/articles").cache()
    n = clean.count()
    max_day = clean.select(F.max("published_date")).first()[0]
    day = max_day - timedelta(days=1)
    wk_lo = max_day - timedelta(days=6)
    top_source = clean.groupBy("source").count().orderBy(F.desc("count")).first()["source"]
    months_wk = sorted({(wk_lo + timedelta(days=i)).strftime("%Y-%m") for i in range(7)})
    size_mb = sum(sz for _, sz in fs.glob(f"{hdfs}/news/clean/articles/*/*.parquet")) / 2**20
    n_files_none = max(1, math.ceil(size_mb * 2**20 / BLOCK))

    rows = []
    for name, cols in LAYOUTS.items():
        path = f"{hdfs}{out}/B/{name}"
        t0 = time.perf_counter()
        df_w = clean.repartition(n_files_none) if not cols else clean.repartition(*cols)
        w = df_w.sortWithinPartitions("published_ts").write.mode("overwrite")
        (w.partitionBy(*cols) if cols else w).parquet(path)
        write_s = round(time.perf_counter() - t0, 3)
        st = tree_stats(fs, path)

        df = spark.read.parquet(path)
        queries = {
            "q_1day": lambda: df.where((F.col("published_month") == day.strftime("%Y-%m"))
                                       & (F.col("published_date") == F.lit(day))).groupBy().count(),
            "q_7day_by_source": lambda: df.where(F.col("published_month").isin(months_wk)
                                                 & F.col("published_date").between(F.lit(wk_lo), F.lit(max_day)))
                                          .groupBy("source").count(),
            "q_source_1day": lambda: df.where((F.col("source") == top_source)
                                              & (F.col("published_month") == day.strftime("%Y-%m"))
                                              & (F.col("published_date") == F.lit(day))).groupBy().count(),
            "q_all_by_category": lambda: df.groupBy("category").count(),
        }
        row = {"run_at": run_at, "part": "B", "case": name, **st, "records": n, "write_s": write_s}
        for q, build in queries.items():
            holder = {}

            def run(build=build, holder=holder):
                d = build()
                d.collect()
                holder["df"] = d
            row[f"{q}_s"], _ = timed(run, repeat)
            row[f"{q}_files"] = scan_metrics(holder["df"]).get("files_read")
        print("[E2-B]", row)
        rows.append(row)
    clean.unpersist()
    print(f"(B trên {n} bài; ngày lọc {day}; tuần {wk_lo}..{max_day}; báo {top_source})")
    return rows


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--hdfs", default="hdfs://namenode:8020")
    ap.add_argument("--parts", default="A1,A2,B")
    ap.add_argument("--repeat", type=int, default=3)
    ap.add_argument("--out", default="/news/experiments/e2")
    ap.add_argument("--csv-dir", default="/opt/project/experiments/results")
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("E2-partition-small-files")
             .config("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    fs = Hdfs(spark, args.hdfs)
    run_at = datetime.now(VN).isoformat(timespec="seconds")

    parts = args.parts.split(",")
    rows = []
    if "A1" in parts:
        rows += part_a1(fs, args.hdfs, run_at)
    if "A2" in parts:
        rows += part_a2(spark, fs, args.hdfs, args.out, args.repeat, run_at)
    if rows:
        append_csv(f"{args.csv_dir}/e2a_small_files.csv", rows)
        print()
        print_table(rows, ["part", "case", "files", "dirs", "blocks", "avg_file_mb", "nn_objects", "nn_mem_kb",
                           "q_list_s", "q_count_s", "q_group_s"])
    if "B" in parts:
        rows = part_b(spark, fs, args.hdfs, args.out, args.repeat, run_at)
        append_csv(f"{args.csv_dir}/e2b_partitioning.csv", rows)
        print()
        print_table(rows, ["case", "files", "dirs", "avg_file_mb", "nn_objects", "write_s",
                           "q_1day_s", "q_1day_files", "q_7day_by_source_s", "q_7day_by_source_files",
                           "q_source_1day_s", "q_source_1day_files", "q_all_by_category_s", "q_all_by_category_files"])
    spark.stop()


if __name__ == "__main__":
    main()
