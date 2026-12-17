"""E1 - Định dạng file (đề xuất bản 2, mục 9; bài giảng chương 3.3).

Ghi cùng một tập dữ liệu ra nhiều định dạng / codec trên HDFS rồi đo:
  - dung lượng, số file;
  - thời gian ghi (trừ thời gian đọc nguồn, đo bằng format "noop");
  - thời gian 4 truy vấn: đếm dòng, đọc 2 cột (gom theo báo, ngày), lọc khoảng 3 ngày, đọc toàn bộ cột.

Hai tập dữ liệu:
  raw   : bản ghi đầy đủ trong archive (có html, như master dataset); chạy 01_compact trước
  clean : vùng clean (không html, đã khử trùng, chuẩn hóa)

JSON được đọc với schema cho sẵn (không suy luận schema), để so công bằng với định dạng tự mô tả.

    spark-submit --packages org.apache.spark:spark-avro_2.12:3.5.6 --conf spark.jars.ivy=/tmp/.ivy2 \
        /opt/project/experiments/e1_file_format/run_e1.py [--datasets raw,clean] [--repeat 3]
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, ".."))
sys.path.insert(0, os.path.join(HERE, "..", ".."))
from bench import append_csv, print_table, timed  # noqa: E402
from common.hdfs import Hdfs  # noqa: E402
from common.master import master_paths, read_files  # noqa: E402

VN = timezone(timedelta(hours=7))
FORMATS = [  # (format, codec)
    ("json", "none"), ("json", "gzip"),
    ("avro", "snappy"), ("avro", "deflate"),
    ("parquet", "snappy"), ("parquet", "gzip"), ("parquet", "zstd"),
    ("orc", "snappy"), ("orc", "zlib"),
]


def load(spark, fs: Hdfs, hdfs: str, dataset: str):
    if dataset == "clean":
        return spark.read.parquet(f"{hdfs}/news/clean/articles"), "published_ts"
    # chỉ archive: ảnh chụp cố định (landing vẫn đang được Flume ghi thêm trong lúc đo).
    # Archive có thể là JSON gzip (lúc chạy E1 lần đầu) hoặc Parquet zstd (sau khi áp dụng kết quả E1).
    paths = master_paths(fs, hdfs, include_landing=False)
    df = read_files(spark, paths, with_html=True).withColumn("published_ts", F.to_timestamp("published_at"))
    return df.drop("published_at"), "published_ts"


def write(df, fmt: str, codec: str, path: str) -> None:
    w = df.write.mode("overwrite")
    if fmt == "avro":
        w = w.format("avro").option("compression", codec)
    else:
        w = w.format(fmt).option("compression", codec)
    if fmt == "orc":
        # ORC mặc định thử dictionary cho cột chuỗi -> giữ cả html trong RAM tới hết stripe -> OOM.
        # Mã hóa trực tiếp cho các cột văn bản dài (tương tự Parquet tự bỏ dictionary khi quá lớn).
        direct = [c for c in ("html", "content") if c in df.columns]
        if direct:
            w = w.option("orc.column.encoding.direct", ",".join(direct))
    w.save(path)


def read(spark, fmt: str, path: str, schema):
    r = spark.read.format(fmt)
    if fmt == "json":
        r = r.schema(schema)
    return r.load(path)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--hdfs", default="hdfs://namenode:8020")
    ap.add_argument("--datasets", default="raw,clean")
    ap.add_argument("--formats", help="lọc, vd: parquet,orc")
    ap.add_argument("--repeat", type=int, default=3)
    ap.add_argument("--reader-batch", default="256", help="số dòng mỗi lô của bộ đọc Parquet/ORC vectorized")
    ap.add_argument("--out", default="/news/experiments/e1")
    ap.add_argument("--csv", default="/opt/project/experiments/results/e1_file_format.csv")
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("E1-file-format")
             .config("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
             # Bản ghi raw rất rộng (html ~250 KB): lô đọc vectorized mặc định 4096 dòng ~ 1 GB -> OOM.
             .config("spark.sql.parquet.columnarReaderBatchSize", args.reader_batch)
             .config("spark.sql.orc.columnarReaderBatchSize", args.reader_batch)
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    fs = Hdfs(spark, args.hdfs)
    run_at = datetime.now(VN).isoformat(timespec="seconds")
    formats = [f for f in FORMATS if not args.formats or f[0] in args.formats.split(",")]

    rows = []
    for ds in args.datasets.split(","):
        src, tcol = load(spark, fs, args.hdfs, ds)
        n = src.count()
        # khoảng lọc 3 ngày: 3 ngày cuối có dữ liệu
        max_day = src.select(F.to_date(F.max(tcol))).first()[0]
        lo, hi = max_day - timedelta(days=2), max_day + timedelta(days=1)
        base_s, _ = timed(lambda: src.write.format("noop").mode("overwrite").save(), args.repeat)
        print(f"[{ds}] {n} bản ghi, đọc nguồn {base_s}s, lọc {lo}..{max_day}")

        json_mb = None
        for fmt, codec in formats:
            path = f"{args.hdfs}{args.out}/{ds}/{fmt}_{codec}"
            t0 = time.perf_counter()
            write(src, fmt, codec, path)
            write_s = round(time.perf_counter() - t0, 3)
            files = [x for x in fs.glob(f"{path}/part-*")]
            size_mb = round(sum(sz for _, sz in files) / 2**20, 2)
            if fmt == "json" and codec == "none":
                json_mb = size_mb

            df = read(spark, fmt, path, src.schema)
            cols = df.columns
            q_count, cnt = timed(lambda: df.count(), args.repeat)
            q_2cols, _ = timed(lambda: df.groupBy("source", F.to_date(tcol)).count().collect(), args.repeat)
            q_filter, _ = timed(lambda: df.where((F.col(tcol) >= str(lo)) & (F.col(tcol) < str(hi))).count(),
                                args.repeat)
            q_full, _ = timed(lambda: df.select(F.sum(F.xxhash64(*cols))).collect(), args.repeat)
            row = {
                "run_at": run_at, "dataset": ds, "records": n, "format": fmt, "codec": codec,
                "files": len(files), "size_mb": size_mb,
                "ratio_vs_json": round(json_mb / size_mb, 2) if json_mb else "",
                "write_s": write_s, "write_net_s": round(max(write_s - base_s, 0), 3),
                "q_count_s": q_count, "q_2cols_s": q_2cols, "q_filter_3d_s": q_filter, "q_full_s": q_full,
                "check_rows": cnt,
            }
            print("[E1]", row, flush=True)
            rows.append(row)
            append_csv(args.csv, [row])
    print()
    print_table(rows, ["dataset", "format", "codec", "files", "size_mb", "ratio_vs_json", "write_net_s",
                       "q_count_s", "q_2cols_s", "q_filter_3d_s", "q_full_s"])
    spark.stop()


if __name__ == "__main__":
    main()
