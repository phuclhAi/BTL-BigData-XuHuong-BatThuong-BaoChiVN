"""Bước 1 batch layer: gộp file nhỏ vùng landing -> archive (đề xuất bản 2, mục 6.2, 7.1).

Flume sinh nhiều file nhỏ hơn block HDFS (128 MB). Job này gộp các file ĐÃ ĐÓNG của một ngày thu thập (dt=)
thành ít file ~TARGET_MB, giữ nguyên từng dòng JSON (master dataset không đổi nội dung), rồi xóa file nguồn.

An toàn khi lỗi giữa chừng:
  ghi vào thư mục tạm -> đếm lại số dòng khớp -> chuyển vào archive -> mới xóa file landing.
  Nếu dừng sau khi chuyển mà trước khi xóa, lần sau sẽ có bản ghi trùng: bước làm sạch khử trùng theo
  (article_id, version_no) nên kết quả cuối vẫn đúng.

    spark-submit ... /opt/project/batch/spark/01_compact.py                  # mọi ngày trước hôm nay
    spark-submit ... /opt/project/batch/spark/01_compact.py --date 2026-12-17 --include-open-day
"""

from __future__ import annotations

import argparse
import math
import os
import sys
import time
from datetime import date, datetime, timedelta, timezone

from pyspark.sql import SparkSession

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))
from common.hdfs import Hdfs  # noqa: E402

VN = timezone(timedelta(hours=7))


def compact_day(spark, fs: Hdfs, landing: str, archive: str, day: str, target_mb: int, delete: bool) -> dict:
    files = fs.glob(f"{landing}/dt={day}/hour=*/*")
    if not files:
        return {"day": day, "files_in": 0}
    total = sum(sz for _, sz in files)
    n_out = max(1, math.ceil(total / (target_mb * 1024 * 1024)))
    t0 = time.time()

    lines = spark.read.text([p for p, _ in files])
    n_in = lines.count()
    stamp = datetime.now(VN).strftime("%Y%m%d%H%M%S")
    staging = f"{archive}/_staging/dt={day}/run={stamp}"
    lines.repartition(n_out).write.option("compression", "gzip").mode("error").text(staging)

    n_check = spark.read.text(staging).count()
    if n_check != n_in:
        raise RuntimeError(f"[{day}] số dòng không khớp: landing {n_in} != staging {n_check}; giữ nguyên landing")

    dest = f"{archive}/dt={day}"
    fs.mkdirs(dest)
    out_files = fs.glob(f"{staging}/part-*")
    for i, (p, _) in enumerate(out_files):
        if not fs.rename(p, f"{dest}/compact-{stamp}-{i:05d}.jsonl.gz"):
            raise RuntimeError(f"Không đổi tên được {p}")
    fs.delete(staging, recursive=True)
    if delete:
        for p, _ in files:
            fs.delete(p)
    out_bytes = sum(sz for _, sz in fs.glob(f"{dest}/compact-{stamp}-*"))
    return {"day": day, "files_in": len(files), "mb_in": round(total / 2**20, 1), "records": n_in,
            "files_out": len(out_files), "mb_out": round(out_bytes / 2**20, 1),
            "seconds": round(time.time() - t0, 1), "deleted_landing": delete}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--hdfs", default="hdfs://namenode:8020")
    ap.add_argument("--landing", default="/news/landing/articles")
    ap.add_argument("--archive", default="/news/archive/articles")
    ap.add_argument("--date", help="chỉ gộp ngày này (YYYY-MM-DD)")
    ap.add_argument("--include-open-day", action="store_true",
                    help="cho phép gộp ngày hôm nay (chỉ lấy file đã đóng; phần còn lại gộp ở lần sau)")
    ap.add_argument("--target-mb", type=int, default=128, help="kích thước file đích (bằng block HDFS)")
    ap.add_argument("--keep-landing", action="store_true", help="không xóa file landing sau khi gộp")
    args = ap.parse_args()

    spark = SparkSession.builder.appName("01-compact").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    fs = Hdfs(spark, args.hdfs)
    landing, archive = args.hdfs + args.landing, args.hdfs + args.archive

    today = datetime.now(VN).date()
    days = sorted(d.split("=", 1)[1] for d in fs.list_dirs(landing) if d.startswith("dt="))
    if args.date:
        days = [d for d in days if d == args.date]
    if not args.include_open_day:
        days = [d for d in days if date.fromisoformat(d) < today]
    if not days:
        print("Không có ngày nào cần gộp (ngày hôm nay chỉ gộp khi có --include-open-day).")

    for d in days:
        res = compact_day(spark, fs, landing, archive, d, args.target_mb, not args.keep_landing)
        print("[compact]", res)
    spark.stop()


if __name__ == "__main__":
    main()
