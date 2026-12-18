"""Bước 1 batch layer: gộp file nhỏ vùng landing -> archive, đổi sang Parquet zstd (đề xuất bản 2, mục 6.2; E1, E2).

Flume ghi JSON gzip, file ~35 MB (nhỏ hơn block 128 MB). Với mỗi ngày thu thập (dt=), job này gộp:
    file landing đã đóng của ngày + file archive đã có của ngày (JSON cũ hoặc Parquet của lần gộp trước)
thành ceil(dung lượng ước tính / 128 MB) file Parquet zstd, giữ nguyên mọi trường (kể cả html, mọi phiên bản).

Vì sao Parquet zstd (E1): nhỏ hơn JSON gzip 2,6 lần (HTML các bài cùng báo có chung khung giao diện, cửa sổ
nén zstd bắt được phần lặp còn gzip 32 KB thì không), đọc vài cột nhanh hơn 8-25 lần, và chia nhỏ được theo
row group (một file gzip lớn chỉ một task đọc được, E2).

Không mất dữ liệu khi dừng giữa chừng:
  1. kiểm tra: mọi dòng parse được, không có trường lạ ngoài schema (nếu có -> dừng, giữ nguyên);
  2. ghi vào thư mục tạm, đọc lại đếm số dòng phải khớp;
  3. chuyển file mới vào archive/dt=D (lúc này dữ liệu bị lặp, không mất);
  4. mới xóa file archive cũ và file landing đã gộp.
  Dừng ở bất kỳ bước nào chỉ để lại bản ghi trùng; bước làm sạch khử trùng theo (article_id, version_no).

    spark-submit /opt/project/batch/spark/01_compact.py                     # mọi ngày trước hôm nay
    spark-submit /opt/project/batch/spark/01_compact.py --include-open-day  # cả hôm nay (file đã đóng)
"""

from __future__ import annotations

import argparse
import math
import os
import sys
import time
from datetime import date, datetime, timedelta, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))
from common.hdfs import Hdfs  # noqa: E402
from common.master import read_files  # noqa: E402
from common.schema import ARTICLE_SCHEMA  # noqa: E402

VN = timezone(timedelta(hours=7))
# Tỷ lệ dung lượng Parquet zstd / JSON gzip: E1 đo 0,39 (không sắp xếp); khi sắp theo báo như dưới đây
# đo được 0,18 (264 MB / 1.473 MB, 17/12/2026). Dùng 0,2 để file ra ~128 MB.
JSON_GZ_TO_PARQUET_ZSTD = 0.2


def check_landing(spark, files: list[str], day: str) -> None:
    """Dừng nếu có dòng không parse được hoặc trường ngoài schema (tránh âm thầm làm rơi dữ liệu)."""
    if not files:
        return
    t = spark.read.text(files)
    keys = {r[0] for r in t.select(F.explode(F.json_object_keys("value"))).distinct().collect()}
    extra = keys - set(ARTICLE_SCHEMA.names)
    if extra:
        raise RuntimeError(f"[{day}] landing có trường ngoài schema {sorted(extra)}: cập nhật common/schema.py trước")
    bad = t.where(F.get_json_object("value", "$.article_id").isNull()).count()
    if bad:
        raise RuntimeError(f"[{day}] {bad} dòng landing không parse được / thiếu article_id; giữ nguyên")


def compact_day(spark, fs: Hdfs, landing: str, archive: str, day: str, target_mb: int, delete: bool) -> dict:
    land = fs.glob(f"{landing}/dt={day}/hour=*/*")
    old = fs.glob(f"{archive}/dt={day}/*")
    if not land and not old:
        return {"day": day, "files_in": 0}
    old_json = [x for x in old if not x[0].endswith(".parquet")]
    old_pq = [x for x in old if x[0].endswith(".parquet")]
    if not land and not old_json and len(old_pq) <= max(1, math.ceil(sum(s for _, s in old_pq) / (target_mb * 2**20))):
        return {"day": day, "files_in": len(old_pq), "skipped": "đã gộp"}
    t0 = time.perf_counter()

    check_landing(spark, [p for p, _ in land + old_json], day)
    est = sum(s for _, s in old_pq) + JSON_GZ_TO_PARQUET_ZSTD * sum(s for _, s in land + old_json)
    n_out = max(1, math.ceil(est / (target_mb * 2**20)))

    df = read_files(spark, [p for p, _ in land + old], with_html=True)
    n_in = df.count()
    stamp = datetime.now(VN).strftime("%Y%m%d%H%M%S")
    staging = f"{archive}/_staging/dt={day}/run={stamp}"
    (df.repartition(n_out, "article_id")          # cùng một bài (mọi phiên bản) nằm cùng file
       .sortWithinPartitions("source", "article_id", "version_no")   # HTML cùng báo đứng cạnh nhau -> nén tốt
       .write.mode("error").option("compression", "zstd").parquet(staging))

    n_check = spark.read.parquet(staging).count()
    if n_check != n_in:
        raise RuntimeError(f"[{day}] số dòng không khớp: đầu vào {n_in} != staging {n_check}; giữ nguyên")

    dest = f"{archive}/dt={day}"
    fs.mkdirs(dest)
    new_files = fs.glob(f"{staging}/part-*.parquet")
    for i, (p, _) in enumerate(new_files):
        if not fs.rename(p, f"{dest}/compact-{stamp}-{i:05d}.zstd.parquet"):
            raise RuntimeError(f"Không đổi tên được {p}")
    fs.delete(staging, recursive=True)
    for p, _ in old:                                  # bản cũ của ngày đã nằm trong file mới
        fs.delete(p)
    if delete:
        for p, _ in land:
            fs.delete(p)
    out_bytes = sum(s for _, s in fs.glob(f"{dest}/compact-{stamp}-*"))
    return {"day": day, "landing_files": len(land), "landing_mb": round(sum(s for _, s in land) / 2**20, 1),
            "archive_files_before": len(old), "archive_mb_before": round(sum(s for _, s in old) / 2**20, 1),
            "records": n_in, "files_out": len(new_files), "mb_out": round(out_bytes / 2**20, 1),
            "seconds": round(time.perf_counter() - t0, 1), "deleted_landing": delete}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--hdfs", default="hdfs://namenode:8020")
    ap.add_argument("--landing", default="/news/landing/articles")
    ap.add_argument("--archive", default="/news/archive/articles")
    ap.add_argument("--date", help="chỉ gộp ngày này (YYYY-MM-DD)")
    ap.add_argument("--include-open-day", action="store_true",
                    help="gộp cả hôm nay (chỉ file đã đóng; lần sau gộp lại cả ngày)")
    ap.add_argument("--target-mb", type=int, default=128, help="kích thước file đích (bằng block HDFS)")
    ap.add_argument("--keep-landing", action="store_true", help="không xóa file landing sau khi gộp")
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("01-compact")
             .config("spark.sql.parquet.columnarReaderBatchSize", "256")   # html ~250 KB/dòng (E1)
             # Mỗi task sort + ghi ~100 MB Parquet zstd (~1 GB HTML giải nén): 2 lõi/task -> 2 task song song
             # thay vì 4, mỗi task có gấp đôi bộ nhớ thực thi (4 task cùng lúc từng OOM ở ngày 2026-12-17).
             .config("spark.task.cpus", "2")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    fs = Hdfs(spark, args.hdfs)
    landing, archive = args.hdfs + args.landing, args.hdfs + args.archive

    today = datetime.now(VN).date()
    days = {d.split("=", 1)[1] for d in fs.list_dirs(landing) if d.startswith("dt=")}
    days |= {d.split("=", 1)[1] for d in fs.list_dirs(archive) if d.startswith("dt=")}
    days = sorted(days)
    if args.date:
        days = [d for d in days if d == args.date]
    if not args.include_open_day:
        days = [d for d in days if date.fromisoformat(d) < today]
    if not days:
        print("Không có ngày nào cần gộp (hôm nay chỉ gộp khi có --include-open-day).")

    for d in days:
        print("[compact]", compact_day(spark, fs, landing, archive, d, args.target_mb, not args.keep_landing))
    spark.stop()


if __name__ == "__main__":
    main()
