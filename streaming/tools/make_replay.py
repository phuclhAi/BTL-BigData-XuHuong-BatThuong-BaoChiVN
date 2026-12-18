"""Tạo bộ dữ liệu phát lại cho speed layer (E8, demo velocity ×100).

Lấy bài từ vùng clean (chỉ các cột speed layer cần, không HTML) và gán cho mỗi bài một thời điểm "đến" giả lập:

    crawled_at = published_at + độ trễ thu thập

với độ trễ rút ngẫu nhiên (seed cố định) từ phân phối THẬT của các bài crawler lấy qua RSS (crawl_kind = 'rss',
phiên bản 1, trong vùng archive), bỏ 2 giờ đầu (lần quét đầu gom cả tin cũ nhiều ngày, p50 ~3 giờ). Khi crawler
chạy ổn định: p50 ~6 phút, p90 ~50 phút; lúc crawler khởi động lại (23 giờ ngày 17/12) p50 ~2 giờ. Bài crawl ngược
không dùng được vì crawled_at của chúng là ngày chạy crawl ngược.

Giữ các bài có thời điểm đến trong [--start, --end), sắp theo thời điểm đến. `replay_landing.py --speedup N` đọc
file này và gửi vào Kafka theo nhịp crawled_at, nhanh hơn N lần:

    spark-submit /opt/project/streaming/tools/make_replay.py --start 2026-12-17T00:00 --end 2026-12-18T12:00
    python ingestion/kafka_producer/replay_landing.py data/replay/replay_20261217T0000_20261218T1200.jsonl.gz \\
        --topic replay_articles --speedup 100
"""
from __future__ import annotations

import argparse
import gzip
import json
import os
import random
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

VN = timezone(timedelta(hours=7))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--hdfs", default="hdfs://namenode:8020")
    ap.add_argument("--clean", default="/news/clean/articles")
    ap.add_argument("--archive", default="/news/archive")
    ap.add_argument("--start", required=True, help="giờ Việt Nam, yyyy-MM-ddTHH:mm")
    ap.add_argument("--end", required=True)
    ap.add_argument("--max-lag-days", type=float, default=7, help="bỏ độ trễ RSS lớn hơn (bài cũ lần crawl đầu)")
    ap.add_argument("--warmup-hours", type=float, default=2,
                    help="bỏ các bài crawl trong N giờ đầu của crawler: lần quét đầu gom cả tin cũ nhiều ngày")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--out-dir", default="/opt/project/data/replay")
    args = ap.parse_args()

    start = datetime.fromisoformat(args.start).replace(tzinfo=VN)
    end = datetime.fromisoformat(args.end).replace(tzinfo=VN)
    spark = SparkSession.builder.appName("make-replay").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    lag = (F.to_timestamp("crawled_at").cast("long") - F.to_timestamp("published_at").cast("long")) / 60.0
    rss = (spark.read.parquet(args.hdfs + args.archive)
           .where((F.col("crawl_kind") == "rss") & (F.col("version_no").cast("int") == 1))
           .select(lag.alias("lag"), F.to_timestamp("crawled_at").cast("long").alias("c")))
    first = rss.agg(F.min("c")).first()[0]
    lags = sorted(r["lag"] for r in rss.where(F.col("c") >= first + args.warmup_hours * 3600)
                  .where(f"lag >= 0 AND lag <= {args.max_lag_days * 1440}").collect())
    if not lags:
        raise SystemExit("Không có bản ghi RSS để lấy phân phối độ trễ")

    lo = start - timedelta(days=args.max_lag_days)
    rows = (spark.read.parquet(args.hdfs + args.clean)
            .withColumn("pub_s", F.col("published_ts").cast("long"))    # epoch: tránh lệch múi giờ của Python
            .where((F.col("pub_s") >= int(lo.timestamp())) & (F.col("pub_s") < int(end.timestamp())))
            .select("article_id", "source", "title", "sapo", "pub_s")
            .orderBy("article_id").collect())
    rnd = random.Random(args.seed)
    out = []
    for r in rows:
        pub = datetime.fromtimestamp(r["pub_s"], VN)
        lag_min = rnd.choice(lags)
        arrive = pub + timedelta(minutes=lag_min)
        if start <= arrive < end:
            out.append((arrive, {
                "article_id": r["article_id"], "source": r["source"], "title": r["title"], "sapo": r["sapo"],
                "published_at": pub.isoformat(), "crawled_at": arrive.isoformat(timespec="seconds"),
                "version_no": 1, "crawl_kind": "replay", "lag_min": round(lag_min, 1)}))
    out.sort(key=lambda x: x[0])

    os.makedirs(args.out_dir, exist_ok=True)
    name = f"replay_{start:%Y%m%dT%H%M}_{end:%Y%m%dT%H%M}.jsonl.gz"
    path = os.path.join(args.out_dir, name)
    with gzip.open(path, "wt", encoding="utf-8") as f:
        for _, rec in out:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    q = lambda p: round(lags[int(p * (len(lags) - 1))], 1)  # noqa: E731
    print("[make_replay] " + json.dumps({
        "file": path, "records": len(out), "hours": (end - start).total_seconds() / 3600,
        "rss_lags": len(lags), "lag_p50_min": q(0.5), "lag_p90_min": q(0.9), "lag_p99_min": q(0.99),
        "late_gt_30m": round(sum(1 for _, r in out if r["lag_min"] > 30) / max(len(out), 1), 3),
        "late_gt_2h": round(sum(1 for _, r in out if r["lag_min"] > 120) / max(len(out), 1), 3),
        "late_gt_6h": round(sum(1 for _, r in out if r["lag_min"] > 360) / max(len(out), 1), 3),
    }, ensure_ascii=False))
    spark.stop()


if __name__ == "__main__":
    main()
