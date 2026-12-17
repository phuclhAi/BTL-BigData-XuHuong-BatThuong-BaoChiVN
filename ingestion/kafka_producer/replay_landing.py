"""Phát lại các file JSONL (.jsonl.gz) của crawler vào Kafka.

Dùng cho:
- nạp dữ liệu crawl ngược / dữ liệu đã crawl trước khi có Kafka;
- demo velocity: phát lại theo đúng nhịp thời gian gốc nhưng nhanh hơn N lần (đề xuất mục 4).

    python ingestion/kafka_producer/replay_landing.py "ingestion/news-crawler/data/landing/articles/**/*.jsonl.gz"
    python ingestion/kafka_producer/replay_landing.py "<glob>" --speedup 100      # nhịp gốc theo crawled_at, nhanh ×100
    python ingestion/kafka_producer/replay_landing.py "<glob>" --rate 50          # 50 bản ghi/giây
"""

from __future__ import annotations

import argparse
import glob
import gzip
import json
import logging
import sys
import time
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from kafka_sink import KafkaSink  # noqa: E402


def iter_records(pattern: str):
    files = sorted(glob.glob(pattern, recursive=True))
    if not files:
        sys.exit(f"Không thấy file nào khớp: {pattern}")
    logging.info("%d file", len(files))
    for f in files:
        opener = gzip.open if f.endswith(".gz") else open
        with opener(f, "rt", encoding="utf-8") as fh:
            for line in fh:
                if line.strip():
                    yield json.loads(line)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("pattern", help="glob tới các file .jsonl.gz / .jsonl")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="raw_articles")
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--speedup", type=float, help="giữ nhịp theo crawled_at, nhanh hơn N lần")
    g.add_argument("--rate", type=float, help="số bản ghi mỗi giây")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    sink = KafkaSink(args.bootstrap, args.topic)
    t0_wall = time.monotonic()
    t0_event = None
    n = 0
    try:
        for rec in iter_records(args.pattern):
            if args.speedup and rec.get("crawled_at"):
                ev = datetime.fromisoformat(rec["crawled_at"]).timestamp()
                t0_event = t0_event if t0_event is not None else ev
                wait = (ev - t0_event) / args.speedup - (time.monotonic() - t0_wall)
                if wait > 0:
                    time.sleep(wait)
            elif args.rate:
                wait = n / args.rate - (time.monotonic() - t0_wall)
                if wait > 0:
                    time.sleep(wait)
            sink.write(rec)
            n += 1
            if n % 1000 == 0:
                logging.info("đã gửi %d", n)
    finally:
        sink.close()
    dt = time.monotonic() - t0_wall
    logging.info("Xong: %d bản ghi trong %.1f giây (%.0f bản ghi/giây)", n, dt, n / dt if dt else 0)


if __name__ == "__main__":
    main()
