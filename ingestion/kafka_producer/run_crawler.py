"""Chạy crawler, ghi song song ra file cục bộ (sao lưu) và vào Kafka.

Không sửa code crawler (submodule): chỉ thay `crawler.sink` bằng `TeeSink(FileSink, KafkaSink)`.

    python ingestion/kafka_producer/run_crawler.py run
    python ingestion/kafka_producer/run_crawler.py once --limit 5
    python ingestion/kafka_producer/run_crawler.py --bootstrap localhost:9092 --no-file run
    python ingestion/kafka_producer/run_crawler.py --backfill --until 2026-05-08 run   # bật crawl ngược
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
from datetime import date
from pathlib import Path

HERE = Path(__file__).resolve().parent
CRAWLER_DIR = HERE.parent / "news-crawler"
sys.path.insert(0, str(CRAWLER_DIR))
sys.path.insert(0, str(HERE))

from crawler.__main__ import _utf8_stdout, setup_logging  # noqa: E402
from crawler.app import Crawler  # noqa: E402
from crawler.config import load_config  # noqa: E402

from kafka_sink import KafkaSink, TeeSink  # noqa: E402


async def main_async(args) -> None:
    cfg = load_config(args.config)
    setup_logging(cfg.data_dir / "logs", args.verbose)
    if args.backfill:
        # Bật crawl ngược mà không sửa config.yaml của crawler (submodule)
        cfg.backfill.enabled = True
        if args.until:
            cfg.backfill.until = date.fromisoformat(args.until)
        logging.getLogger(__name__).info("Crawl ngược tới %s", cfg.backfill.until)
        for src in cfg.enabled_sources:
            if src.name in args.skip_backfill:
                # Ví dụ VnExpress: trang lưu trữ theo ngày trả 404 (17/12/2026), crawl ngược sẽ lướt qua
                # mọi ngày mà không lấy được bài. Chỉ giữ RSS cho báo này.
                src.backfill.method = None
                logging.getLogger(__name__).info("[%s] Tắt crawl ngược, chỉ đọc RSS", src.name)
    crawler = Crawler(cfg)
    kafka = KafkaSink(args.bootstrap, args.topic)
    crawler.sink = kafka if args.no_file else TeeSink([crawler.sink, kafka])
    try:
        if args.cmd == "run":
            await crawler.run()
        else:
            done = await crawler.once(args.limit)
            logging.getLogger(__name__).info("Xong: %s", done)
    finally:
        await crawler.close()


def main() -> None:
    _utf8_stdout()
    ap = argparse.ArgumentParser(description="Crawler → file cục bộ + Kafka")
    ap.add_argument("--config", default=str(CRAWLER_DIR / "config.yaml"))
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="raw_articles")
    ap.add_argument("--no-file", action="store_true", help="chỉ ghi Kafka, không giữ file JSONL cục bộ")
    ap.add_argument("--backfill", action="store_true", help="bật crawl ngược (tốc độ backfill_rate của từng báo)")
    ap.add_argument("--until", help="crawl ngược tới ngày này (YYYY-MM-DD), mặc định theo config.yaml")
    ap.add_argument("--skip-backfill", default="", metavar="BÁO,BÁO",
                    type=lambda v: [x.strip() for x in v.split(",") if x.strip()],
                    help="các báo không crawl ngược (vẫn đọc RSS), cách nhau dấu phẩy: --skip-backfill vnexpress")
    ap.add_argument("-v", "--verbose", action="store_true")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("run", help="chạy liên tục")
    p_once = sub.add_parser("once", help="đọc RSS một lần")
    p_once.add_argument("--limit", type=int, default=5)
    args = ap.parse_args()
    try:
        asyncio.run(main_async(args))
    except KeyboardInterrupt:
        logging.getLogger(__name__).info("Đã dừng.")


if __name__ == "__main__":
    main()
