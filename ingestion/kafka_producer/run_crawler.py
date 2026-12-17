"""Chạy crawler, ghi song song ra file cục bộ (sao lưu) và vào Kafka.

Không sửa code crawler (submodule): chỉ thay `crawler.sink` bằng `TeeSink(FileSink, KafkaSink)`.

    python ingestion/kafka_producer/run_crawler.py run
    python ingestion/kafka_producer/run_crawler.py once --limit 5
    python ingestion/kafka_producer/run_crawler.py --bootstrap localhost:9092 --no-file run
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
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
