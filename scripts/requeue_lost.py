"""Đưa lại vào hàng đợi các bài crawl trong lúc Kafka lỗi (khi crawler chạy --no-file).

Crawler đánh dấu bài "đã thấy" ngay sau khi gọi sink.write(); KafkaSink gửi bất đồng bộ nên
khi broker chết, bài bị đánh dấu nhưng không tới được HDFS. Script này (chạy khi crawler ĐÃ DỪNG):
  - lấy các bài có first_seen >= --since,
  - xóa khỏi bảng articles và đưa URL vào frontier với kind 'gap' (ưu tiên như lấp lỗ hổng),
để lần chạy sau crawler tải lại. Bài nào thực ra đã tới Kafka sẽ thành bản trùng
(article_id, version_no=1), bị loại ở bước dedup của 02_clean.

    python scripts/requeue_lost.py --since 2026-12-18T12:40 [--dry-run]
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DB = ROOT / "ingestion" / "news-crawler" / "data" / "state" / "crawler.db"
sys.path.insert(0, str(ROOT / "ingestion" / "news-crawler"))
from crawler.state import PRIORITY  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", required=True, help="ISO, giờ VN, ví dụ 2026-12-18T12:40")
    ap.add_argument("--db", default=str(DB))
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()

    con = sqlite3.connect(a.db)
    rows = con.execute(
        "SELECT article_id, url, source, version_no FROM articles WHERE first_seen >= ?", (a.since,)
    ).fetchall()
    by_src: dict[str, int] = {}
    for _, _, s, _ in rows:
        by_src[s] = by_src.get(s, 0) + 1
    print(f"{len(rows)} bài có first_seen >= {a.since}: {dict(sorted(by_src.items()))}")
    if a.dry_run or not rows:
        return

    ts = datetime.now().astimezone().isoformat(timespec="seconds")
    hint = json.dumps({"requeued_after": "kafka_outage"})
    with con:
        for aid, url, src, _ in rows:
            con.execute("DELETE FROM articles WHERE article_id = ?", (aid,))
            con.execute(
                "INSERT OR IGNORE INTO frontier(article_id, url, source, kind, priority, status, "
                "attempts, next_try_at, hint, created_at) VALUES(?,?,?,'gap',?,'pending',0,?,?,?)",
                (aid, url, src, PRIORITY["gap"], ts, hint, ts),
            )
    print("Đã đưa lại vào hàng đợi:", con.execute(
        "SELECT count(*) FROM frontier WHERE hint LIKE '%kafka_outage%'").fetchone()[0])


if __name__ == "__main__":
    main()
