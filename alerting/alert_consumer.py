"""Consumer group `alert-bot`: đọc topic `alerts` (speed layer ghi) và báo bùng phát.

Mặc định in ra màn hình và ghi thêm vào data/alerts/alerts.jsonl. Nếu đặt biến môi trường TELEGRAM_BOT_TOKEN và
TELEGRAM_CHAT_ID thì gửi thêm qua bot Telegram (ưu tiên thấp, đề xuất mục 6.1).

Offset được commit sau khi xử lý xong (enable_auto_commit=False): consumer chết giữa chừng thì lần sau đọc lại
cảnh báo chưa xử lý (at-least-once), cùng nguyên tắc với Flume và speed layer.

    .venv/Scripts/python alerting/alert_consumer.py [--from-beginning]
"""
from __future__ import annotations

import argparse
import json
import sys
import os
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

from kafka import KafkaConsumer

VN = timezone(timedelta(hours=7))
ROOT = Path(__file__).resolve().parent.parent


def fmt_ts(v) -> str:
    """Kafka JSON của Spark ghi timestamp dạng ISO có múi giờ của session (giờ VN)."""
    try:
        return datetime.fromisoformat(str(v).replace("Z", "+00:00")).astimezone(VN).strftime("%d/%m %H:%M")
    except ValueError:
        return str(v)


def telegram(text: str) -> None:
    token, chat = os.environ.get("TELEGRAM_BOT_TOKEN"), os.environ.get("TELEGRAM_CHAT_ID")
    if not token or not chat:
        return
    data = urllib.parse.urlencode({"chat_id": chat, "text": text}).encode()
    urllib.request.urlopen(f"https://api.telegram.org/bot{token}/sendMessage", data=data, timeout=10).read()


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")       # console Windows mặc định cp1252
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="alerts")
    ap.add_argument("--group", default="alert-bot")
    ap.add_argument("--from-beginning", action="store_true")
    ap.add_argument("--out", default=str(ROOT / "data" / "alerts" / "alerts.jsonl"))
    ap.add_argument("--layers", default="speed", help="chỉ báo các layer này (phân tách dấu phẩy; '' = mọi layer)")
    args = ap.parse_args()

    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    while True:
        try:
            return consume(args)
        except ValueError as e:                        # kafka-python trên Windows thỉnh thoảng lỗi lúc mới kết nối
            if "Invalid file descriptor" not in str(e):
                raise
            print("[alert-bot] kết nối Kafka chưa xong, thử lại", flush=True)
            time.sleep(1)


def consume(args) -> None:
    consumer = KafkaConsumer(args.topic, bootstrap_servers=args.bootstrap, group_id=args.group,
                             enable_auto_commit=False,
                             auto_offset_reset="earliest" if args.from_beginning else "latest",
                             value_deserializer=lambda b: json.loads(b.decode("utf-8")))
    layers = {x for x in args.layers.split(",") if x}
    print(f"[alert-bot] đọc topic {args.topic}, group {args.group}", flush=True)
    try:
        for msg in consumer:
            a = msg.value
            if layers and a.get("layer") not in layers:
                consumer.commit()
                continue
            text = (f"BÙNG PHÁT: '{a['term']}' {a['n_articles']} bài / {a['n_sources']} báo trong 1 giờ từ "
                    f"{fmt_ts(a['hour'])} (kỳ vọng {a['baseline']:.1f}, z = {a['zscore']}); báo đầu: "
                    f"{a.get('first_source')}")
            print(text, flush=True)
            with open(args.out, "a", encoding="utf-8") as f:
                f.write(json.dumps({**a, "partition": msg.partition, "offset": msg.offset}, ensure_ascii=False) + "\n")
            try:
                telegram(text)
            except OSError as e:
                print(f"[alert-bot] Telegram lỗi: {e}", flush=True)
            consumer.commit()
    except KeyboardInterrupt:
        pass
    finally:
        try:
            consumer.close()
        except ValueError:                             # cùng lỗi socket ở trên, kết nối đã hỏng nên bỏ qua
            pass


if __name__ == "__main__":
    main()
