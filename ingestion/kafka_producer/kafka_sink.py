"""Đưa bản ghi của crawler vào Kafka.

`KafkaSink` có cùng giao diện `Sink` của crawler (`write`, `close`), nên crawler dùng được mà không phải sửa code
crawler. `TeeSink` ghi song song nhiều nơi: giữ file JSONL cục bộ làm bản sao lưu, đồng thời đẩy vào Kafka.

Cấu hình producer theo đề xuất bản 2, mục 6.1:
- key = article_id: mọi phiên bản của một bài vào cùng partition, giữ đúng thứ tự.
- acks=all: chỉ coi là ghi xong khi mọi bản sao trong ISR đã nhận.
- nén lz4 nếu có thư viện, không thì gzip: bản ghi có HTML, trung bình vài trăm KB trước nén.
"""

from __future__ import annotations

import json
import logging
from typing import Any, Iterable

from kafka import KafkaProducer

log = logging.getLogger(__name__)

MAX_MESSAGE_BYTES = 5 * 1024 * 1024  # khớp max.message.bytes của topic


def _compression() -> str:
    try:
        import lz4  # noqa: F401
        return "lz4"
    except ImportError:
        return "gzip"


def serialize(record: dict[str, Any]) -> bytes:
    return json.dumps(record, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


class KafkaSink:
    def __init__(self, bootstrap: str = "localhost:9092", topic: str = "raw_articles", **producer_overrides):
        self.topic = topic
        self.sent = 0
        self.failed = 0
        self.skipped_too_large = 0
        cfg = dict(
            bootstrap_servers=bootstrap,
            acks="all",
            retries=5,
            linger_ms=50,
            compression_type=_compression(),
            max_request_size=MAX_MESSAGE_BYTES,
            key_serializer=lambda k: k.encode("utf-8"),
        )
        cfg.update(producer_overrides)
        self.producer = KafkaProducer(**cfg)

    def _on_error(self, exc: Exception) -> None:
        self.failed += 1
        log.error("Gửi Kafka lỗi: %s", exc)

    def write(self, record: dict[str, Any]) -> None:
        value = serialize(record)
        if len(value) > MAX_MESSAGE_BYTES:
            # Rất hiếm (trang tương tác cực lớn). Bỏ HTML để vẫn giữ được nội dung chữ.
            record = {**record, "html": None, "html_dropped": True}
            value = serialize(record)
            if len(value) > MAX_MESSAGE_BYTES:
                self.skipped_too_large += 1
                log.warning("Bỏ qua bản ghi quá lớn: %s", record.get("url"))
                return
        fut = self.producer.send(self.topic, key=record["article_id"], value=value)
        fut.add_errback(self._on_error)
        self.sent += 1

    def flush(self) -> None:
        self.producer.flush()

    def close(self) -> None:
        self.producer.flush()
        self.producer.close()
        log.info("KafkaSink: đã gửi %d, lỗi %d, quá lớn %d", self.sent, self.failed, self.skipped_too_large)


class TeeSink:
    """Ghi cùng một bản ghi vào nhiều sink."""

    def __init__(self, sinks: Iterable):
        self.sinks = list(sinks)

    def write(self, record: dict[str, Any]) -> None:
        for s in self.sinks:
            s.write(record)

    def close(self) -> None:
        for s in self.sinks:
            s.close()
