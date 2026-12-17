# Kafka producer

| File | Việc làm |
|---|---|
| `kafka_sink.py` | `KafkaSink` (cùng giao diện `Sink` của crawler) và `TeeSink` (ghi nhiều nơi). Key = `article_id`, `acks=all`, nén lz4 |
| `run_crawler.py` | Chạy crawler, ghi song song file JSONL cục bộ (sao lưu) và Kafka. Không sửa code crawler |
| `replay_landing.py` | Phát lại các file `.jsonl.gz` đã crawl vào Kafka; `--speedup 100` để demo velocity |

```bash
# từ thư mục gốc project, sau khi cụm đã chạy và đã chạy scripts/init_cluster.sh
.venv/Scripts/python ingestion/kafka_producer/run_crawler.py once --limit 5     # thử
.venv/Scripts/python ingestion/kafka_producer/run_crawler.py run                # chạy liên tục
.venv/Scripts/python ingestion/kafka_producer/replay_landing.py "ingestion/news-crawler/data/landing/articles/**/*.jsonl.gz"
```

Kafka từ máy host: `localhost:9092`; từ trong mạng Docker: `kafka:19092`.
