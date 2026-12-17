# Kafka producer

Nối crawler với cụm Big Data:

- `KafkaSink`: cùng giao diện `Sink` trong `news-crawler/crawler/sinks.py` (`write`, `close`),
  ghi mỗi bản tin vào topic `articles` (key = `article_id`).
- `replay_landing.py`: đọc các file `data/landing/articles/**/*.jsonl.gz` đã crawl và đẩy lại vào Kafka
  hoặc chép thẳng lên HDFS (dùng cho dữ liệu crawl ngược).
