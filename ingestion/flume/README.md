# Flume

Agent `Kafka Source → HDFS Sink`: đọc topic `raw_articles` và ghi dữ liệu thô bất biến xuống HDFS
(`/news/landing/articles/dt=YYYY-MM-DD/hour=HH/`). Đặt file cấu hình agent (`*.conf`) ở đây.

Lưu ý cấu hình `hdfs.rollSize` / `hdfs.rollInterval` để tránh sinh nhiều file nhỏ trên HDFS.
