# Flume: Kafka → HDFS

Agent `Kafka Source → File Channel → HDFS Sink`, consumer group `flume-hdfs`, đọc topic `raw_articles` và ghi xuống
vùng landing `/news/landing/articles/dt=YYYY-MM-DD/hour=HH/` (JSON Lines nén gzip).

Cấu hình quan trọng cho lưu trữ (thực nghiệm E2):

- `hdfs.rollSize` ≈ 128 MB và `hdfs.rollInterval` = 3600 giây, `hdfs.rollCount` = 0: chỉ đóng file khi đủ lớn hoặc hết giờ, tránh file nhỏ.
- `hdfs.codeC = gzip`, `hdfs.fileType = CompressedStream`.
- File Channel (không dùng Memory Channel) để không mất dữ liệu khi agent khởi động lại; giao nhận là at-least-once,
  bản ghi trùng được loại ở bước làm sạch theo (`article_id`, `version_no`).
