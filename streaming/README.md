# Spark Structured Streaming

Hai job đọc topic `raw_articles`, mỗi job một consumer group riêng:

| Job | Vai trò | Ghi chú |
|---|---|---|
| `jobs/archiver.py` | Ghi bản ghi thô xuống HDFS landing (`dt=`/`hour=`) | File sink + checkpoint trên HDFS: exactly-once. Thay cho Flume |
| `jobs/speed_layer.py` | Speed layer: đếm từ khóa theo cửa sổ trượt 1 giờ / bước 15 phút, z-score so với baseline | Event time = `published_at`, watermark theo độ trễ đo được; ghi Cassandra qua `foreachBatch`; bùng phát ghi vào topic `alerts` |
