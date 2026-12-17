# Speed layer: Spark Structured Streaming

`jobs/speed_layer.py`, consumer group `speed-layer`, đọc topic `raw_articles`:

- Event time = `published_at`, watermark theo độ trễ đo được ở phần phân tích dữ liệu đầu vào (dự kiến 2 giờ).
- Cửa sổ trượt 1 giờ, bước 15 phút: đếm số bài, số báo theo từ khóa; z-score so với baseline đọc từ Cassandra.
- Output mode `update`, ghi Cassandra (số đếm) và Elasticsearch (bài mới) qua `foreachBatch`; checkpoint trên HDFS.
- Bùng phát ghi vào topic `alerts`.

Việc ghi dữ liệu thô xuống HDFS do Flume đảm nhận (`ingestion/flume/`).
