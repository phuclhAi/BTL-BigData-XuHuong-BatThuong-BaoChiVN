# Thực nghiệm lưu trữ và xử lý

Mỗi thực nghiệm một thư mục con (`e1_file_format/`, ...) gồm script chạy và ghi chú cấu hình; số đo lưu ở
`results/` (CSV) để vẽ biểu đồ cho báo cáo.

| # | Thực nghiệm | Chương |
|---|---|---|
| E1 | Định dạng file: JSON gzip / Avro / Parquet / ORC | 3.3 |
| E2 | Phân vùng và file nhỏ: `rollSize` của Flume, trước / sau compaction | 3.3 |
| E3 | Chịu lỗi HDFS: tắt DataNode, hệ số nhân bản | 3.1, 3.3 |
| E4 | Kafka: partition, `acks`, tắt broker, consumer group | 5 |
| E5 | Cassandra: mức nhất quán ONE / QUORUM / ALL, tắt node | 4.2, 4.3 |
| E6 | TF-IDF: MapReduce và Spark, combiner, cache | 6, 7 |
| E7 | Presto và Spark SQL (thay Impala): cùng truy vấn, lọc phân vùng; Presto đọc Hive và Cassandra | 2, 4.6, 7 |
| E8 | Speed layer: watermark, trigger, phát lại ×100 | 8 |
| E9 | Cassandra (column-family) và Elasticsearch (document) trên cùng dữ liệu | 4.1 |
