# Thực nghiệm lưu trữ và xử lý

Mỗi thực nghiệm một thư mục con (`e1_file_format/`, ...) gồm script chạy và ghi chú cấu hình; số đo lưu ở
`results/` (CSV) để vẽ biểu đồ cho báo cáo.

| # | Thực nghiệm | Chương | Kết quả chính |
|---|---|---|---|
| [E1](e1_file_format/) | Định dạng file: JSON gzip / Avro / Parquet / ORC | 3.3 | Parquet zstd nhỏ nhất (nén 9,3 lần); đọc 2 cột nhanh hơn JSON gzip 25 lần |
| [E2](e2_partition_small_files/) | Phân vùng và file nhỏ: `rollSize` của Flume, trước / sau compaction | 3.3 | 1.024 file nhỏ: NameNode thêm 228 lần đối tượng, đọc chậm 2 lần; chọn `published_month` |
| [E3](e3_hdfs_fault/) | Chịu lỗi HDFS: tắt DataNode, hệ số nhân bản | 3.1, 3.3 | rf = 1 mất block; rf ≥ 2 đọc đúng; phát hiện node chết sau ~150 s |
| [E4](e4_kafka/) | Kafka: partition, `acks`, tắt broker, consumer group | 5 | `acks=all` tốn 12–44% thông lượng, nhưng 0 bản ghi mất khi leader chết (`acks` 0 / 1 mất 6–9%); consumer chết thì partition đứng 33 s |
| [E5](e5_cassandra_cap/) | Cassandra: mức nhất quán ONE / QUORUM / ALL, tắt node | 4.2, 4.3 | 2/3 node: ALL lỗi ngay; 1/3 node: chỉ ONE chạy; hint phát lại trong 44 s |
| [E6](e6_mr_vs_spark/) | TF-IDF: MapReduce và Spark, combiner, cache | 6, 7 | Spark nhanh hơn ~3 lần; combiner giảm 47% shuffle, nhưng không nhanh hơn trên 1 máy |
| [E7](e7_presto_sparksql/) | Presto và Spark SQL (thay Impala): cùng truy vấn, lọc phân vùng; Presto đọc Hive và Cassandra | 2, 4.6, 7 | Cùng kết quả; Presto nhanh hơn 1,5–3,5 lần ở truy vấn nhỏ, Spark nhanh hơn 1,5 lần ở join lớn; Cassandra có khóa chỉ đọc 81 dòng, không khóa thì chậm 10 lần |
| [E8](e8_speed_layer/) | Speed layer: watermark, trigger, phát lại ×100 | 8 | Watermark 2 giờ: loại 1% bài, bắt 84% sự kiện của batch, sau ~1,5 giờ; z ≥ 4 tăng tỉ lệ khớp từ 47% lên 62% |
| [E9](e9_nosql/) | Cassandra (column-family) và Elasticsearch (document) trên cùng dữ liệu | 4.1 | Cassandra thắng khi tra theo khóa phân vùng; Elasticsearch nhanh hơn 400 lần khi tìm toàn văn |
