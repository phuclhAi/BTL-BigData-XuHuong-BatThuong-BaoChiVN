# Đối chiếu bài giảng với project

Mỗi chương của môn học đều phải có một phần trong project **cài đặt** nội dung đó và một **minh chứng** (thực
nghiệm, số đo, ảnh chụp) để đưa vào báo cáo. Mã thực nghiệm E1–E9 theo mục 9 của
[đề xuất bản 2](de-xuat/de-xuat-v2.md).

| Chương | Nội dung chính trong bài giảng | Áp dụng trong project | Minh chứng | Thư mục |
|---|---|---|---|---|
| 1. Tổng quan | 5V; thu thập từ nguồn không đồng nhất; làm sạch chiếm ~80% công sức | Phân tích dữ liệu đầu vào theo 3V + chất lượng; crawler 10 báo, 10 cấu trúc HTML | Báo cáo profiling (mục 3 đề xuất) | `profiling/`, `ingestion/news-crawler/` |
| 2. Hadoop ecosystem | HDFS, MapReduce, YARN, Hive, HBase, Sqoop, Oozie, ZooKeeper | Cụm Hadoop (HDFS + YARN); Flume nạp Kafka → HDFS; Hive Metastore cho bảng external, dùng chung cho Presto và Impala | Cấu hình cụm, Web UI NameNode/YARN | `infra/`, `ingestion/flume/` |
| 3.1. File systems | Trong suốt vị trí, sẵn sàng, nhân bản, ngữ nghĩa *immutable shared files* | Master dataset bất biến, chỉ ghi thêm | E3 | `ingestion/`, `batch/spark/` |
| 3.3. HDFS | Block lớn, metadata trong RAM của NameNode, nhân bản và rack, checksum; định dạng Text / SequenceFile / Avro / Parquet / ORC | Các vùng landing / archive / clean / features / views; compaction chống file nhỏ; chọn Parquet | E1, E2, E3 | `batch/spark/`, `experiments/` |
| 4.1. NoSQL | Key-value, column-family, document, graph; Cassandra, HBase, MongoDB | Hai loại NoSQL ở serving: column-family (Cassandra) cho chuỗi thời gian, document (Elasticsearch) cho kho bài viết; mô hình dữ liệu theo truy vấn | E9; schema CQL, mapping Elasticsearch | `serving/` |
| 4.2. CAP | Sharding, nhân bản, 2PC, CAP, BASE, nhất quán cuối cùng | Chọn AP cho serving layer (Cassandra; Elasticsearch có độ trễ refresh); nhất quán cuối cùng giữa batch view và realtime view | E5 | `serving/cassandra/`, `experiments/` |
| 4.3. DynamoDB | Consistent hashing, virtual node, N/R/W quorum, hinted handoff, Merkle tree, vector clock, gossip | Cassandra dùng đúng các kỹ thuật này: RF = 3, chỉnh mức nhất quán, tắt node thử | E5 | `serving/cassandra/`, `experiments/` |
| 4.6. Presto | SQL trên nhiều nguồn qua connector; partition pruning, predicate pushdown | Presto + connector Hive (Parquet/HDFS) và Cassandra; Spark SQL chạy cùng truy vấn để so sánh (thay Impala) | E7 | `query/` |
| 5. Kafka | Topic, partition, replication/ISR, retention, consumer group, at-least-once / exactly-once | Topic `raw_articles` (khóa `article_id`), `alerts`; 2 nhóm tiêu thụ độc lập; `acks=all` | E4 | `ingestion/kafka_producer/`, `infra/` |
| 6. MapReduce | Map / shuffle / reduce, combiner, partitioner; **TF-IDF bằng chuỗi job** | TF-IDF và đếm từ khóa bằng MapReduce | E6 | `batch/mapreduce/` |
| 7. Spark | RDD, DataFrame, lazy evaluation, DAG, cache, lineage; so với MapReduce | Làm sạch, compaction, khử trùng lặp, TF-IDF, xu hướng, burst | E6 | `batch/spark/` |
| 8. Spark Streaming | Structured Streaming: bảng ghi thêm, trigger, output mode, cửa sổ, event time, checkpoint | Speed layer: cửa sổ trượt + watermark + z-score | E8 | `streaming/` |
| 9. Lambda | Batch layer + speed layer + serving layer | Toàn bộ kiến trúc; hợp nhất view bằng `batch_watermark` | Sơ đồ, demo | `docs/kien-truc.md` |
| 10. Spark ML | Transformer, Estimator, Pipeline; `HashingTF` | Pipeline `Tokenizer → HashingTF → IDF`; `MinHashLSH` khử trùng lặp. Không đi sâu vào học máy | Mã pipeline | `batch/spark/` |

## Những gì cố ý không làm

Theo góp ý "không nặng kỹ thuật phân tích / ML" và để bám nội dung bài giảng:

- Không làm topic modeling (LDA), phân cụm sự kiện (KMeans), embedding (PhoBERT), phân tích cảm xúc.
- Không dùng Matlab, Radoop (thuộc phần phân tích, không phải trọng tâm).
- Elasticsearch, Flume, Impala, Kibana, Tableau không có chương riêng trong bài giảng nhưng có trong bản đề xuất 1 và
  giảng viên không yêu cầu bỏ, nên giữ lại. Elasticsearch và Flume gắn với lưu trữ (E2, E9). Impala đã thử cài nhưng không
  chạy được với Hive Metastore bản Apache ([chi tiết](thu-cai-impala.md)), nên E7 so Presto với Spark SQL.
