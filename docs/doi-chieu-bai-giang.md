# Đối chiếu bài giảng với project

Mỗi chương của môn học đều phải có một phần trong project **cài đặt** nội dung đó và một **minh chứng** (thực
nghiệm, số đo, ảnh chụp) để đưa vào báo cáo. Mã thực nghiệm E1–E8 theo mục 9 của
[đề xuất bản 2](de-xuat/de-xuat-v2.md).

| Chương | Nội dung chính trong bài giảng | Áp dụng trong project | Minh chứng | Thư mục |
|---|---|---|---|---|
| 1. Tổng quan | 5V; thu thập từ nguồn không đồng nhất; làm sạch chiếm ~80% công sức | Phân tích dữ liệu đầu vào theo 3V + chất lượng; crawler 10 báo, 10 cấu trúc HTML | Báo cáo profiling (mục 3 đề xuất) | `profiling/`, `ingestion/news-crawler/` |
| 2. Hadoop ecosystem | HDFS, MapReduce, YARN, Hive, HBase, Sqoop, Oozie, ZooKeeper | Cụm Hadoop (HDFS + YARN), Hive Metastore cho bảng external | Cấu hình cụm, Web UI NameNode/YARN | `infra/` |
| 3.1. File systems | Trong suốt vị trí, sẵn sàng, nhân bản, ngữ nghĩa *immutable shared files* | Master dataset bất biến, chỉ ghi thêm | E3 | `ingestion/`, `batch/spark/` |
| 3.3. HDFS | Block lớn, metadata trong RAM của NameNode, nhân bản và rack, checksum; định dạng Text / SequenceFile / Avro / Parquet / ORC | Các vùng landing / archive / clean / features / views; compaction chống file nhỏ; chọn Parquet | E1, E2, E3 | `batch/spark/`, `experiments/` |
| 4.1. NoSQL | Key-value, column-family, document, graph; Cassandra, HBase, MongoDB | Chọn column-family (Cassandra) cho serving; mô hình dữ liệu theo truy vấn | Bảng so sánh lựa chọn NoSQL, schema CQL | `serving/cassandra/` |
| 4.2. CAP | Sharding, nhân bản, 2PC, CAP, BASE, nhất quán cuối cùng | Chọn AP cho serving layer; nhất quán cuối cùng giữa batch view và realtime view | E5 | `serving/cassandra/`, `experiments/` |
| 4.3. DynamoDB | Consistent hashing, virtual node, N/R/W quorum, hinted handoff, Merkle tree, vector clock, gossip | Cassandra dùng đúng các kỹ thuật này: RF = 3, chỉnh mức nhất quán, tắt node thử | E5 | `serving/cassandra/`, `experiments/` |
| 4.6. Presto | SQL trên nhiều nguồn qua connector; partition pruning, predicate pushdown | Presto + connector Hive (Parquet/HDFS) và Cassandra; nguồn cho dashboard | E7 | `query/presto/` |
| 5. Kafka | Topic, partition, replication/ISR, retention, consumer group, at-least-once / exactly-once | Topic `raw_articles` (khóa `article_id`), `alerts`; 2 nhóm tiêu thụ độc lập; `acks=all` | E4 | `ingestion/kafka_producer/`, `infra/` |
| 6. MapReduce | Map / shuffle / reduce, combiner, partitioner; **TF-IDF bằng chuỗi job** | TF-IDF và đếm từ khóa bằng MapReduce | E6 | `batch/mapreduce/` |
| 7. Spark | RDD, DataFrame, lazy evaluation, DAG, cache, lineage; so với MapReduce | Làm sạch, compaction, khử trùng lặp, TF-IDF, xu hướng, burst | E6 | `batch/spark/` |
| 8. Spark Streaming | Structured Streaming: bảng ghi thêm, trigger, output mode, cửa sổ, event time, checkpoint | Archiver Kafka → HDFS; speed layer cửa sổ trượt + watermark + z-score | E8 | `streaming/` |
| 9. Lambda | Batch layer + speed layer + serving layer | Toàn bộ kiến trúc; hợp nhất view bằng `batch_watermark` | Sơ đồ, demo | `docs/kien-truc.md` |
| 10. Spark ML | Transformer, Estimator, Pipeline; `HashingTF` | Pipeline `Tokenizer → HashingTF → IDF`; `MinHashLSH` khử trùng lặp. Không đi sâu vào học máy | Mã pipeline | `batch/spark/` |

## Những gì cố ý không làm

Theo góp ý "không nặng kỹ thuật phân tích / ML" và để bám nội dung bài giảng:

- Không làm topic modeling (LDA), phân cụm sự kiện (KMeans), embedding (PhoBERT), phân tích cảm xúc.
- Không dùng Elasticsearch, Impala, Matlab, Radoop (không có trong bài giảng). Nếu đề bài BTL của lớp **bắt buộc**
  công cụ nào trong số này thì thêm lại ở mức tối thiểu.
