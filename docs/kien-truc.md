# Kiến trúc hệ thống

Tóm tắt từ [đề xuất bản 2](de-xuat/de-xuat-v2.md) (mục 5–7). Đối chiếu với bài giảng:
[doi-chieu-bai-giang.md](doi-chieu-bai-giang.md).

```text
 Crawler (10 báo) ──► Kafka: raw_articles ─┬─► Flume (Kafka Source → HDFS Sink) ──► HDFS landing (master dataset)
                                           │                                          │
                                           │                              BATCH LAYER ▼
                                           │                 Spark: compaction, làm sạch, khử trùng lặp
                                           │                 MapReduce + Spark: TF-IDF, đếm từ khóa
                                           │                 Spark: xu hướng, burst z-score
                                           │                                          │ batch view
                                           │  SPEED LAYER                             ▼
                                           └─► Structured Streaming ──► realtime view ──► Cassandra + Elasticsearch
                                               (cửa sổ trượt, z-score) ──► Kafka: alerts      │        (serving)
                                                                                              ▼
                              Presto / Spark SQL: SQL trên Hive (Parquet/HDFS) + Cassandra ──► Dashboard (Kibana, Tableau)
```

## Trọng tâm

Phân tích dữ liệu đầu vào → tổ chức lưu trữ → xử lý. Phân tích chỉ dùng TF-IDF + thống kê (z-score).

## Thành phần

| Tầng | Thành phần | Thư mục |
|---|---|---|
| Thu thập | Crawler | `ingestion/news-crawler/` |
| Hàng đợi | Kafka: `raw_articles`, `alerts` | `ingestion/kafka_producer/`, `infra/` |
| Nạp vào HDFS | Flume | `ingestion/flume/` |
| Lưu trữ thô | HDFS: landing → archive | `batch/spark/` (compaction) |
| Batch | MapReduce, Spark | `batch/` |
| Speed | Spark Structured Streaming | `streaming/` |
| Serving | Cassandra (chuỗi thời gian), Elasticsearch (kho bài viết) | `serving/` |
| Truy vấn | Hive Metastore + Presto, Spark SQL (thay Impala, [lý do](thu-cai-impala.md)) | `query/` |
| Trực quan | Kibana, Tableau | `dashboard/` |
| Phân tích dữ liệu đầu vào | Spark | `profiling/` |
| Thực nghiệm E1–E9 | | `experiments/` |

## Vùng dữ liệu trên HDFS

| Vùng | Đường dẫn | Định dạng | Phân vùng |
|---|---|---|---|
| landing | `/news/landing/articles/` | JSON Lines gzip, có HTML, mọi phiên bản | `dt=`/`hour=` theo giờ thu thập, chỉ ghi thêm |
| archive | `/news/archive/articles/` | Parquet zstd, đã gộp file nhỏ, đủ mọi trường kể cả HTML (E1) | `dt=` |
| clean | `/news/clean/articles/` | Parquet Snappy, bản mới nhất, không HTML | `published_month=`, sắp theo `published_ts` (E2) |
| features | `/news/features/` | Parquet: token, TF-IDF, MinHash | `published_month=` |
| views | `/news/views/` | Parquet: `term_hourly`, `term_df`, `bursts` | theo ngày |
