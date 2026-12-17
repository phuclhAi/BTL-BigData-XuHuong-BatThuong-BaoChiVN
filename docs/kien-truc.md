# Kiến trúc hệ thống

Theo bản đề xuất ([de-xuat/de-xuat.md](de-xuat/de-xuat.md), mục 5), đã điều chỉnh theo góp ý của giảng viên
([de-xuat/gop-y-giang-vien.md](de-xuat/gop-y-giang-vien.md)).

![Kiến trúc Lambda](de-xuat/kien-truc-lambda.png)

## Trọng tâm (sau góp ý)

- **Tổ chức lưu trữ và xử lý** là phần chính: master dataset bất biến trên HDFS, định dạng và cách phân vùng,
  batch view / realtime view, hợp nhất ở Elasticsearch.
- Phân tích chỉ dùng **một** phương pháp biểu diễn văn bản (TF-IDF / đếm n-gram), giải thích được nó tác động
  thế nào đến cách tổ chức lưu trữ.
- Không ưu tiên: LDA/topic modeling, PhoBERT/embedding, sentiment (crawler cũng không lấy bình luận).

## Thành phần và thư mục

| Tầng | Thành phần | Thư mục |
|---|---|---|
| Thu thập | Crawler (httpx, selectolax, trafilatura) | `ingestion/news-crawler/` |
| Thu thập | Kafka: topic `raw_articles`, `alerts` | `ingestion/kafka_producer/`, `infra/` |
| Thu thập | Flume: Kafka Source → HDFS Sink | `ingestion/flume/` |
| Batch layer | HDFS: master dataset bất biến | `infra/` |
| Batch layer | MapReduce: đếm từ, n-gram, document frequency | `batch/mapreduce/` |
| Batch layer | Spark batch: làm sạch, khử trùng lặp, TF-IDF, xu hướng, burst | `batch/spark/` |
| Speed layer | Spark Structured Streaming: burst z-score theo cửa sổ trượt | `streaming/` |
| Serving layer | Elasticsearch: batch view + realtime view, tìm kiếm toàn văn | `serving/elasticsearch/` |
| Truy vấn | Hive, Impala, Spark SQL trên Parquet | `query/` |
| Phân tích | Matlab (mùa vụ, tương quan), Radoop | `analysis/` |
| Trực quan | Kibana (thời gian thực), Tableau (lịch sử) | `dashboard/` |
| Phản hồi | Topic `alerts` + bot Telegram | `alerting/` |

## Vùng dữ liệu trên HDFS

| Vùng | Đường dẫn | Định dạng | Phân vùng |
|---|---|---|---|
| landing | `/news/landing/articles/` | JSON Lines gzip, có HTML, mọi phiên bản | `dt=`, `hour=` theo **giờ thu thập** (chỉ ghi thêm) |
| clean | `/news/clean/articles/` | Parquet, bản mới nhất mỗi bài, không HTML | `published_date=` |
| features | `/news/features/` | Parquet: token, n-gram, TF-IDF, chữ ký MinHash | `published_date=` |
| views | `/news/views/` | Parquet: `term_counts_hourly`, `term_df`, `bursts` | theo ngày |

Landing chia theo giờ thu thập vì dữ liệu đến theo thời gian thực và không bao giờ sửa (đúng tinh thần master
dataset của Lambda). Các vùng sau chia theo ngày đăng, vì mọi phân tích xu hướng và bùng phát đều lọc theo
thời gian đăng bài.
