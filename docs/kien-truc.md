# Kiến trúc hệ thống

> Bản nháp, sẽ cập nhật sau khi chốt góp ý của giảng viên.

## Luồng dữ liệu

1. **Thu thập**: `ingestion/news-crawler` đọc RSS (bài mới) và sitemap/trang lưu trữ (bài cũ) của ~10 báo.
   Mỗi bản tin là một dòng JSON (`article_id`, `source`, `title`, `sapo`, `content`, `category_raw`, `tags`,
   `published_at`, `crawled_at`, `version_no`, `is_removed`, ...).
2. **Hàng đợi**: bản tin được đẩy vào Kafka topic `articles`.
3. **Batch layer**: dữ liệu thô lưu trên HDFS theo phân vùng `dt=/hour=`; Spark làm sạch, tách từ, tính xu hướng
   và phát hiện bất thường trên toàn bộ lịch sử.
4. **Speed layer**: Spark Structured Streaming đọc Kafka, đếm từ khóa/thực thể theo cửa sổ thời gian,
   so với mức nền để cảnh báo đột biến gần thời gian thực.
5. **Serving layer**: kết quả batch view và realtime view lưu vào NoSQL; API/dashboard đọc ra.

## Vùng dữ liệu trên HDFS

| Vùng | Đường dẫn | Mô tả |
|---|---|---|
| landing | `/news/landing/articles/dt=YYYY-MM-DD/hour=HH/` | Bản tin thô từ crawler, giữ nguyên |
| clean | `/news/clean/articles/` | Đã khử trùng lặp phiên bản, bỏ `html`, chuẩn hóa thời gian (Parquet) |
| features | `/news/features/` | Từ đã tách, n-gram, thực thể (Parquet) |
| views | `/news/views/` | Kết quả xu hướng và bất thường theo ngày |

## Lựa chọn công nghệ (dự kiến)

| Thành phần | Công nghệ | Ghi chú |
|---|---|---|
| Hàng đợi | Apache Kafka | |
| Lưu trữ thô | HDFS | |
| Xử lý batch | Apache Spark (PySpark) | |
| Xử lý luồng | Spark Structured Streaming | |
| Serving | _chưa chốt_ (Cassandra / MongoDB / Elasticsearch) | |
| Truy vấn ad-hoc | _tùy chọn_ Presto/Trino trên HDFS | |
| Tách từ tiếng Việt | _chưa chốt_ (underthesea / pyvi / VnCoreNLP) | |
