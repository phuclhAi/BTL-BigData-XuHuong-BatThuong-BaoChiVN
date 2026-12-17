# Batch layer

Các job Spark chạy trên HDFS, đánh số theo thứ tự chạy:

| Job | Đầu vào → đầu ra | Việc làm |
|---|---|---|
| `jobs/01_clean.py` | landing → clean | Lấy phiên bản mới nhất mỗi `article_id`, bỏ `html`, lọc `parse_ok`, ghi Parquet |
| `jobs/02_features.py` | clean → features | Tách từ, n-gram, trích thực thể |
| `jobs/03_trends.py` | features → views | Đếm từ khóa/thực thể/chủ đề theo ngày, theo báo, theo chuyên mục |
| `jobs/04_anomaly.py` | views → views | Phát hiện đột biến so với mức nền (z-score, rolling mean, ...) |
| `jobs/05_export_serving.py` | views → NoSQL | Ghi batch view sang serving layer |
