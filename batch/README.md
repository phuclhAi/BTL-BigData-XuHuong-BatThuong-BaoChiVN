# Batch layer

Chạy trên master dataset ở HDFS, tạo batch view.

| Thư mục | Ngôn ngữ | Việc làm |
|---|---|---|
| `mapreduce/` | Java | Đếm từ, n-gram, document frequency theo ngày × chuyên mục × báo |
| `spark/` | PySpark | Làm sạch, khử trùng lặp, tách từ, TF-IDF, xu hướng, burst (z-score, Kleinberg), ghi batch view |

Thứ tự job Spark dự kiến:

| Job | Đầu vào → đầu ra | Việc làm |
|---|---|---|
| `spark/01_clean.py` | landing → clean | Lấy phiên bản mới nhất mỗi `article_id`, bỏ `html`, lọc `parse_ok`, chuẩn hóa chuyên mục, ghi Parquet phân vùng theo ngày đăng |
| `spark/02_dedup.py` | clean → clean | Khử trùng lặp giữa các báo bằng MinHash LSH |
| `spark/03_features.py` | clean → features | Tách từ tiếng Việt, stopword, n-gram, TF-IDF |
| `spark/04_trends.py` | features → views | Chuỗi thời gian từ khóa/chuyên mục theo ngày và giờ, trung bình trượt 7 ngày |
| `spark/05_burst.py` | views → views | Burst z-score so với baseline 14 ngày; Kleinberg để xác định đầu/cuối đợt bùng phát |
| `spark/06_export_es.py` | views → Elasticsearch | Ghi batch view sang serving layer |

Topic modeling (LDA) **không ưu tiên** theo góp ý của giảng viên (xem `docs/de-xuat/gop-y-giang-vien.md`).
