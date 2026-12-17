# Batch layer

Chạy hằng ngày trên master dataset ở HDFS. Chi tiết: mục 7.1 của [đề xuất bản 2](../docs/de-xuat/de-xuat-v2.md).

| Bước | Thư mục / job | Đầu vào → đầu ra | Việc làm |
|---|---|---|---|
| 1 | `spark/01_compact.py` | landing → archive | Gộp file nhỏ của ngày đã đóng thành file ≥ 128 MB |
| 2 | `spark/02_clean.py` | archive → clean | Bản mới nhất mỗi `article_id`, bỏ HTML, lọc `parse_ok`, chuẩn hóa chuyên mục, Parquet theo `published_date=` |
| 3 | `spark/03_dedup.py` | clean → clean | `MinHashLSH`: gắn `dup_group` cho bài trùng giữa các báo (Jaccard ≥ 0,8, cửa sổ 48 giờ) |
| 4 | `spark/04_tokenize.py` | clean → features | Tách từ tiếng Việt, stopword, n-gram |
| 5 | `mapreduce/tfidf/` và `spark/05_tfidf.py` | features → features | TF-IDF bằng chuỗi job MapReduce và bằng Spark ML (`HashingTF` + `IDF`), để so sánh (E6) |
| 6 | `spark/06_term_hourly.py` | features → views | Số bài, số báo theo từ khóa × giờ × báo |
| 7 | `spark/07_burst.py` | views → views | z-score so với baseline 14 ngày cùng khung giờ |
| 8 | `spark/08_export_cassandra.py` | views → Cassandra | Ghi batch view, cập nhật `batch_watermark` |

Không làm topic modeling, phân cụm, sentiment (góp ý của giảng viên).
