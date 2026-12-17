# Batch layer

Chạy hằng ngày trên master dataset ở HDFS. Chi tiết: mục 7.1 của [đề xuất bản 2](../docs/de-xuat/de-xuat-v2.md).

| Bước | Thư mục / job | Đầu vào → đầu ra | Việc làm |
|---|---|---|---|
| 1 | `spark/01_compact.py` ✅ | landing → archive | Gộp file đã đóng của mỗi ngày thu thập thành file ~128 MB; ghi thư mục tạm, kiểm tra số dòng rồi mới xóa landing |
| 2 | `spark/02_clean.py` ✅ | archive (+ landing đã đóng) → clean | Bỏ HTML, khử trùng `(article_id, version_no)`, bản mới nhất mỗi bài, NFC, 12 nhóm chuyên mục, Parquet Snappy theo `published_month=` (hoặc `--partition date`, xem E2) |
| 3 | `spark/03_dedup.py` | clean → clean | `MinHashLSH`: gắn `dup_group` cho bài trùng giữa các báo (Jaccard ≥ 0,8, cửa sổ 48 giờ) |
| 4 | `spark/04_tokenize.py` | clean → features | Tách từ tiếng Việt, stopword, n-gram |
| 5 | `mapreduce/tfidf/` và `spark/05_tfidf.py` | features → features | TF-IDF bằng chuỗi job MapReduce và bằng Spark ML (`HashingTF` + `IDF`), để so sánh (E6) |
| 6 | `spark/06_term_hourly.py` | features → views | Số bài, số báo theo từ khóa × giờ × báo |
| 7 | `spark/07_burst.py` | views → views | z-score so với baseline 14 ngày cùng khung giờ |
| 8 | `spark/08_export_cassandra.py` | views → Cassandra | Ghi batch view, cập nhật `batch_watermark` |

Không làm topic modeling, phân cụm, sentiment (góp ý của giảng viên).

## Chạy

```bash
export MSYS_NO_PATHCONV=1   # Git Bash trên Windows
SUBMIT="docker compose -f infra/docker-compose.yml exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077"

$SUBMIT /opt/project/batch/spark/01_compact.py                      # mọi ngày thu thập trước hôm nay
$SUBMIT /opt/project/batch/spark/01_compact.py --include-open-day   # gộp cả file đã đóng của hôm nay
$SUBMIT /opt/project/batch/spark/02_clean.py                        # tính lại toàn bộ vùng clean
```

`02_clean.py` ghi báo cáo vào `reports/clean_latest.json`: số bản ghi trước/sau khử trùng, số bài, số file,
phân bố theo báo, chuyên mục, tỷ lệ "Khác" theo báo.

Kết quả lần chạy đầu (17/12/2026, 2.992 bản ghi crawl ngược):

| | Vào | Ra |
|---|---|---|
| 01_compact | 7 file landing, 189 MB | 2 file archive, 189 MB (35 s) |
| 02_clean | 2.992 bản ghi JSON gzip có HTML | 2.969 bài, 2 file Parquet, 7,1 MB (31 s) |

Bỏ HTML và chuyển sang Parquet giảm dung lượng ~26 lần. "Khác" còn ~4% tổng, chủ yếu là nhãn định dạng
("Nội dung chuyên đề", "Video", "Infographic") không mang chủ đề.
