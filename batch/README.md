# Batch layer

Chạy hằng ngày trên master dataset ở HDFS. Chi tiết: mục 7.1 của [đề xuất bản 2](../docs/de-xuat/de-xuat-v2.md).

| Bước | Thư mục / job | Đầu vào → đầu ra | Việc làm |
|---|---|---|---|
| 1 | `spark/01_compact.py` ✅ | landing → archive | Gộp landing đã đóng + archive cũ của mỗi ngày thu thập thành file Parquet zstd ~128 MB (theo E1); kiểm tra schema và số dòng, chuyển file mới vào trước rồi mới xóa file cũ |
| 2 | `spark/02_clean.py` ✅ | archive (+ landing đã đóng) → clean | Bỏ HTML, khử trùng `(article_id, version_no)`, bản mới nhất mỗi bài, NFC, 12 nhóm chuyên mục, Parquet Snappy theo `published_month=` (hoặc `--partition date`, xem E2) |
| 3 | `spark/03_dedup.py` | clean → clean | `MinHashLSH`: gắn `dup_group` cho bài trùng giữa các báo (Jaccard ≥ 0,8, cửa sổ 48 giờ) |
| 4 | `spark/04_tokenize.py` ✅ | clean → features | Tách từ pyvi (pandas UDF), từ dừng, gộp cách viết (TP.HCM → `tp_hcm`); `tokens_ts` (tiêu đề + sapo) và `tokens` (cả bài) |
| 5 | `mapreduce/` và `spark/05_tfidf.py` ✅ | features → features, views | TF-IDF top-20 mỗi bài bằng chuỗi 4 job Hadoop Streaming và bằng Spark (DataFrame chính xác, hoặc `HashingTF` + `IDF`), so sánh ở E6; `term_df`, `term_df_daily` |
| 6 | `spark/06_term_hourly.py` ✅ | features → views | Số bài theo từ khóa × giờ × báo (`term_hourly`) và gộp mọi báo kèm số báo (`term_hourly_all`) |
| 7 | `spark/07_burst.py` | views → views | z-score so với baseline 14 ngày cùng khung giờ |
| 8 | `spark/08_export_cassandra.py` | views → Cassandra | Ghi `term_hourly`, `top_terms`, cập nhật `batch_watermark` |
| 9 | `spark/09_index_es.py` | clean + features → Elasticsearch | Index bài theo tháng `articles-YYYY.MM` |

Không làm topic modeling, phân cụm, sentiment (góp ý của giảng viên).

## Chạy

```bash
export MSYS_NO_PATHCONV=1   # Git Bash trên Windows
SUBMIT="docker compose -f infra/docker-compose.yml exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077"

$SUBMIT /opt/project/batch/spark/01_compact.py                      # mọi ngày thu thập trước hôm nay
$SUBMIT /opt/project/batch/spark/01_compact.py --include-open-day   # gộp cả file đã đóng của hôm nay
$SUBMIT /opt/project/batch/spark/02_clean.py                        # tính lại toàn bộ vùng clean
bash scripts/presto.sh --file /opt/query/hive/02_sync_partitions.sql # báo Hive Metastore phân vùng (tháng) mới
$SUBMIT /opt/project/batch/spark/04_tokenize.py
$SUBMIT /opt/project/batch/spark/05_tfidf.py                        # --mode hashing | --no-cache (E6)
$SUBMIT /opt/project/batch/spark/06_term_hourly.py
```

TF-IDF bằng MapReduce (cần YARN: `docker compose -f infra/docker-compose.yml --profile yarn up -d resourcemanager nodemanager`):

```bash
$SUBMIT /opt/project/batch/mapreduce/export_tokens.py              # features/tokens -> TSV không nén + _N_DOCS
docker compose -f infra/docker-compose.yml --profile yarn exec -T resourcemanager \
    bash /opt/project/batch/mapreduce/run_tfidf_mr.sh               # 4 job streaming, --no-combiner để so sánh
```

Kiểm tra không mất dữ liệu khi gộp / đổi định dạng: `scripts/checks/master_keys.py snapshot` trước,
`... verify` sau (đếm khóa `(article_id, version_no)` của ảnh chụp không còn trong master, phải bằng 0).

`02_clean.py` ghi báo cáo vào `reports/clean_latest.json`: số bản ghi trước/sau khử trùng, số bài, số file,
phân bố theo báo, chuyên mục, tỷ lệ "Khác" theo báo.

Kết quả lần chạy đầu (17/12/2026, 2.992 bản ghi crawl ngược):

| | Vào | Ra |
|---|---|---|
| 01_compact | 7 file landing, 189 MB | 2 file archive, 189 MB (35 s) |
| 02_clean | 2.992 bản ghi JSON gzip có HTML | 2.969 bài, 2 file Parquet, 7,1 MB (31 s) |

Bỏ HTML và chuyển sang Parquet giảm dung lượng ~26 lần.

Chuyển archive sang Parquet zstd (18/12/2026, theo E1):

| | Vào | Ra |
|---|---|---|
| 01_compact | 30 file landing (1.000 MB) + 5 file archive JSON gzip (473 MB), 22.478 bản ghi | 5 file Parquet zstd, 264 MB (158 s) |
| Kiểm tra | 22.478 khóa trong ảnh chụp trước khi gộp | 0 khóa bị mất |

Giảm 5,6 lần, nhiều hơn mức 2,6 lần của E1, vì trước khi ghi đã sắp theo `source`: HTML cùng khung giao
diện nằm cạnh nhau trong một trang Parquet nên zstd loại được phần lặp. "Khác" còn ~4% tổng, chủ yếu là nhãn định dạng
("Nội dung chuyên đề", "Video", "Infographic") không mang chủ đề.

Lần chạy 18/12/2026 (sau sự cố, xem [docs/su-co-2026-12-18.md](../docs/su-co-2026-12-18.md)):

| Bước | Kết quả | Thời gian |
|---|---|---|
| 02_clean | 44.173 bản ghi → 42.125 bài (loại 1.604 bản trùng), 99,5 MB | 144 s |
| 04_tokenize | 13,76 triệu token (TB 327 / bài), từ vựng 133.835, 53,2 MB | 308 s |
| 05_tfidf (Spark, exact) | 839.779 dòng top-20; `term_df` 133.835 từ; shuffle 1,36 GB | 121 s |
| 06_term_hourly | 14.736 từ (≥ 3 bài); 784.887 dòng theo báo, 575.036 dòng gộp; 5,1 MB | 46 s |
