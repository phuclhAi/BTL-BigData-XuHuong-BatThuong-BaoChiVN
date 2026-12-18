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
| 7 | `spark/07_burst.py` ✅ | views → views | z-score trên tỷ lệ bài so với baseline 14 ngày cùng khung giờ; gộp giờ liên tiếp thành đợt, đợt chung bài thành sự kiện; `bursts`, `burst_articles`, `term_baseline` (cho speed layer) |
| 8 | `spark/08_export_cassandra.py` ✅ | views → Cassandra | Ghi `term_hourly`, `top_terms`, `batch_watermark`, `bursts`, `burst_articles`, `term_baseline` |
| 9 | `spark/09_index_es.py` ✅ | clean + features → Elasticsearch | Index bài theo tháng `articles-YYYY.MM` |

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
$SUBMIT /opt/project/batch/spark/07_burst.py                        # --asof yyyy-MM-dd --baseline-only (E8)
$SUBMIT --packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 \
    /opt/project/batch/spark/08_export_cassandra.py                 # --only term_hourly | bursts | term_baseline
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

## Phát hiện bùng phát (bước 7)

Công thức gốc của đề xuất (z-score trên **số bài** so với cùng giờ của 14 ngày trước, ≥ 5 bài, ≥ 3 báo) chạy trên
dữ liệu thật cho **4.576 đợt** trong 26 ngày, phần lớn là từ chung ("tỉnh", "vụ", "nước", "sở"). Bốn điều chỉnh,
mỗi điều chỉnh có lý do từ dữ liệu:

| Vấn đề trong dữ liệu | Điều chỉnh |
|---|---|
| Mỗi báo crawl ngược tới một mốc khác nhau: tháng 11 có 3–5 báo, từ 01/12 đủ 8 báo. Số bài tuyệt đối tăng theo số báo, so với baseline thấp thì từ nào cũng tăng | z-score trên **tỷ lệ** p = số bài có từ / tổng số bài trong giờ; kỳ vọng = N × mean_p |
| Ngày crawler không chạy (01–13/11, 15/11: dưới 30% trung vị 783 bài/ngày) | Không đưa vào baseline, kể cả như 0 bài; cần ≥ 7 ngày baseline |
| Từ hiếm có std ≈ 0: 1 bài cũng thành z rất lớn | Mẫu số `max(N·std_p, √kỳ vọng, 1)` (sàn Poisson) |
| Từ phổ biến dao động theo giờ nhưng không phải sự kiện | Chỉ xét từ đặc trưng: idf ≥ 2,5 (có trong ≤ ~8% số bài, bảng `term_df` của bước 5) |

Sau đó các giờ bùng phát liên tiếp của một từ (cách ≤ 3 giờ) gộp thành **đợt**; các đợt chung ≥ 50% số bài gộp thành
**sự kiện** (một sự kiện làm nhiều từ cùng bùng phát: "bắt", "khởi_tố", tên người...).

Kết quả (18/12/2026, 42.125 bài, 34/49 ngày có dữ liệu, 92 s): 2.277 giờ ứng viên → 1.055 giờ bùng phát →
**878 đợt → 524 sự kiện** (~20 sự kiện/ngày khi đủ 8 báo). Top theo z:

| Bắt đầu | Từ (gộp thành sự kiện) | Bài / báo | z | Báo đầu tiên | Sự kiện |
|---|---|---|---|---|---|
| 18/12 08:00 | bắt, khởi_tố, hiền, hiếu | 48 / 10 | 13,4 | tuoitre | Khởi tố nhóm diễn viên (Quách Ngọc Tuyên, Hứa Minh Đạt...) |
| 24/11 10:00 | nổ, nguyễn_văn_tuyết, phố, tử_vong | 52 / 5 | 12,9 | vietnamplus | Nổ bình gas phố Nguyễn Văn Tuyết, Hà Nội |
| 10/12 07:00 | triển_lãm, quốc_phòng, khai_mạc | 98 / 8 | 9,2 | vtcnews | Khai mạc Triển lãm Quốc phòng quốc tế |
| 02/12 20:00 | belarus, aleksandr, lukashenko | 25 / 5 | 8,9 | nhandan | Tổng Bí thư thăm Belarus |
| 07/12 17:00 | séc, andrej_babis, czech | 34 / 8 | 8,9 | vietnamplus | Thủ tướng hội đàm Thủ tướng Séc |
| 18/12 07:00 | ung_thư, hoàng, qua_đời, hậu | 42 / 10 | 8,6 | vietnamnet | Diễn viên Hậu Hoàng qua đời |
| 16/12 20:00 | cháy, đại_nam, tử_vong | 10 / 7 | 8,3 | sggp | Cháy khu du lịch Đại Nam |
| 28/11 20:00 | quảng_ngãi, sạt_lở, ngập, lũ | 62 / 6 | 6,8 | sggp | Ngập lụt Quảng Ngãi |

Báo cáo đầy đủ: `reports/burst_latest.json` (top 40 sự kiện, số đợt / sự kiện mỗi ngày).
