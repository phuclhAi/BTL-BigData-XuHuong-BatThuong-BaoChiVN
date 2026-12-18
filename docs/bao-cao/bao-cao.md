# Báo cáo bài tập lớn: Xu hướng và sự kiện bất thường trên báo chí Việt Nam

Môn: Lưu trữ và xử lý dữ liệu lớn. Bản ngày 19/12/2026, tổng hợp từ mã nguồn và kết quả thực nghiệm trong repo.
Mỗi mục dẫn tới thư mục chứa mã chạy lại được và số đo gốc (CSV / JSON).

## 1. Bài toán và phạm vi

Thu thập liên tục bài viết của 10 báo điện tử Việt Nam, lưu trữ và xử lý để trả lời hai câu hỏi:

1. **Xu hướng**: chủ đề, từ khóa nào được đưa tin nhiều theo giờ, ngày, báo, chuyên mục.
2. **Bùng phát**: sự kiện nào đột ngột được nhiều báo cùng đưa tin, phát hiện gần thời gian thực.

Theo góp ý của giảng viên, đề tài tập trung vào **phân tích dữ liệu đầu vào, tổ chức lưu trữ và xử lý**; phần phân
tích chỉ dùng một kỹ thuật gọn (TF-IDF + z-score), không dùng mô hình học máy nặng. Mỗi lựa chọn lưu trữ được kiểm
chứng bằng một thực nghiệm (E1–E9).

## 2. Dữ liệu đầu vào

| Đặc trưng | Số liệu (18/12/2026) | Hệ quả cho thiết kế |
|---|---|---|
| Nguồn | 10 báo; crawler đọc RSS (bài mới) và trang lưu trữ (crawl ngược) | Mỗi báo một bộ phân tích HTML, `parser_version` đi kèm bản ghi |
| Khối lượng | 44.173 bản ghi thô → **42.125 bài** sau khử trùng; bản ghi thô ~190 KB (HTML chiếm 98,2%) | HTML chỉ giữ ở vùng archive; vùng clean bỏ HTML, nhỏ hơn ~26 lần |
| Tốc độ | ~800 bài / ngày khi đủ 8 báo; độ trễ đăng → thu thập (RSS, ổn định) p50 28 phút, p90 158 phút | Watermark speed layer 2 giờ (E8) |
| Đa dạng | HTML bán cấu trúc, 10 giao diện; văn bản tiếng Việt tự do; 12 nhóm chuyên mục chuẩn hóa từ chuyên mục gốc | Tách từ pyvi, chuẩn hóa NFC, ánh xạ chuyên mục |
| Độ tin cậy | Bài bị sửa (nhiều `version_no`), bị gỡ; mỗi báo crawl ngược tới một mốc khác nhau (tháng 11 chỉ 3–5 báo) | Landing chỉ ghi thêm; clean lấy bản mới nhất; baseline bùng phát bỏ ngày thiếu dữ liệu và dùng tỷ lệ thay số tuyệt đối |

Chi tiết: [`profiling/`](../../profiling/), [`batch/reports/clean_latest.json`](../../batch/reports/).

## 3. Kiến trúc Lambda

```text
Crawler ──► Kafka raw_articles ─┬─► Flume ──► HDFS landing (JSON gzip, master dataset, chỉ ghi thêm)
 (10 báo)   (key = article_id)  │                │ 01_compact
                                │                ▼
                                │            archive (Parquet zstd) ─► 02_clean ─► clean (Parquet, theo tháng)
                                │                                                   │ 04 tách từ, 05 TF-IDF (MapReduce | Spark)
                                │                                                   ▼ 06 term_hourly, 07 bùng phát
                                │                                     features / views ─► 08 Cassandra, 09 Elasticsearch
                                │                                                            (batch view)
                                └─► Spark Structured Streaming (speed layer) ─► Cassandra realtime view, topic alerts
                                                                                      │
                         serving: Cassandra (chuỗi thời gian theo khóa) + Elasticsearch (tìm kiếm)
                         truy vấn: Presto, Spark SQL trên Hive Metastore; dashboard Kibana, Tableau
```

| Tầng | Công cụ | Chương |
|---|---|---|
| Thu thập | Kafka (KRaft), Flume | 5 |
| Lưu trữ | HDFS 3 DataNode, hệ số nhân bản 2; Parquet / Avro / ORC | 3 |
| Batch | MapReduce (Hadoop Streaming, YARN), Spark DataFrame / SQL | 6, 7 |
| Speed | Spark Structured Streaming | 8 |
| Serving | Cassandra 3 node (RF 3), Elasticsearch | 4 |
| Truy vấn | Hive Metastore, Presto, Spark SQL (thay Impala, xem mục 9) | 2 |

Toàn bộ chạy bằng Docker Compose trên một máy (16 GB RAM, VM Docker 8 GB): [`infra/docker-compose.yml`](../../infra/docker-compose.yml).

## 4. Thu thập dữ liệu

- Crawler ghi mỗi bài vào **file cục bộ trước, rồi Kafka** (`TeeSink`): Kafka hỏng thì vẫn phát lại được từ file
  (`replay_landing.py`). Đây là bài học từ sự cố 18/12 (mục 13).
- Topic `raw_articles`: khóa = `article_id`, nên mọi phiên bản của một bài vào cùng partition, giữ thứ tự. Producer
  `acks=all`. Giữ 7 ngày: đủ để chạy lại speed layer, hoặc để Flume đọc tiếp sau khi dừng.
- Flume (Kafka Source → HDFS Sink) ghi vào `landing/dt=.../hour=...`, JSON gzip, đóng file theo kích thước / thời gian.
- **E4** (Kafka, cụm 3 broker riêng): xem mục 10.

## 5. Tổ chức lưu trữ trên HDFS

| Vùng | Định dạng | Phân vùng | Vai trò |
|---|---|---|---|
| `landing/` | JSON gzip (Flume) | `dt=`, `hour=` thời gian thu thập | Master dataset, chỉ ghi thêm, mọi phiên bản |
| `archive/` | Parquet zstd, ~128 MB / file | `dt=` | Bản gộp của landing (01_compact), giữ HTML |
| `clean/` | Parquet snappy | `published_month=` | Bản mới nhất mỗi bài, bỏ HTML, chuẩn hóa |
| `features/` | Parquet | `published_month=` | Token, TF-IDF |
| `views/` | Parquet | `published_month=` | `term_hourly`, `term_df`, `bursts`, `term_baseline` |

### E1. Định dạng file ([experiments/e1_file_format](../../experiments/e1_file_format/))

Trên 7.223 bản ghi có HTML (1,72 GB JSON):

- **Parquet zstd nhỏ nhất: 185 MB (nén 9,3×)**, so với 469–473 MB của gzip / deflate. Lý do: Parquet nén theo trang
  ~1 MB chứa nhiều bài cùng báo; cửa sổ của zstd đủ lớn để loại phần khung giao diện lặp lại, cửa sổ 32 KB của gzip
  thì không.
- **Đọc 2 cột nhanh hơn 25 lần** (Parquet zstd 0,36 s so với JSON gzip 9,0 s), vì định dạng cột bỏ qua cột HTML.
  Đọc toàn bộ cột thì lợi thế gần như mất.
- Cột rất lớn (HTML) làm định dạng cột tốn bộ nhớ: phải giảm lô đọc vectorized (4.096 → 256 dòng) và tắt mã hóa
  dictionary của ORC cho cột HTML.

Quyết định: archive dùng Parquet zstd. Khi chuyển archive thật sang định dạng này, 1,47 GB thu về còn 264 MB
(5,6×, tốt hơn E1 vì sắp theo báo trước khi ghi).

### E2. File nhỏ và phân vùng ([experiments/e2_partition_small_files](../../experiments/e2_partition_small_files/))

- Flume đóng file ở ~35 MB dù `rollSize` = 128 MB, vì HDFS Sink tính kích thước **trước nén**.
- Cùng 472 MB chia thành 1.024 file: số đối tượng NameNode tăng 228 lần, đọc chậm 2 lần, ghi chậm 2,4 lần so với
  4 file. Nhưng **1 file gzip 472 MB cũng chậm** (14,7 s so với 6,7 s), vì gzip không chia nhỏ được, chỉ 1 task đọc.
  Compaction nhắm kích thước ≈ block.
- Phân vùng vùng clean: `source_date` cho 107 file 0,17 MB, truy vấn toàn bộ chậm 4,5 lần; `published_month` cho
  đọc đúng 1 file với truy vấn theo ngày / tuần, ghi nhanh nhất. Chọn `published_month`.

### E3. Chịu lỗi HDFS ([experiments/e3_hdfs_fault](../../experiments/e3_hdfs_fault/))

Tắt cứng một DataNode (`docker kill`):

- rf = 1: mất 2/3 (lượt 1) và 3/3 (lượt 2) block của file, đọc lỗi tới khi bật lại node.
- rf = 2, 3: đọc vẫn đúng md5, client tự chuyển sang bản sao khác.
- NameNode đánh dấu node chết sau 149–201 s (lý thuyết 2 × 60 + 10 × 3 = 150 s), chép bù xong 3,7 s sau đó.
- Dữ liệu thật (`/news`, rf = 2) vẫn HEALTHY; crawler và Flume không bị gián đoạn.

## 6. Batch layer ([batch/](../../batch/))

| Bước | Kết quả lần chạy 18/12 | Thời gian |
|---|---|---|
| 01 compaction | 30 file landing + 5 file archive → 5 file Parquet zstd 264 MB, kiểm tra 0 khóa bị mất | 158 s |
| 02 làm sạch | 44.173 bản ghi → 42.125 bài (loại 1.604 bản trùng), 99,5 MB | 144 s |
| 04 tách từ | 13,76 triệu token, từ vựng 133.835 | 308 s |
| 05 TF-IDF (Spark) | 839.779 dòng top-20 mỗi bài, `term_df` | 121 s |
| 06 đếm theo giờ | 14.736 từ (≥ 3 bài); 784.887 dòng theo báo, 575.036 dòng gộp | 46 s |
| 07 bùng phát | 878 đợt → 524 sự kiện; `term_baseline` 103.044 dòng | 92 s |
| 08 xuất Cassandra | `term_hourly` 1.359.923 dòng (366 s, RF 3, LOCAL_QUORUM); bursts, baseline | |
| 09 index Elasticsearch | 42.125 bài, 878 bài / s | |

### E6. TF-IDF: MapReduce và Spark ([experiments/e6_mr_vs_spark](../../experiments/e6_mr_vs_spark/))

Cùng định nghĩa TF-IDF, cùng 42.125 bài:

| Cài đặt | Thời gian | Shuffle |
|---|---|---|
| MapReduce (4 job Hadoop Streaming, YARN), có combiner | 273–285 s | 1,64 GB |
| MapReduce, không combiner | 261–271 s | 1,98 GB |
| Spark DataFrame, chính xác | 89–101 s | 1,3–1,5 GB |
| Spark ML `HashingTF` + `IDF` | 44–46 s | |

- Spark nhanh hơn ~3 lần, chủ yếu vì không ghi kết quả trung gian xuống HDFS giữa các job, không khởi động JVM
  cho từng task, không truyền văn bản qua stdin/stdout.
- Combiner giảm 47% dữ liệu shuffle ở job 1 nhưng không nhanh hơn trên một máy (shuffle qua đĩa cục bộ, combiner
  Python tốn CPU).
- Hai cài đặt cho cùng kết quả: 100% từ top-10 trùng nhau, 99,999% cùng thứ hạng, sai khác điểm lớn nhất 8,3 × 10⁻⁶.

### Phát hiện bùng phát (07_burst)

`z = (x − N·mean_p) / max(N·std_p, √(N·mean_p), 1)`, với x là số bài có từ trong giờ, N là tổng số bài trong giờ,
mean_p / std_p là **tỷ lệ** bài có từ đó cùng giờ trong ngày của 14 ngày trước. Bùng phát khi z ≥ 3, ≥ 5 bài,
≥ 3 báo, từ đặc trưng (idf ≥ 2,5).

Công thức gốc của đề xuất (z trên số bài tuyệt đối) cho 4.576 đợt, phần lớn là từ chung, vì số báo được crawl tăng
dần theo thời gian. Bốn điều chỉnh (tỷ lệ thay số tuyệt đối, bỏ ngày thiếu dữ liệu khỏi baseline, sàn Poisson, lọc
idf) đưa về **878 đợt, gộp thành 524 sự kiện** (các đợt chung ≥ 50% số bài). Đánh giá ở mục 11.

## 7. Serving layer

### Cassandra: thiết kế theo truy vấn ([serving/cassandra](../../serving/cassandra/))

| Bảng | Khóa chính | Truy vấn dashboard |
|---|---|---|
| `term_hourly` | `((term, month), hour, source)` | Chuỗi thời gian một từ trong tháng: đọc **một** partition (≤ 744 giờ × 11 dòng) |
| `top_terms` | `((day), hour, rank)` | Top từ khóa mỗi giờ của một ngày |
| `bursts` | `((day), detected_at, term, layer)` | Bùng phát trong ngày của batch và speed layer |
| `burst_articles` | `((term, day), published_at, article_id)` | Bài của một đợt, báo đưa tin đầu tiên trước |
| `term_baseline` | `((term), hod)` | Baseline cho speed layer |
| `term_hourly_rt`, `trending_rt` | như `term_hourly` / theo ngày | Realtime view, TTL 3 ngày |
| `batch_watermark` | `(view_name)` | Mốc batch view đã phủ tới |

Khóa `(term, month)` thay vì `term` để partition của từ phổ biến không lớn dần mãi.

**Hợp nhất view (Lambda)** ([merge_view.py](../../serving/cassandra/merge_view.py)): giờ trước `batch_watermark` đọc
batch view, từ mốc đó đọc realtime view. Realtime view tự hết hạn sau 3 ngày (TTL), nên lỗi của speed layer không
tồn tại lâu hơn một chu kỳ batch.

### E5. Mức nhất quán và tắt node ([experiments/e5_cassandra_cap](../../experiments/e5_cassandra_cap/))

| Node sống | ONE | QUORUM | ALL |
|---|---|---|---|
| 3/3 | ✅ | ✅ | ✅ |
| 2/3 | ✅ | ✅ | ❌ Unavailable (trả lỗi ngay, không chờ timeout) |
| 1/3 | ✅ | ❌ | ❌ |

Node bị giết được gossip đánh dấu DN sau 18,5–21,6 s; bật lại thì phát lại xong hint trong 44,1 s; 1.000/1.000 khóa
ghi bằng ONE / QUORUM lúc thiếu node đọc lại được ở mức ALL. Thiết kế: speed layer ghi ONE (không dừng khi hỏng
node), batch ghi LOCAL_QUORUM, dashboard đọc ONE.

### E9. Cassandra và Elasticsearch trên cùng dữ liệu ([experiments/e9_nosql](../../experiments/e9_nosql/))

| | Cassandra | Elasticsearch |
|---|---|---|
| Ghi 42.125 bài | 238 bài / s (3 bản sao) | 878 bài / s (1 bản) |
| Dung lượng | 256 MB / bản sao | 250 MB |
| Q1 lấy bài theo mã | 7,4 ms | 3,6 ms |
| Q2 bài của 1 báo trong 1 ngày (khóa phân vùng) | **5,2 ms** | 40,3 ms |
| Q3 tìm bài chứa một từ | quét toàn bảng 5.656 ms | **13,7 ms** |
| Q4 đếm theo báo × ngày | 691 ms | **343 ms** |

Không có một CSDL cho mọi việc (chương 4.1): Cassandra cho chuỗi thời gian tra theo khóa, Elasticsearch cho tìm
kiếm toàn văn và thống kê linh hoạt.

## 8. Speed layer ([streaming/](../../streaming/))

Spark Structured Streaming đọc `raw_articles`; watermark trên `published_at`; khử trùng `article_id` trong watermark;
tách từ cùng hàm với batch; cửa sổ trượt 1 giờ, bước 15 phút; z-score so với baseline nạp từ Cassandra (không đọc
HDFS trong luồng); ghi realtime view, bùng phát vào Cassandra và topic `alerts` (consumer `alert-bot`).

### E8 ([experiments/e8_speed_layer](../../experiments/e8_speed_layer/))

Phát lại 24 giờ (12:00 17/12 → 12:00 18/12, 2.103 bài) nhanh ×100 vào topic riêng. Thời điểm "đến" của mỗi bài =
giờ đăng + độ trễ lấy mẫu từ phân phối thật của crawler. Kết quả được đối chiếu với 94 đợt / 45 sự kiện mà batch
layer tìm ra trong cùng 24 giờ.

| Cấu hình | Bài bị loại | State tối đa | Trễ đường ống p50 | Cảnh báo | Recall đợt / sự kiện | Khớp batch |
|---|---|---|---|---|---|---|
| Watermark 30 phút, trigger 30 s | 22,4% | 11 nghìn dòng | 17,6 s | 104 | 61% / 51% | 56% |
| **Watermark 2 giờ, trigger 30 s** | 1,1% | 21 nghìn dòng | 19,1 s | 176 | **87% / 84%** | 47% |
| Watermark 6 giờ, trigger 30 s | 0,4% | 47 nghìn dòng | 17,7 s | 171 | 86% / 84% | 48% |
| Watermark 2 giờ, trigger 10 s | 10,0% | 17 nghìn dòng | **8,2 s** | 152 | 79% / 73% | 49% |
| Watermark 2 giờ, trigger 120 s | 0,4% | 39 nghìn dòng | 60,0 s | 170 | 88% / 84% | 50% |
| Watermark 2 giờ, trigger 30 s, z ≥ 4 | 1,0% | 22 nghìn dòng | 18,5 s | **128** | 83% / 80% | **62%** |

- **Watermark 2 giờ là điểm gãy.**
  - Từ 30 phút lên 2 giờ: bài bị loại giảm từ 22% xuống 1%, recall tăng 26 điểm.
  - Từ 2 giờ lên 6 giờ: recall không tăng, state gấp 2,2 lần.
  - Bài trễ phần lớn là bài của các báo cập nhật RSS chậm. Bỏ chúng làm đợt bùng phát thiếu nguồn, không đạt điều
    kiện ≥ 3 báo.
  - Watermark nên xấp xỉ p95–p99 độ trễ thu thập.
- **Trigger** đánh đổi giữa độ trễ đường ống và chi phí cố định ~4 s mỗi micro-batch. Trigger 120 s còn làm state
  lớn hơn, vì dồn nhiều cửa sổ chưa đóng.
- **Speed layer bắt lại 84% sự kiện của batch, sau ~1,5 giờ kể từ đầu giờ bùng phát.**
  - Phần lớn độ trễ này do bài đến chậm (RSS) và thời gian tích đủ 5 bài từ 3 báo. Spark chỉ thêm 8–60 s.
  - Batch layer chạy hằng ngày, nên trễ nửa ngày hoặc hơn.
  - Đây là cái giá và lợi ích của speed layer: kém chính xác hơn (chỉ ~50–60% cảnh báo khớp batch, vì cửa sổ trượt
    15 phút vượt ngưỡng sát nút), nhưng tươi hơn nhiều.
  - Cấu hình chọn cho `alerts`: watermark 2 giờ, trigger 30 s, z ≥ 4.
- **Hợp nhất view.**
  - Thử bằng `merge_view.py --watermark` giả lập: các giờ lấy từ realtime view khớp batch, trừ 2 giờ cuối.
  - Ở 2 giờ cuối, realtime view còn thiếu bài đang trễ trên đường thu thập. Lần chạy batch kế tiếp sẽ thay chúng
    bằng số đủ.
- Hạn chế:
  - Phát lại ×100 làm watermark "lỏng" thêm một chu kỳ trigger giả lập (30 s thật = 50 phút giả lập).
  - Máy tự ngủ giữa một lượt đo; lượt đó đã bỏ và chạy lại (mục 13).

## 9. Truy vấn SQL: Presto và Spark SQL

Impala không chạy được với Hive Metastore bản Apache mà Presto dùng (Impala 4.x cần API chỉ có ở metastore của
Cloudera / Hive 4, còn Hive 4 bỏ API mà Presto 0.289 cần); theo phương án dự phòng trong đề xuất, E7 so Presto với
**Spark SQL** ([docs/thu-cai-impala.md](../thu-cai-impala.md)).

### E7 ([experiments/e7_presto_sparksql](../../experiments/e7_presto_sparksql/))

Cùng 8 câu SQL trên cùng bảng Hive (Parquet trên HDFS, qua Hive Metastore 3.1.3). Presto 0.289 có 1 nút, heap 1 GB;
Spark SQL 3.5 có executor 1 GB / 4 lõi. Mỗi truy vấn chạy 1 lần làm nóng và 3 lần đo, lấy trung vị.

| Truy vấn | Presto | Spark SQL |
|---|---|---|
| Q1 / Q2: bài theo báo × ngày, có / không lọc phân vùng | **0,72 / 0,63 s** | 1,18 / 1,28 s |
| Q3: 2 cột nhỏ, cả bảng | **0,67 s** (đọc 0,17 MB) | 0,97 s |
| Q4: cột `content` (toàn văn), cả bảng | 6,22 s (đọc 82 MB) | **4,10 s** |
| Q5: join lớn `tfidf` × `articles`, `count(DISTINCT)` | 3,96 s | **2,71 s** |
| Q6: join `bursts` × `tfidf` | 1,68 s | **1,44 s** |
| Q7: tìm 1 bài theo `article_id` | **0,54 s** | 1,92 s |
| Q8: chuỗi giờ một từ | **0,53 s** | 1,12 s |
| Khởi động phiên | chạy sẵn | 15,6 s |

- **Kết quả giống hệt nhau** trên cả 8 câu (cùng mã băm kết quả). Hai engine dùng chung metadata.
- **Presto nhanh hơn 1,5–3,5 lần ở truy vấn nhỏ và tương tác.** Presto là tiến trình chạy sẵn, thực thi pipeline trong
  bộ nhớ. Spark mất ~1 s mỗi truy vấn để lập job, stage, task.
- **Spark nhanh hơn ~1,5 lần ở truy vấn nặng** (đọc toàn văn, join có shuffle), nhờ 4 lõi executor và trình đọc
  Parquet vector hóa; Presto ở đây chỉ có 1 nút.
  - Vì vậy dùng Presto cho truy vấn tương tác và xuất extract Tableau, dùng Spark cho job batch.
- **Đọc theo cột**: đọc 2 cột nhỏ chỉ tốn 0,17 MB, đọc cột `content` tốn 82 MB, gấp gần 500 lần. Thời gian tăng 9 lần.
  Đây là lý do lưu Parquet (E1).
- **Lọc phân vùng**: Spark mở 1 file thay vì 3 (72 MB thay vì 99,5 MB). Bảng mới có hơn 3 tháng nên thời gian chưa
  khác nhiều; lợi ích tăng theo số tháng.
- **Presto đọc Cassandra so với đọc Hive:**
  - *Có khóa phân vùng* (chuỗi giờ của `bão` tháng 12): Cassandra 0,70 s, chỉ đọc **81 dòng**. Hive 1,03 s, quét
    391 nghìn dòng. Kết quả giống nhau, chứng tỏ batch view trên Cassandra khớp HDFS.
  - *Không có khóa* (đếm cả tháng): Cassandra 4,4 s, quét 1,36 triệu dòng theo token range. Hive 0,41 s.
  - Bảng Cassandra thiết kế cho đúng một kiểu truy vấn theo khóa; phân tích quét rộng nên chạy trên kho batch.
- **Truy vấn liên nguồn**:
  - Một câu SQL nối đợt bùng phát (HDFS) với baseline (Cassandra), chạy trong 1,2 s.
  - Hạn chế: connector Cassandra của Presto 0.289 không đọc được kiểu `date`.

## 10. Kafka

### E4 ([experiments/e4_kafka](../../experiments/e4_kafka/))

Cụm 3 broker riêng (Kafka 3.9 KRaft, RF 3, `min.insync.replicas` 2), chạy trên cùng một máy.

| Thông lượng (MB/s, trung vị 3 lượt) | `acks=0` | `acks=1` | `acks=all` |
|---|---|---|---|
| 1 partition | 63 | 72 | 40 |
| 3 partition | 70 | 66 | 58 |
| 6 partition | 86 | 68 | 47 |

| Tắt cứng broker leader khi đang ghi 40.000 bản ghi | Lỗi gửi | Mất (đã ack) | Trùng |
|---|---|---|---|
| `acks=0` | 2.376 (5,9%) | 0 | 0 |
| `acks=1`, không gửi lại | 3.663 (9,2%) | 0 | 0 |
| `acks=all` + `retries`, có / không idempotence | **0** | 0 | 0 |

- **`acks=all` tốn 12–44% thông lượng** và tăng độ trễ, vì phải chờ 2 bản sao ghi xong. Đổi lại, khi leader chết,
  producer gửi lại tới leader mới và **không mất bản ghi nào**.
- Với `acks` 0 / 1 mà không gửi lại, mọi batch đang gửi tới broker chết đều mất: *at-most-once*.
- Lượng dữ liệu của project (~1–2 bài/s) thấp hơn nhiều so với thông lượng của cấu hình chậm nhất, nên dùng
  `acks=all` không làm nghẽn gì.
- Thêm partition giúp gửi song song: độ trễ p50 giảm từ hàng trăm ms xuống vài chục ms. Lợi ích bão hòa sớm, vì 3
  broker chung một ổ đĩa.
- **Consumer group** (6 partition, 3 consumer):
  - Thêm consumer thì chia lại partition trong 12–231 ms.
  - Giết một consumer (`kill -9`) thì phần partition của nó **đứng 33 s**: 30,5 s chờ hết `session.timeout.ms`,
    rồi 2,9 s chia lại theo giao thức eager.
  - Đọc đủ 60.000 bản ghi, không trùng, vì offset được commit sau mỗi lần `poll`.
  - `alert_consumer.py` cũng commit sau khi gửi cảnh báo: *at-least-once*.

## 11. Đánh giá phát hiện bùng phát ([docs/danh-gia-bung-phat.md](../danh-gia-bung-phat.md))

Gán nhãn thủ công 40 sự kiện có z cao nhất (đọc từ khóa và tiêu đề bài đầu tiên):

| | Precision |
|---|---|
| @10 | **100%** |
| @20 | **95%** |
| @40 | 68% (75% nếu tính cả trường hợp đúng một phần) |

Top đầu là tin nóng và sự kiện đối ngoại: khởi tố nhóm diễn viên (18/12, 48 bài / 10 báo), nổ bình gas phố Nguyễn
Văn Tuyết (24/11), Triển lãm Quốc phòng quốc tế (10/12), Tổng thống Belarus thăm Việt Nam (02/12), cháy khu du lịch
Đại Nam (16/12), ngập lụt Quảng Ngãi (28/11)... Lỗi chủ yếu là sự kiện chỉ có **một** từ hơi chung bùng phát
(`quân`, `dầu`, `tin_tức`); giữ các sự kiện có ≥ 2 từ cùng bùng phát nâng precision@40 lên 80%. Recall chưa đo
được vì thiếu danh sách sự kiện độc lập cho giai đoạn có dữ liệu; E8 đo phần speed layer bắt được so với batch.

## 12. Dashboard

- **Kibana** ([dashboard/kibana](../../dashboard/kibana/)): số bài theo ngày × báo, heatmap chuyên mục × giờ đăng,
  sự kiện bùng phát mạnh nhất, số sự kiện mỗi ngày, tìm bài theo từ (`tokens : bão`). Biểu đồ Vega-Lite truy vấn
  thẳng Elasticsearch (`articles-*`, `bursts`).
  Đã nhập vào Kibana 8.15 qua API (8 đối tượng); các truy vấn Vega được kiểm tra trên dữ liệu thật bằng
  `build_saved_objects.py --test` trước khi nhập.
- **Tableau** ([dashboard/tableau](../../dashboard/tableau/)): Tableau Desktop nối Presto (`hive.news`), hoặc
  Tableau Public đọc 4 file CSV xuất từ Presto: số bài theo ngày × báo × chuyên mục (2.655 dòng), chuyên mục × giờ ×
  thứ (1.831), từ khóa theo ngày (43.992), bùng phát (878).

## 13. Vận hành và sự cố

Hệ thống chạy trên một máy, nên RAM là giới hạn chính. Ba sự cố ngày 18–19/12
([docs/su-co-2026-12-18.md](../su-co-2026-12-18.md)):

1. **12:42**: compaction (executor 2,5 GB) chạy cùng toàn bộ cụm làm VM Docker cạn RAM, Kafka ngừng nhận.
   Crawler đang chạy chế độ chỉ ghi Kafka nên **6.982 bài** bị đánh dấu đã thấy mà không tới HDFS. Khắc phục:
   đưa lại các URL vào hàng đợi (`requeue_lost.py`), khôi phục lease file Flume dở dang. Bài học: crawler luôn ghi
   file cục bộ trước Kafka.
2. **17:14**: Spark ghi Cassandra 3 node ở LOCAL_QUORUM cùng lúc với cụm, lại cạn RAM. Nhờ file cục bộ, 2.046 bản
   ghi trong khoảng Kafka chết được phát lại đủ (0 lỗi).
3. **Tối 18/12, khi chạy E8**: Spark Streaming cùng 3 node Cassandra làm cạn swap.
   - Tạm tắt 1 node Cassandra; speed layer ghi ONE nên vẫn chạy được.
   - Tạm tắt Flume; Kafka giữ dữ liệu, bật lại thì Flume đọc kịp trong vài phút.
   - Máy còn tự ngủ 3,5 giờ giữa một lượt đo. Lượt đó đã bỏ và chạy lại khi máy được giữ thức.

Sau đó mọi việc nặng chạy **tuần tự theo pha** (E7, E8, E9 tắt những dịch vụ không cần; Flume tạm dừng thì Kafka giữ
dữ liệu, bật lại đọc tiếp), và mỗi job Spark đặt executor 1 GB khi chạy cùng Cassandra.

## 14. Kết luận

Hệ thống chạy trọn kiến trúc Lambda trên một máy 16 GB:
- crawler 10 báo → Kafka → Flume → HDFS;
- batch layer Spark / MapReduce → Cassandra, Elasticsearch;
- speed layer Spark Structured Streaming → Cassandra, topic `alerts`;
- truy vấn qua Presto và Spark SQL, dashboard Kibana và Tableau.

Dữ liệu là 42.125 bài, khoảng 1,5 GB HTML thô, đủ để mọi thành phần chạy trên dữ liệu thật và để thấy rõ các đánh đổi.

Mỗi lựa chọn lưu trữ và xử lý đều có số đo đi kèm:

| Lựa chọn | Lý do (thực nghiệm) |
|---|---|
| Archive Parquet zstd | Nhỏ hơn JSON gzip 2,5 lần; đọc 2 cột nhanh hơn 25 lần (E1) |
| Compaction về ~1 block, phân vùng `published_month` | File nhỏ làm NameNode phình 228 lần và đọc chậm 2 lần (E2) |
| HDFS rf = 2 | Mất 1 DataNode vẫn đọc đúng; rf = 1 thì mất block (E3) |
| Kafka `acks=all` + gửi lại; crawler ghi file trước Kafka | Leader chết: 0 bản ghi mất; `acks` 0 / 1 mất 6–9% (E4) |
| Speed layer ghi Cassandra ONE, batch LOCAL_QUORUM | ONE vẫn chạy khi còn 1/3 node (E5) |
| Batch bằng Spark | Nhanh hơn MapReduce ~3 lần, kết quả trùng khớp (E6) |
| Presto cho truy vấn tương tác, Spark SQL cho job nặng | Presto nhanh hơn 1,5–3,5 lần ở truy vấn nhỏ, Spark nhanh hơn 1,5 lần ở join lớn (E7) |
| Watermark 2 giờ, trigger 30 s, z ≥ 4 | Bắt 80–84% sự kiện của batch sau ~1,5 giờ; state nhỏ hơn 2,2 lần so với 6 giờ (E8) |
| Cassandra cho chuỗi thời gian, Elasticsearch cho tìm kiếm | Mỗi CSDL nhanh hơn 8–400 lần ở đúng kiểu truy vấn của nó (E9) |

Phát hiện bùng phát đơn giản (z-score trên tỷ lệ, TF-IDF) đạt precision@20 = 95%. Phần khó nhất không nằm ở thuật
toán, mà ở **chất lượng dữ liệu đầu vào**: số báo được crawl thay đổi theo thời gian, nên phải dùng tỷ lệ và bỏ những
ngày thiếu dữ liệu khỏi baseline.

**Hạn chế.**
- Mọi thứ chạy trên một máy, nên số đo hiệu năng tuyệt đối thấp hơn cụm thật. Kafka chính và Elasticsearch chỉ có 1 node.
- Dữ liệu mới khoảng 3 tháng, và tháng 11 thiếu báo, nên recall của phát hiện bùng phát chưa đo được độc lập.
- Speed layer mới được đo bằng phát lại; chưa chạy liên tục nhiều ngày.

**Hướng phát triển.**
- Chạy batch định kỳ (cron / Airflow) để `batch_watermark` tự tiến.
- Bật speed layer liên tục với topic `raw_articles`.
- Dùng Trino thay Presto 0.289 (connector Cassandra mới hơn).
- Thêm node thật cho Kafka và Elasticsearch.
