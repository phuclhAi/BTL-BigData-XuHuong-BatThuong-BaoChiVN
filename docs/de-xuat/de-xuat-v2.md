# Đề xuất BTL Big Data (bản sửa 2): Xu hướng và sự kiện bất thường trên báo chí Việt Nam

> Bản sửa theo góp ý của giảng viên ngày 19/10/2026: tập trung vào **phân tích dữ liệu đầu vào, xử lý và tổ chức
> lưu trữ**; phần phân tích chỉ dùng một phương pháp (TF-IDF) và nêu rõ tác động của nó tới cách lưu trữ.
> Danh sách thay đổi so với bản 1 ở [mục 12](#12-thay-đổi-so-với-bản-1).

## 1. Tên đề tài và mục tiêu

**Tên đề tài:** Lưu trữ và xử lý dữ liệu báo điện tử Việt Nam theo kiến trúc Lambda để theo dõi xu hướng và phát hiện
sự kiện bất thường (Vietnamese News Trend Analysis and Event Burst Detection).

**Bài toán.** Các báo điện tử Việt Nam đăng vài nghìn bài mỗi ngày, liên tục, mỗi báo một cấu trúc trang khác nhau.
Hệ thống thu thập toàn bộ dòng bài này, lưu trữ lâu dài và trả lời hai câu hỏi:

1. **Xu hướng:** từ khóa, chuyên mục nào đang tăng hay giảm theo ngày, tuần, theo từng báo.
2. **Sự kiện bất thường:** từ khóa nào đột ngột xuất hiện nhiều hơn hẳn mức bình thường, trên nhiều báo cùng lúc
   (ví dụ bão, sự cố, biến động giá vàng), và báo nào đưa tin đầu tiên.

**Mục tiêu của bài tập lớn** (theo thứ tự ưu tiên):

1. Phân tích đặc trưng dữ liệu đầu vào (khối lượng, tốc độ, độ đa dạng, chất lượng) bằng số liệu đo thực tế, và
   dùng kết quả đó để quyết định cách lưu trữ.
2. Thiết kế và cài đặt tổ chức lưu trữ nhiều tầng: Kafka, HDFS (master dataset bất biến), NoSQL (serving layer),
   có thực nghiệm so sánh các lựa chọn (định dạng file, phân vùng, nhân bản, mức nhất quán).
3. Xử lý theo kiến trúc Lambda: batch layer (MapReduce, Spark) và speed layer (Spark Structured Streaming),
   hợp nhất kết quả ở serving layer.
4. Phân tích gọn bằng thống kê trên TF-IDF: chuỗi thời gian từ khóa và phát hiện bùng phát bằng z-score.

## 2. Nguồn dữ liệu

Crawler của nhóm (đã chạy từ tháng 11/2026) thu thập từ RSS (bài mới) và sitemap / trang lưu trữ theo ngày
(bài cũ), tuân theo robots.txt, tối đa 1 request/giây mỗi báo, chỉ dùng cho học tập. Không thu thập bình luận.

| Báo | Bài mới | Bài cũ (crawl ngược) | Trạng thái |
|---|---|---|---|
| VnExpress | RSS | Trang lưu trữ theo ngày của 9 chuyên mục | Đang chạy |
| Tuổi Trẻ | RSS | Sitemap 5 ngày | Đang chạy |
| Thanh Niên | RSS | Sitemap 5 ngày | Đang chạy |
| VietnamNet | Google News sitemap | Sitemap tháng | Đang chạy |
| Nhân Dân | RSS | Sitemap tháng | Đang chạy |
| VietnamPlus (TTXVN) | RSS | Sitemap tháng | Đang chạy |
| Tiền Phong | RSS | Sitemap tháng | Đang chạy |
| VTC News | RSS | Sitemap theo ngày | Đang chạy |
| Sài Gòn Giải Phóng | RSS | Sitemap tháng | Đang chạy |
| VOV | RSS (Crawl-delay 20 giây) | Chưa hỗ trợ | Đang chạy |
| Dân trí, Lao Động | RSS | | Tạm tắt: bị chặn IP / trang chống bot |

Dữ liệu lịch sử: crawl ngược tối thiểu 6 tháng (từ 08/5/2026). Nếu sitemap cho phép, kéo dài tới 2 năm để tăng
khối lượng cho batch layer.

## 3. Phân tích dữ liệu đầu vào

Đây là bước đầu tiên và quyết định cách lưu trữ ở mục 6. Các số liệu sẽ được đo bằng job Spark `profiling/` trên
dữ liệu thật, cộng với thống kê ngày có sẵn của crawler.

### 3.1. Bản ghi đầu vào

Mỗi lần tải một bài, crawler sinh một bản ghi JSON (một dòng), gồm:

| Nhóm | Trường | Ghi chú |
|---|---|---|
| Định danh | `article_id`, `url`, `source` | `article_id` = SHA-1 của `báo:mã số bài`, không đổi khi báo sửa tiêu đề |
| Nội dung | `title`, `sapo`, `content`, `author`, `category_raw`, `tags` | Có thể thiếu `author`, `tags`, `sapo` |
| Thời gian | `published_at`, `crawled_at` | Chuẩn hóa về +07:00 |
| Phiên bản | `crawl_kind`, `version_no`, `content_hash`, `is_removed` | Bài được tải lại sau 1, 6, 24 giờ; sửa thì tăng `version_no`, gỡ thì `is_removed` |
| Chất lượng trích xuất | `parse_ok`, `extract_method`, `word_count`, `is_short`, `media_type`, `parser_version` | |
| Thô | `html` | HTML gốc, chiếm phần lớn dung lượng |

### 3.2. Các đặc trưng cần đo

| Khía cạnh | Chỉ số đo | Câu hỏi cần trả lời |
|---|---|---|
| Volume | Số bài/ngày theo báo; byte/bản ghi; tỷ lệ dung lượng của `html` so với phần chữ | Tổng dung lượng 6 tháng, 2 năm? Phần nào cần giữ trên HDFS, phần nào đưa vào serving? |
| Velocity | Số bài theo giờ trong ngày (đỉnh/đáy); độ trễ `crawled_at − published_at` | Speed layer cần chịu tải bao nhiêu bản ghi/phút lúc cao điểm? Chờ bài trễ bao lâu (watermark)? |
| Variety | Số cấu trúc HTML (10 parser); phân bố `extract_method`, `media_type`; số giá trị `category_raw` khác nhau mỗi báo | Cần bảng ánh xạ chuyên mục thế nào? Bài ảnh/video có đưa vào phân tích chữ không? |
| Chất lượng | Tỷ lệ thiếu `author`, `tags`, `sapo`; tỷ lệ `parse_ok = false`, `is_short`; `published_at` bất thường | Lọc gì ở bước làm sạch? |
| Thay đổi | Tỷ lệ bài có `version_no > 1`; tỷ lệ `is_removed`; thời điểm sửa sau khi đăng | Có cần giữ mọi phiên bản không? View lấy bản nào? |
| Trùng lặp | Trong cùng báo: số lần một bài xuất hiện ở nhiều feed. Giữa các báo: số cặp bài gần giống nhau (Jaccard ≥ 0,8) | Khử trùng ở đâu, bằng khóa gì? |

### 3.3. Thách thức đã thấy và cách xử lý

- **Không đồng nhất:** mỗi báo một cấu trúc HTML, cách đặt tên chuyên mục và định dạng thời gian. Crawler dùng
  parser riêng từng báo, dự phòng bằng trafilatura; bước làm sạch ánh xạ chuyên mục về 12 nhóm chung.
- **Trùng lặp, hai loại khác nhau:**
  - (a) *Trong cùng một báo*, một bài nằm ở nhiều feed RSS (trang chủ và chuyên mục). Khử ngay khi thu thập bằng
    `article_id` lấy từ mã số bài.
  - (b) *Giữa các báo khác nhau*, cùng một tin (thường từ TTXVN) được đăng lại gần như nguyên văn. Khử ở batch
    layer bằng MinHash LSH trên nội dung. Nhóm bài trùng này cũng cho biết báo nào đăng trước.
- **Dữ liệu thay đổi:** bài bị sửa hoặc gỡ sau khi đăng. Lưu mọi phiên bản (chỉ ghi thêm), view lấy bản mới nhất.
- **Thiếu dữ liệu:** cho phép null; bài dưới 50 từ (`is_short`) không đưa vào phân tích từ khóa.
- **Bị chặn khi crawl:** Dân trí đã chặn IP sau lần tải dồn đầu tiên. Crawler giới hạn tốc độ, khởi động nhẹ
  với báo mới thêm, tuân theo Crawl-delay.
- **Tiếng Việt:** cần tách từ ("thành phố" là một từ), chuẩn hóa Unicode tổ hợp / dựng sẵn, loại stopword
  (kể cả từ đặc thù báo chí như "cho biết", "theo").

## 4. Ước lượng khối lượng và đặc trưng 3V

Ước lượng ban đầu, sẽ thay bằng số đo ở mục 3. Giả định ~3.000 bài/ngày cho 10 báo đang chạy, ~35 KB/bản ghi
sau nén gzip (gồm HTML), thêm ~20% bản ghi phiên bản sửa.

| Thành phần | Số bản ghi | Dung lượng |
|---|---|---|
| Dữ liệu mới mỗi ngày (landing, gzip) | ~3.600 | ~125 MB/ngày |
| Dữ liệu mới trong 3 tháng thực hiện | ~330.000 | ~11 GB |
| Crawl ngược 6 tháng (tối thiểu) / 2 năm (mục tiêu), không có bản sửa | ~540.000 / ~2,2 triệu | ~19 GB / ~77 GB |
| Vùng clean + features (Parquet, không HTML) | | ~10–15% của landing |
| Trên HDFS với hệ số nhân bản 2 | | ×2 |

- **Volume:** từ ~0,9 đến ~2,5 triệu bài, khoảng 30–90 GB dữ liệu thô (60–180 GB trên HDFS khi nhân bản 2).
- **Velocity:** dữ liệu đến liên tục cả ngày, cao điểm buổi sáng. Khi demo có chế độ phát lại dữ liệu lịch sử
  vào Kafka với tốc độ ×100 để mô phỏng một đợt bùng phát.
- **Variety:** HTML bán cấu trúc với 10 cấu trúc khác nhau, văn bản tự do tiếng Việt, metadata có cấu trúc.

## 5. Kiến trúc hệ thống

Kiến trúc Lambda (bài giảng chương 9). Mỗi thành phần ứng với một chương của môn học.

```text
 Crawler (10 báo) ──► Kafka: raw_articles ─┬─► [archiver] Structured Streaming ──► HDFS landing (master dataset)
                                           │                                          │
                                           │                              BATCH LAYER ▼
                                           │                 Spark: làm sạch, compaction, khử trùng lặp
                                           │                 MapReduce + Spark: TF-IDF, đếm từ khóa
                                           │                 Spark: xu hướng, burst z-score
                                           │                                          │ batch view
                                           │  SPEED LAYER                             ▼
                                           └─► Structured Streaming ──► realtime view ──► Cassandra (serving)
                                               (cửa sổ trượt, z-score) ──► Kafka: alerts      │
                                                                                              ▼
                                                     Presto: SQL trên Hive (Parquet/HDFS) + Cassandra ──► Dashboard
```

| Tầng | Thành phần | Vai trò | Chương |
|---|---|---|---|
| Thu thập | Crawler (httpx, selectolax, trafilatura) | Lấy bài mới qua RSS, bài cũ qua sitemap | 1 |
| Hàng đợi | Kafka | Tách crawler khỏi xử lý; một luồng dữ liệu, nhiều nhóm tiêu thụ | 5 |
| Lưu trữ thô | HDFS | Master dataset bất biến, chỉ ghi thêm | 3.1, 3.3 |
| Batch | MapReduce | TF-IDF và đếm từ khóa theo ngày × báo × chuyên mục | 6 |
| Batch | Spark (DataFrame, Spark SQL) | Làm sạch, compaction, khử trùng lặp, xu hướng, burst | 7 |
| Speed | Spark Structured Streaming | Đếm theo cửa sổ trượt, cảnh báo bùng phát gần thời gian thực | 8 |
| Serving | Cassandra (NoSQL column-family) | Lưu batch view và realtime view, đọc nhanh theo khóa | 4.1, 4.2, 4.3 |
| Truy vấn | Presto + Hive Metastore | SQL trên Parquet ở HDFS và trên Cassandra, nguồn cho dashboard | 2, 4.6 |
| Phân tích | Spark ML: `HashingTF`, `IDF`, `MinHashLSH` | Biểu diễn TF-IDF, khử trùng lặp gần đúng | 10 |
| Trực quan | Superset (hoặc Tableau) qua Presto | Dashboard xu hướng và bùng phát | 1 |

## 6. Tổ chức lưu trữ

Phần trọng tâm của đề tài. Mỗi quyết định dưới đây xuất phát từ đặc trưng dữ liệu (mục 3) hoặc từ cách phân tích
truy cập dữ liệu (mục 8), và được kiểm chứng bằng thực nghiệm ở mục 9.

### 6.1. Kafka

| Topic | Partition | Khóa | Replication | Retention | Nhóm tiêu thụ |
|---|---|---|---|---|---|
| `raw_articles` | 6 | `article_id` | 3, `min.insync.replicas=2`, `acks=all` | 7 ngày | `hdfs-archiver`, `speed-layer` |
| `alerts` | 1 | từ khóa | 3 | 30 ngày | `alert-bot`, dashboard |

- Khóa là `article_id`, nên mọi phiên bản của một bài nằm cùng một partition và giữ đúng thứ tự (Kafka chỉ đảm bảo
  thứ tự trong một partition).
- Hai nhóm tiêu thụ đọc độc lập cùng một luồng: ghi xuống HDFS và tính realtime view. Thêm nhóm mới không ảnh
  hưởng nhóm cũ.
- Retention 7 ngày cho phép chạy lại speed layer từ đầu khi sửa code.
- Ngữ nghĩa giao nhận: Kafka giao **ít nhất một lần** (at-least-once). Bản ghi trùng được loại ở hạ nguồn bằng cặp
  (`article_id`, `version_no`). Luồng ghi xuống HDFS dùng checkpoint của Structured Streaming để đạt exactly-once.
- HTML ~100–300 KB/bài: bật nén `compression.type=lz4` ở producer, vẫn dưới giới hạn 1 MB mỗi message.

### 6.2. HDFS: các vùng dữ liệu

| Vùng | Đường dẫn | Định dạng | Phân vùng | Nội dung |
|---|---|---|---|---|
| landing | `/news/landing/articles/` | JSON Lines gzip | `dt=`/`hour=` theo **giờ thu thập** | Bản ghi thô, có HTML, mọi phiên bản, chỉ ghi thêm |
| archive | `/news/archive/articles/` | JSON Lines gzip, đã gộp | `dt=` | Landing của các ngày đã đóng, gộp thành file lớn |
| clean | `/news/clean/articles/` | Parquet (Snappy) | `published_date=` | Bản mới nhất mỗi bài, bỏ HTML, chuẩn hóa chuyên mục, đánh dấu trùng |
| features | `/news/features/` | Parquet | `published_date=` | Token, TF-IDF, chữ ký MinHash |
| views | `/news/views/` | Parquet | theo ngày | `term_hourly`, `term_df`, `bursts` |

Lý do thiết kế:

- **Landing chia theo giờ thu thập, chỉ ghi thêm.** Dữ liệu đến theo thời gian thực và không bao giờ sửa: đúng mô
  hình *write once, read many* của HDFS và tính bất biến của master dataset. Khi phát hiện lỗi xử lý, luôn tính lại
  được từ landing.
- **Vấn đề file nhỏ.** Mỗi giờ mỗi máy chỉ sinh một file vài MB, nhỏ hơn nhiều so với block 128 MB. Hàng nghìn file
  nhỏ làm NameNode tốn bộ nhớ metadata (toàn bộ metadata nằm trong RAM) và làm Spark sinh quá nhiều task. Job
  **compaction** hằng ngày gộp các file của ngày đã đóng thành file ≥ 128 MB.
- **Vùng clean chia theo ngày đăng, định dạng Parquet.** Mọi phép phân tích lọc theo thời gian đăng và chỉ đọc vài
  cột (`title`, `content`, `source`, `category`), nên lưu theo cột với phân vùng theo ngày để bỏ qua phân vùng và
  cột không cần đọc.
- **Tách HTML khỏi các vùng sau.** HTML chiếm phần lớn dung lượng nhưng chỉ cần khi trích xuất lại. Nó chỉ nằm ở
  landing/archive.
- **Nhân bản:** hệ số 2 trên cụm 3 node (đủ chịu được mất 1 DataNode, tiết kiệm đĩa so với mặc định 3).

### 6.3. Serving layer: Cassandra

**Vì sao chọn NoSQL column-family (Cassandra):** dữ liệu phục vụ dashboard là chuỗi thời gian theo khóa (từ khóa,
giờ), ghi liên tục từ speed layer và đọc theo khóa. Cassandra phân tán theo **consistent hashing với virtual node**,
nhân bản N bản và cho chỉnh mức nhất quán R/W theo **quorum**, sửa lệch bằng **hinted handoff** và **Merkle tree**,
đúng các kỹ thuật của Dynamo (chương 4.3). Theo CAP (chương 4.2), hệ thống chọn **AP**: số liệu xu hướng chậm vài
giây vẫn chấp nhận được, nhưng speed layer không được dừng ghi khi một node hỏng.

Mô hình dữ liệu thiết kế theo truy vấn (query-first):

| Bảng | Khóa chính | Truy vấn phục vụ |
|---|---|---|
| `term_hourly` | `((term, month), hour, source)` | Chuỗi thời gian của một từ khóa trong tháng: đọc **một** partition |
| `top_terms` | `((day), hour, rank)` | Top từ khóa mỗi giờ cho dashboard |
| `bursts` | `((day), detected_at, term)` | Danh sách bùng phát trong ngày |
| `burst_articles` | `((term, day), published_at, article_id)` | Bài liên quan tới một đợt bùng phát, báo đăng đầu tiên |
| `batch_watermark` | `(view_name)` | Mốc thời gian batch view đã phủ tới, để hợp nhất với realtime view |

- Keyspace `news`, replication factor 3 trên 3 node. Speed layer ghi với `CONSISTENCY ONE` (luôn ghi được);
  dashboard đọc với `ONE` hoặc `QUORUM` (so sánh ở thực nghiệm E5).
- **Hợp nhất view:** batch view phủ đến mốc `batch_watermark`; realtime view chỉ giữ phần sau mốc đó và được xóa
  (TTL) khi batch view mới hoàn thành.

### 6.4. Truy vấn SQL: Presto + Hive Metastore

Các vùng Parquet trên HDFS được khai báo thành bảng external trong Hive Metastore. Presto (chương 4.6) dùng
connector Hive và connector Cassandra để truy vấn cả hai nơi bằng một câu SQL, tận dụng *partition pruning* và
*predicate pushdown*. Dashboard kết nối Presto qua JDBC.

## 7. Xử lý dữ liệu

### 7.1. Batch layer (chạy hằng ngày)

| Bước | Công cụ | Đầu vào → đầu ra | Việc làm |
|---|---|---|---|
| 1. Compaction | Spark | landing → archive | Gộp file nhỏ của các ngày đã đóng |
| 2. Làm sạch | Spark DataFrame | archive → clean | Lấy phiên bản mới nhất mỗi `article_id`, loại `parse_ok = false`, chuẩn hóa chuyên mục và Unicode |
| 3. Khử trùng lặp giữa các báo | Spark ML `MinHashLSH` | clean → clean | Gắn `dup_group` cho các bài có Jaccard ≥ 0,8 trong cửa sổ 48 giờ |
| 4. Tách từ | Spark (UDF underthesea / pyvi) | clean → features | Token, loại stopword, n-gram |
| 5. TF-IDF | **MapReduce** (chuỗi 3–4 job như bài giảng) và Spark ML `HashingTF` + `IDF` | features → features | Cài cả hai để so sánh (E6) |
| 6. Đếm theo giờ | Spark SQL | features → views | `term_hourly`: số bài, số báo theo từ khóa × giờ × báo |
| 7. Phát hiện bùng phát | Spark SQL | views → views | z-score so với baseline 14 ngày (mục 8) |
| 8. Xuất view | Spark Cassandra Connector | views → Cassandra | Ghi batch view, cập nhật `batch_watermark` |

### 7.2. Speed layer (liên tục)

- Spark Structured Streaming đọc `raw_articles`, thời gian sự kiện là `published_at`.
- **Watermark** theo độ trễ đo được ở mục 3.2 (dự kiến 2 giờ): bài đến trễ hơn mức này chỉ được batch layer tính.
- Cửa sổ trượt 1 giờ, bước 15 phút: đếm số bài và số báo theo từ khóa; so với baseline đọc từ batch view.
- Output mode `update`, ghi Cassandra qua `foreachBatch`; checkpoint trên HDFS để khôi phục khi lỗi.
- Bùng phát được ghi vào topic `alerts`.

## 8. Phân tích (gọn) và tác động tới tổ chức lưu trữ

Chỉ dùng **một** phương pháp biểu diễn văn bản: **TF-IDF**. Không dùng topic modeling, embedding hay phân tích
cảm xúc.

- **Xu hướng:** chuỗi thời gian số bài và tỷ lệ phần trăm theo từ khóa và chuyên mục; trung bình trượt 7 ngày;
  xếp hạng từ khóa tăng nhanh nhất so với tuần trước. TF-IDF dùng để chọn từ khóa *đặc trưng* của từng khoảng thời
  gian, loại các từ phổ biến ngày nào cũng xuất hiện.
- **Bùng phát:** với mỗi từ khóa, `z = (số bài trong cửa sổ − trung bình baseline) / độ lệch chuẩn baseline`, với
  baseline là cùng khung giờ của 14 ngày trước. Bùng phát khi z ≥ 3, ít nhất 3 báo cùng đưa tin và ít nhất 5 bài.
- **Đánh giá:** đối chiếu với danh sách sự kiện lớn đã biết trong 6 tháng (bão, kỳ thi, sự kiện kinh tế) để tính
  precision của top bùng phát.

Tác động của phân tích tới tổ chức lưu trữ:

| Phân tích | Cách truy cập dữ liệu | Quyết định lưu trữ |
|---|---|---|
| Đếm từ khóa theo ngày × báo × chuyên mục | Quét theo khoảng thời gian, đọc vài cột | Parquet (lưu theo cột), phân vùng `published_date=` |
| TF-IDF | Cần số tài liệu chứa từ (document frequency) trên toàn kho | Bảng `term_df` tính một lần, cập nhật tăng dần theo ngày; không quét lại toàn kho |
| Z-score so với 14 ngày trước | Đọc chuỗi thời gian của từng từ khóa | Tổng hợp sẵn `term_hourly`; Cassandra khóa `(term, month)` để một truy vấn đọc một partition |
| Speed layer so với baseline | Tra cứu nhanh theo từ khóa | Baseline đặt ở Cassandra, không đọc HDFS trong luồng |
| Khử trùng lặp giữa các báo | So chữ ký trong 48 giờ gần nhất | Lưu chữ ký MinHash cạnh bài, phân vùng theo ngày để chỉ đọc 2–3 phân vùng |
| Bài bị sửa / gỡ | Lấy bản mới nhất | Landing chỉ ghi thêm mọi phiên bản; clean giữ bản mới nhất |

## 9. Thực nghiệm đánh giá lưu trữ và xử lý

| # | Thực nghiệm | Biến thay đổi | Đo | Chương |
|---|---|---|---|---|
| E1 | Định dạng file | JSON gzip, Avro, Parquet, ORC | Dung lượng; thời gian ghi; thời gian truy vấn đọc 2 cột và đọc toàn bộ | 3.3 |
| E2 | Phân vùng và file nhỏ | Theo giờ thu thập / ngày đăng / báo + ngày; trước và sau compaction | Số file, số block, bộ nhớ NameNode, thời gian truy vấn theo khoảng ngày | 3.3 |
| E3 | Chịu lỗi HDFS | Tắt 1 DataNode; hệ số nhân bản 1/2/3 | Dữ liệu còn đọc được không; thời gian tái nhân bản | 3.1, 3.3 |
| E4 | Kafka | Số partition; `acks=0/1/all`; tắt 1 broker; thêm consumer vào nhóm | Thông lượng; mất/trùng bản ghi; phân chia lại partition | 5 |
| E5 | Cassandra và CAP | Mức nhất quán ONE / QUORUM / ALL; tắt 1 node | Độ trễ đọc/ghi; thao tác nào còn thành công | 4.2, 4.3 |
| E6 | MapReduce và Spark | Cùng phép TF-IDF; có/không combiner; có/không cache | Thời gian chạy, dữ liệu shuffle | 6, 7 |
| E7 | Presto | Truy vấn có/không lọc phân vùng; Hive vs Cassandra | Thời gian truy vấn, số split đọc | 4.6 |
| E8 | Speed layer | Watermark; khoảng trigger; phát lại ×100 | Độ trễ từ lúc đăng tới lúc cảnh báo; số bài trễ bị bỏ | 8 |

## 10. Dashboard

Superset (hoặc Tableau) đọc qua Presto:

- Thời gian thực: top từ khóa tăng mạnh 1 giờ / 24 giờ kèm z-score; danh sách bùng phát mới nhất kèm báo đưa tin
  đầu tiên; số bài mới theo phút và theo báo (giám sát pipeline).
- Lịch sử: timeline từ khóa / chuyên mục có đánh dấu bùng phát; heatmap chuyên mục × giờ trong ngày, chuyên mục ×
  báo; tốc độ đưa tin giữa các báo.
- Dữ liệu đầu vào: các biểu đồ của mục 3 (khối lượng, độ trễ, tỷ lệ thiếu dữ liệu theo báo).

## 11. Triển khai, kế hoạch và rủi ro

### 11.1. Môi trường

Cụm 3 node (máy của các thành viên hoặc VM, 8–16 GB RAM), dịch vụ chạy bằng Docker Compose.

| Node | Dịch vụ |
|---|---|
| node 1 | NameNode, Kafka broker, Spark master, Hive Metastore, Presto coordinator |
| node 2 | DataNode, Kafka broker, Spark worker, Cassandra |
| node 3 | DataNode, Kafka broker, Spark worker, Cassandra, Superset |

Ngôn ngữ: Python (crawler, PySpark), Java hoặc Python qua Hadoop Streaming (MapReduce), SQL (Spark SQL, Presto,
CQL).

### 11.2. Kế hoạch

| Giai đoạn | Thời gian | Công việc | Kết quả |
|---|---|---|---|
| 1 | Tuần 1–2 | Dựng cụm; crawler ghi vào Kafka; archiver Kafka → HDFS; phân tích dữ liệu đầu vào lần 1 | Dữ liệu vào HDFS; báo cáo mục 3 |
| 2 | Tuần 3–4 | Nạp dữ liệu crawl ngược; compaction, làm sạch, phân vùng; Hive Metastore + Presto | Vùng clean; E1, E2, E3 |
| 3 | Tuần 5–6 | Tách từ, TF-IDF bằng MapReduce và Spark; `term_hourly`; mô hình Cassandra | Batch view; E5, E6 |
| 4 | Tuần 7–8 | Speed layer, burst z-score, topic `alerts`; hợp nhất view | Realtime view; E4, E7, E8 |
| 5 | Tuần 9–10 | Dashboard, đánh giá bùng phát, báo cáo, demo | Hệ thống hoàn chỉnh |

### 11.3. Kết quả kỳ vọng

- Pipeline Lambda chạy liên tục: crawler → Kafka → HDFS / Spark Streaming → Cassandra → Presto → dashboard.
- Báo cáo phân tích dữ liệu đầu vào bằng số đo thực tế, và bảng kết quả 8 thực nghiệm lưu trữ, xử lý.
- Phát hiện bùng phát trong vòng 15–30 phút từ khi tin xuất hiện trên ít nhất 3 báo.

### 11.4. Rủi ro

| Rủi ro | Mức | Dự phòng |
|---|---|---|
| Báo chặn crawler hoặc đổi giao diện | Cao (đã xảy ra với Dân trí, Lao Động) | Giảm tốc, khởi động nhẹ; parser có dự phòng trafilatura; đủ 8–10 báo còn lại |
| Không đủ RAM chạy toàn bộ dịch vụ | Cao | Chia 3 node, giới hạn heap; Presto và Superset chỉ bật khi cần |
| Tách từ tiếng Việt chậm trên dữ liệu lớn | Trung bình | Đo trước; chuyển sang pyvi; chỉ tách `title` + `sapo` nếu cần |
| Khối lượng nhỏ hơn ước lượng | Trung bình | Kéo dài crawl ngược tới 2 năm; dùng corpus tin tức công khai sau khi kiểm tra giấy phép |
| Velocity thấp ban đêm khi demo | Thấp | Phát lại dữ liệu lịch sử vào Kafka ở tốc độ ×100 |

## 12. Thay đổi so với bản 1

| Góp ý của giảng viên | Thay đổi |
|---|---|
| Mục 1, bốn bài toán (dấu `?`) | Rút còn 2 bài toán: xu hướng và bùng phát. "Gom bài cùng sự kiện" chỉ còn ở mức nhóm bài trùng (MinHash). Bỏ "thái độ độc giả". |
| "là trên các nguồn khác nhau?" (trùng lặp) | Tách rõ hai loại trùng lặp: trong cùng báo (nhiều feed) và giữa các báo (đăng lại), mỗi loại một cách xử lý (mục 3.3). |
| Chọn 1 phương pháp, tập trung tổ chức lưu trữ, phân tích tác động tới lưu trữ | Chỉ dùng TF-IDF. Thêm mục 3 (phân tích dữ liệu đầu vào), mục 6 (tổ chức lưu trữ), bảng tác động ở mục 8, và 8 thực nghiệm ở mục 9. |
| Topic modeling không phải trọng tâm | Bỏ LDA, KMeans, phân cụm sự kiện, PhoBERT, sentiment. |

Các thay đổi khác:

- Bỏ thu thập bình luận (không có ở crawler; chỉ phục vụ sentiment đã bỏ).
- Danh sách báo cập nhật theo crawler thực tế.
- Serving layer đổi từ Elasticsearch sang Cassandra để áp dụng nội dung NoSQL của môn (consistent hashing, quorum,
  CAP). Bỏ Impala, Matlab, Radoop vì không thuộc nội dung bài giảng; truy vấn SQL dùng Presto (chương 4.6).
- Kafka → HDFS dùng Spark Structured Streaming thay cho Flume (exactly-once nhờ checkpoint).
- Ước lượng dung lượng tính lại theo cấu hình crawl thực tế.
