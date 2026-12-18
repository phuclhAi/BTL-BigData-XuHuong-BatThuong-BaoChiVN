# E7: Presto và Spark SQL trên cùng dữ liệu; Presto đọc Cassandra

Thực nghiệm này **thay Impala**. Impala không cài được trên cụm này, lý do ở [docs/thu-cai-impala.md](../../docs/thu-cai-impala.md).

Câu hỏi (đề xuất bản 2, mục 9; bài giảng chương 2, 4.6, 7):

1. Cùng một câu SQL trên cùng bảng Hive (Parquet trên HDFS): Presto (MPP, tiến trình chạy sẵn) và Spark SQL (job
   theo DAG) khác nhau thế nào về thời gian? Kết quả có giống nhau không?
2. Lọc phân vùng và đọc theo cột tiết kiệm được bao nhiêu?
3. Cùng một câu hỏi, đọc từ Cassandra (serving) và từ Hive (batch view) khác nhau ra sao? Có truy vấn liên nguồn được không?

## Cách đo

- **Bảng**: `news.articles`, gồm 42.125 bài đã làm sạch, Parquet zstd, phân vùng `published_month`, ~100 MB.
  Thêm 3 bảng khác đăng ký qua [`query/hive/03_create_views.sql`](../../query/hive/03_create_views.sql):
  `tfidf` (840 nghìn dòng), `term_hourly_all` (575 nghìn dòng) và `bursts` (878 dòng).
  Cả 4 bảng nằm chung Hive Metastore 3.1.3.
- **Truy vấn**: [`queries.sql`](queries.sql), từ Q1 tới Q8, chạy trên cả hai engine. Riêng Presto chạy thêm
  [`queries_cassandra.sql`](queries_cassandra.sql) gồm QC1, QC2, QH1, QH2 và QF1.
- **Lặp và cách tính**:
  - Mỗi truy vấn chạy 1 lần làm nóng rồi 3 lần đo; lấy trung vị.
  - Kết quả được chuẩn hóa (số thực làm tròn, timestamp thành chuỗi) rồi băm thành `digest` để so hai engine.
- **Presto 0.289** ([`presto_runner.py`](presto_runner.py)):
  - 1 nút vừa là coordinator vừa là worker, heap 1 GB, `query.max-memory` 600 MB.
  - Gọi qua REST `/v1/statement`.
  - `mb_read` là `processedBytes`: số byte đã đọc thật sau khi bỏ cột không dùng, chưa nén.
- **Spark SQL 3.5** ([`spark_runner.py`](spark_runner.py)):
  - 1 worker, executor 1 GB / 4 lõi, driver 768 MB, một SparkSession dùng cho cả bộ truy vấn.
  - `mb_read` là "size of files read" trong Spark UI: tổng kích thước **file** được mở, không trừ cột bỏ qua.
    Vì vậy cột này của Spark không so trực tiếp được với cột cùng tên của Presto.
- **Môi trường**:
  - Cassandra tắt ở pha A và bật ở pha B.
  - Flume tạm dừng ở pha B để đủ RAM; xem [sự cố 18/12](../../docs/su-co-2026-12-18.md).

```bash
bash experiments/e7_presto_sparksql/run_e7.sh          # pha A (Hive) rồi pha B (Cassandra), ~6 phút
```

## Kết quả

Số liệu: [`../results/e7_presto_sparksql.csv`](../results/e7_presto_sparksql.csv), đo ngày 19/12/2026.

### Presto và Spark SQL trên cùng bảng Hive

| | Truy vấn | Presto (s) | Spark SQL (s) | Presto đọc | Spark mở | Kết quả |
|---|---|---|---|---|---|---|
| Q1 | Bài theo báo × ngày, **có** lọc phân vùng | **0,72** | 1,18 | 53 split, 0,10 MB | 1 file, 72 MB | giống |
| Q2 | Như Q1, **không** lọc phân vùng | **0,63** | 1,28 | 55 split, 0,13 MB | 3 file, 99,5 MB | giống |
| Q3 | 2 cột nhỏ (`category`, `word_count`), cả bảng | **0,67** | 0,97 | 0,17 MB | 3 file, 99,5 MB | giống |
| Q4 | Cột lớn `content`, cả bảng | 6,22 | **4,10** | **82 MB** | 3 file, 99,5 MB | giống |
| Q5 | Join lớn `tfidf` × `articles`, `count(DISTINCT)` | 3,96 | **2,71** | 882 nghìn dòng | 6 file, 112 MB | giống |
| Q6 | Join bảng nhỏ `bursts` × `tfidf` | 1,68 | **1,44** | 601 nghìn dòng | 2 file, 8,9 MB | giống |
| Q7 | Tìm 1 bài theo `article_id` | **0,54** | 1,92 | 3,3 MB (cột `article_id`) | 3 file, 99,5 MB | giống |
| Q8 | Chuỗi giờ của 1 từ trong tháng 12 | **0,53** | 1,12 | 391 nghìn dòng, 2,3 MB | 1 file, 1,5 MB | giống |
| | Khởi động phiên | 0 (chạy sẵn) | 15,6 | | | |

**Kết quả.** Q1–Q8 có cùng `digest` trên hai engine. Hai engine đọc chung bảng qua Hive Metastore và trả về cùng kết
quả, nên có thể dùng đồng thời: Presto cho truy vấn tương tác, Spark cho job batch.

**Thời gian.**
- *Truy vấn nhỏ* (Q1, Q2, Q3, Q7, Q8): **Presto nhanh hơn 1,5–3,5 lần**, mất 0,5–0,7 s so với 1–1,9 s của Spark.
  - Presto là tiến trình chạy sẵn. Các stage chạy dạng *pipeline* trong bộ nhớ, không ghi shuffle ra đĩa.
  - Spark tốn khoảng 1 s cố định cho mỗi truy vấn: lập kế hoạch, tạo job và stage, phát task tới executor.
  - Chưa tính 15,6 s khởi động SparkSession. Lần chạy Q1 đầu tiên còn mất 8,4 s vì tải metadata và JIT.
- *Truy vấn nặng* (Q4 đọc toàn văn, Q5 join lớn có shuffle): **Spark nhanh hơn 1,5 lần**.
  - Spark có 4 lõi executor và trình đọc Parquet vector hóa.
  - Presto ở đây chỉ có 1 nút với 600 MB cho truy vấn, và trình đọc Parquet của bản 0.289 chậm khi giải nén cột chuỗi dài.
  - Thêm worker thì Presto mở rộng ngang được. Nhưng trên cùng một máy 16 GB, Spark tận dụng lõi CPU tốt hơn.
- *Tóm lại*: dùng Presto cho truy vấn tương tác và xuất dữ liệu cho dashboard (extract Tableau). Dùng Spark SQL
  cho job batch nặng, vì thời gian khởi động được chia đều cho nhiều truy vấn.

**Đọc theo cột** (Q3 so với Q4).
- Hai truy vấn quét cùng bảng, cùng số dòng.
- Đọc 2 cột nhỏ, Presto chỉ xử lý 0,17 MB; đọc cột `content` thì 82 MB, gấp gần 500 lần. Thời gian tăng từ 0,67 s
  lên 6,2 s.
- Đây là lý do lưu Parquet theo cột (E1): báo cáo thống kê không phải đọc toàn văn.

**Lọc phân vùng** (Q1 so với Q2).
- Spark chỉ mở 1 file của tháng 12 (72 MB) thay vì 3 file (99,5 MB). Presto đọc 53 split thay vì 55.
- Thời gian gần như không đổi, vì bảng mới có hơn 3 tháng và tháng 12 chiếm 72% dung lượng.
- Lợi ích tăng theo số tháng: với 1 năm dữ liệu, lọc 1 tháng chỉ đọc khoảng 1/12.

**Tra cứu theo khóa** (Q7).
- Parquet không có chỉ mục, nên cả hai engine phải quét cột `article_id` của mọi file.
- Presto mất 0,54 s, Spark 1,9 s. Elasticsearch và Cassandra trả kết quả theo khóa trong vài ms (E9).
- Đây là lý do có tầng serving tách khỏi kho batch.

### Presto đọc Cassandra so với đọc Hive

| | Truy vấn | Nguồn | Thời gian (s) | Dòng nguồn trả về | Split |
|---|---|---|---|---|---|
| QC1 | Chuỗi giờ của `bão` tháng 12 (`term`, `month` là khóa phân vùng) | Cassandra | **0,70** | **81** | 19 |
| QH1 | Cùng câu hỏi | Hive (`term_hourly_all`) | 1,03 | 391.418 | 19 |
| QC2 | Đếm toàn bộ tháng 12, **không** có khóa phân vùng | Cassandra | 4,41 | 1.359.923 | 66 token range |
| QH2 | Cùng phép đếm | Hive | **0,41** | 391.418 | 18 |
| QF1 | Đợt bùng phát 18/12 (Hive) JOIN baseline theo giờ (Cassandra) | **cả hai** | 1,22 | 105.096 | 115 |

- **QC1 và QH1 cho cùng kết quả**, cùng `digest` với Q8. Batch view đã đẩy sang Cassandra khớp với bản trên HDFS.
- **Có khóa phân vùng thì Cassandra thắng.**
  - Presto đẩy điều kiện `term = 'bão' AND month = '2026-12'` xuống Cassandra; Cassandra chỉ đọc đúng 1 partition (81 dòng).
  - Hive phải quét cả phân vùng tháng (391 nghìn dòng).
- **Không có khóa thì Cassandra thua 10 lần.**
  - Presto phải chia bảng theo token range và kéo về toàn bộ 1,36 triệu dòng của mọi báo.
  - Parquet trên HDFS chỉ đọc 2 cột của một phân vùng.
  - Đây là nguyên tắc thiết kế bảng Cassandra theo truy vấn (bài giảng 4.2): bảng được tối ưu cho một kiểu truy
    vấn theo khóa. Phân tích quét rộng nên chạy trên kho batch.
- **Truy vấn liên nguồn (QF1).**
  - Một câu SQL nối đợt bùng phát (HDFS) với baseline mà speed layer dùng (Cassandra, `term_baseline_e8`, tính tới 17/12).
  - Kết quả cho thấy các tên riêng như `minh_đạt`, `hiếu`, `hiền` (vụ bắt giữ nghệ sĩ sáng 18/12) **không có baseline**
    trước ngày đó, còn `bắt` và `khởi_tố` có baseline thấp (4,6 và 0,9 bài trên 1.000).
  - Hạn chế: connector Cassandra của Presto 0.289 **không đọc được kiểu `date`**. Lỗi gặp phải là `Codec not found
    ... SimpleDateType`. Vì vậy chưa nối được trực tiếp bảng `news.bursts`, có khóa `day date`.
  - Muốn dùng Presto với bảng đó, cần đổi kiểu cột thành `text` hoặc `timestamp`, hoặc dùng Trino (connector mới hơn).

### Sự cố khi chạy

- `SHOW TABLES` của Presto 0.289 bị timeout với Hive Metastore 3.1, vì lời gọi liệt kê view không trả về. Truy vấn
  bảng thì bình thường; script kiểm tra bằng một câu `count(*)`.
- Bản đầu của Q7 dùng một `article_id` không có trong bảng, nên cả hai engine trả 0 dòng. Đã đổi sang id có thật và
  đo lại Q7 trên cả hai engine.
