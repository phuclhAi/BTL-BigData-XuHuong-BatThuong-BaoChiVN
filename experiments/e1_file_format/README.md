# E1. Định dạng file

Câu hỏi: lưu master dataset và vùng clean bằng định dạng nào? (bài giảng chương 3.3: SequenceFile, Avro,
Parquet, ORC; nén)

## Cách đo

- Hai tập dữ liệu cùng lấy từ HDFS:
  - `raw`: bản ghi đầy đủ như Flume ghi, **có HTML** (archive + landing đã đóng);
  - `clean`: vùng clean, không HTML.
- Mỗi tập ghi ra 9 tổ hợp định dạng / codec: JSON (không nén, gzip), Avro (snappy, deflate),
  Parquet (snappy, gzip, zstd), ORC (snappy, zlib).
- Thời gian ghi trừ đi thời gian đọc nguồn (đo bằng format `noop`), còn lại là chi phí mã hóa + nén + ghi HDFS.
- 4 truy vấn, mỗi truy vấn chạy 3 lần, lấy trung vị:
  - `q_count`: đếm dòng;
  - `q_2cols`: gom theo `source`, ngày đăng (chỉ cần 2 cột);
  - `q_filter_3d`: lọc 3 ngày đăng gần nhất (Parquet / ORC đẩy điều kiện xuống, bỏ qua row group / stripe);
  - `q_full`: băm toàn bộ cột (buộc đọc hết).
- JSON được đọc với schema cho sẵn, không tính thời gian suy luận schema.

Cụm: 1 worker Spark 4 lõi, executor 2 GB; HDFS 1 DataNode, hệ số nhân bản 1 (Docker trên một máy).

```bash
$SUBMIT --executor-memory 2g --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.spark:spark-avro_2.12:3.5.6 \
  /opt/project/experiments/e1_file_format/run_e1.py
```

Kết quả nối thêm vào `../results/e1_file_format.csv` (mỗi lần chạy một `run_at`).

## Ghi chú khi chạy

- Lần chạy đầu, bộ đọc Parquet / ORC **hết bộ nhớ** trên tập `raw`. Bộ đọc vectorized nạp 4.096 dòng mỗi lô;
  mỗi dòng có HTML ~250 KB, nên một lô ~1 GB, vượt executor 1 GB mặc định. Sửa bằng cách giảm
  `spark.sql.parquet/orc.columnarReaderBatchSize` xuống 256 và tăng executor lên 2 GB. Định dạng cột phù hợp
  cho dữ liệu nhiều cột nhỏ; một cột rất lớn (HTML) làm mất lợi thế và cần chỉnh cấu hình bộ đọc.
- **Ghi ORC cũng hết bộ nhớ** trên tập `raw`, kể cả khi executor có 2,5 GB. ORC mặc định thử mã hóa dictionary
  cho cột chuỗi, nên giữ toàn bộ giá trị HTML của một stripe (64 MB) trong RAM, với 4 task ghi song song.
  Sửa bằng `orc.column.encoding.direct=html,content`. Parquet không gặp lỗi này vì tự chuyển sang mã hóa
  thường khi dictionary vượt 1 MB.
- `raw` chỉ đọc vùng archive (chạy `01_compact.py` trước), để dữ liệu không đổi trong lúc đo; landing vẫn
  nhận thêm bản ghi từ Flume.
- Thời gian đọc nguồn (`noop`) lấy trung vị 3 lần; với lần đọc đầu, cache của hệ điều hành làm số đo dao động.
  Vì vậy nên so `write_s` giữa các định dạng, còn `write_net_s` chỉ để tham khảo.

## Kết quả (17/12/2026)

Thời gian là trung vị 3 lần chạy (giây). Cụm 1 worker 4 lõi, executor 2,5 GB.

**Tập `raw`**: 7.223 bản ghi có HTML.

| Định dạng | Codec | MB | Nén so với JSON | Ghi | Đếm | 2 cột | Lọc 3 ngày | Toàn bộ |
|---|---|--:|--:|--:|--:|--:|--:|--:|
| JSON | none | 1.724,2 | 1,00× | 64,1 | 19,76 | 20,71 | 20,66 | 24,26 |
| JSON | gzip | 472,7 | 3,65× | 53,4 | 8,21 | 9,00 | 8,88 | 13,20 |
| Avro | snappy | 694,0 | 2,48× | 28,2 | 11,08 | 11,61 | 10,58 | 11,71 |
| Avro | deflate | 472,3 | 3,65× | 41,9 | 8,74 | 7,62 | 7,63 | 7,48 |
| Parquet | snappy | 705,0 | 2,45× | 35,6 | 0,61 | 1,10 | 0,86 | 12,39 |
| Parquet | gzip | 469,2 | 3,67× | 47,9 | 0,36 | 0,51 | 0,37 | 11,25 |
| **Parquet** | **zstd** | **185,1** | **9,31×** | **21,8** | **0,20** | **0,36** | **0,24** | **4,77** |
| ORC | snappy | 692,9 | 2,49× | 41,5 | 1,15 | 1,01 | 0,83 | 12,07 |
| ORC | zlib | 518,9 | 3,32× | 43,9 | 0,46 | 1,20 | 0,75 | 11,99 |

**Tập `clean`**: 7.176 bài, không HTML.

| Định dạng | Codec | MB | Nén so với JSON | Ghi | Đếm | 2 cột | Lọc 3 ngày | Toàn bộ |
|---|---|--:|--:|--:|--:|--:|--:|--:|
| JSON | none | 36,5 | 1,00× | 3,8 | 1,26 | 1,24 | 1,15 | 1,04 |
| JSON | gzip | 10,6 | 3,46× | 5,6 | 1,38 | 0,97 | 1,02 | 2,41 |
| Avro | snappy | 17,3 | 2,11× | 4,1 | 0,87 | 0,76 | 0,70 | 0,79 |
| Avro | deflate | 11,1 | 3,28× | 4,2 | 0,67 | 0,71 | 0,91 | 0,68 |
| Parquet | snappy | 17,1 | 2,14× | 3,6 | 0,31 | 0,45 | 0,32 | 0,97 |
| Parquet | gzip | 10,2 | 3,56× | 4,1 | 0,28 | 0,44 | 0,31 | 0,88 |
| Parquet | zstd | 9,9 | 3,67× | 2,2 | 0,23 | 0,32 | 0,35 | 0,77 |
| ORC | snappy | 16,9 | 2,16× | 3,0 | 0,31 | 0,47 | 0,35 | 1,06 |
| ORC | zlib | 12,2 | 3,00× | 2,8 | 0,22 | 0,44 | 0,35 | 0,94 |

## Nhận xét

1. **Định dạng cột thắng rõ khi chỉ cần vài cột.**
   - Trên `raw`, gom 2 cột bằng Parquet / ORC mất 0,4–1,2 s. JSON gzip mất 9,0 s, Avro mất 7,6–11,6 s
     (nhanh hơn 8–25 lần).
   - Lý do: Parquet / ORC chỉ đọc 2 cột nhỏ, bỏ qua cột HTML chiếm ~98% dung lượng. JSON và Avro lưu theo
     dòng, nên phải giải nén và đọc hết.
   - Khi đọc toàn bộ cột, lợi thế này gần như mất: Parquet / ORC snappy và gzip mất 11–12 s, ngang Avro
     deflate (7,5 s) và JSON gzip (13,2 s).
2. **zstd nén HTML tốt bất thường: 185 MB, so với 469 MB của gzip trên cùng Parquet.**
   - Parquet nén theo trang (~1 MB), mỗi trang chứa vài trang HTML liền nhau của cùng một báo, có chung
     khung giao diện.
   - Cửa sổ của gzip/deflate chỉ 32 KB, không với tới phần lặp giữa hai bài. Cửa sổ của zstd đủ lớn để
     loại phần khung trùng.
   - Trên `clean` (không HTML), zstd chỉ ngang gzip (9,9 so với 10,2 MB), nhưng ghi nhanh gấp đôi.
3. **snappy nén ít (2,1–2,5×) nhưng ghi nhanh.** Avro snappy ghi nhanh nhất trên `raw`, hợp với nơi cần ghi
   liên tục.
4. **Định dạng cột tốn bộ nhớ hơn với cột rất lớn.** Phải chỉnh lô đọc vectorized, và chỉnh mã hóa ORC,
   như ở phần "Ghi chú khi chạy" phía trên.
5. **Tập `clean` còn nhỏ (10–36 MB), nên chênh lệch thời gian nằm trong chi phí khởi động task.** Cần chạy lại
   khi crawl ngược đủ vài tháng dữ liệu.

## Quyết định cho hệ thống

| Vùng | Hiện tại | Theo E1 |
|---|---|---|
| landing | JSON gzip (Flume) | Giữ: HDFS Sink chỉ ghi được dạng dòng; JSON dễ đọc, dễ kiểm tra |
| archive (master dataset) | JSON gzip sau compaction | **Đã chuyển sang Parquet zstd** (18/12/2026): nhỏ hơn 2,6 lần trong E1; khi sắp theo báo trước khi ghi đạt 5,6 lần (264 so với 1.473 MB), giữ đủ trường kể cả HTML |
| clean | Parquet snappy | Giữ snappy cho tới khi kiểm tra Impala đọc được zstd (E7); sau đó có thể chuyển sang zstd |
