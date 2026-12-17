# E2. Phân vùng và file nhỏ

Câu hỏi: (1) file nhỏ do Flume sinh ra tốn gì, compaction được gì; (2) vùng clean nên phân vùng theo gì?
(bài giảng chương 3.3: block, NameNode giữ metadata trong RAM, vấn đề file nhỏ)

## Cách đo

**Phần A, file nhỏ**

- A1, hiện trạng thật: landing (Flume) và archive (sau `01_compact.py`). Đo số file, số thư mục,
  số block, kích thước trung bình, và số đối tượng NameNode = file + thư mục + block. RAM NameNode được ước
  lượng theo quy tắc kinh nghiệm ~150 byte mỗi đối tượng.
- A2: cùng dữ liệu raw (JSON gzip như landing) ghi thành k = 1, 4, 16, 64, 256, 1024 file. Đo thời gian
  liệt kê file, đếm dòng, gom theo báo.

**Phần B, cách phân vùng vùng clean (Parquet Snappy)**

| Kiểu | Thư mục |
|---|---|
| `none` | không phân vùng, ~1 file / 128 MB |
| `month` | `published_month=YYYY-MM/` |
| `date` | `published_date=YYYY-MM-DD/` |
| `source_date` | `source=.../published_date=.../` |

Có 4 truy vấn. Mỗi truy vấn ghi lại thời gian và **số file thực sự phải đọc**, lấy từ metric `numFiles` của
`FileSourceScanExec`, để thấy partition pruning:

1. một ngày;
2. 7 ngày, gom theo báo;
3. một báo trong một ngày;
4. toàn bộ, gom theo chuyên mục.

Các truy vấn lọc theo cả `published_month` và `published_date`, như một truy vấn viết đúng trên Presto / Impala.

```bash
$SUBMIT --executor-memory 2g /opt/project/experiments/e2_partition_small_files/run_e2.py
```

Kết quả: `../results/e2a_small_files.csv`, `../results/e2b_partitioning.csv`.

## Quan sát từ vận hành Flume

`hdfs.rollSize = 134217728` (128 MB) nhưng file thật chỉ 32–41 MB. HDFS Sink tính `rollSize` trên byte
**trước nén**; JSON có HTML nén gzip ~3,7 lần, nên file đóng ở ~35 MB. Muốn file nén ~128 MB phải đặt
`rollSize` ~470 MB. Nhưng file mở càng lâu thì dữ liệu càng chậm hiển thị cho batch (file `_*.tmp` bị bỏ
qua), và nếu agent chết thì phải khôi phục lease (`scripts/recover_flume_orphans.sh`). Vì vậy giữ Flume ở
cấu hình hiện tại và để `01_compact.py` gộp file theo ngày.

## Kết quả (17/12/2026)

### A1. Hiện trạng trên HDFS

| Vùng | File | Thư mục | Block | Kích thước TB | Đối tượng NameNode |
|---|--:|--:|--:|--:|--:|
| landing (Flume) | 11 | 2 | 11 | 32,6 MB | 24 |
| archive (sau compaction) | 5 | 1 | 5 | 94,5 MB | 11 |

Archive có 5 file chứ không phải 2: ngày 17/12 được gộp 2 lần trong ngày (thêm `--include-open-day` để có
dữ liệu thử). Chạy theo mặc định, mỗi ngày chỉ gộp một lần sau khi đã đóng, cho ra ~2 file / ngày.

### A2. Cùng 472 MB JSON gzip (7.223 bản ghi), chia thành k file

| k | MB / file | Đối tượng NameNode | Ghi (s) | Liệt kê (s) | Đếm (s) | Gom theo báo (s) |
|--:|--:|--:|--:|--:|--:|--:|
| 1 | 472,6 | 6 | 64,7 | 0,05 | 14,66 | 15,65 |
| 4 | 118,2 | 9 | 45,6 | 0,04 | **6,66** | **6,66** |
| 16 | 29,5 | 33 | 42,7 | 0,04 | 8,01 | 7,28 |
| 64 | 7,4 | 129 | 43,1 | 0,06 | 9,44 | 7,98 |
| 256 | 1,8 | 513 | 61,7 | 0,23 | 7,96 | 7,79 |
| 1.024 | 0,46 | 2.049 | 108,5 | 0,42 | 13,12 | 12,15 |

### B. Phân vùng vùng clean (7.176 bài, Parquet Snappy 16,9 MB, ngày đăng trải 32 ngày)

| Kiểu | File | MB / file | Đối tượng NN | Ghi (s) | 1 ngày | 7 ngày theo báo | 1 báo 1 ngày | Toàn bộ theo chuyên mục |
|---|--:|--:|--:|--:|--:|--:|--:|--:|
| none | 1 | 16,9 | 3 | 3,9 | 0,70 s / 1 file | 0,98 s / 1 | 0,60 s / 1 | **0,45 s** / 1 |
| month | 2 | 8,5 | 6 | **2,6** | 0,43 s / 1 | **0,51 s** / 1 | 0,59 s / 1 | 0,52 s / 2 |
| date | 32 | 0,55 | 96 | 6,9 | 0,46 s / 1 | 0,76 s / 7 | 0,48 s / 1 | 0,85 s / 32 |
| source_date | 107 | 0,17 | 321 | 9,5 | 0,44 s / 8 | 1,79 s / 54 | **0,33 s** / 1 | 2,03 s / 107 |

"x s / n" = thời gian truy vấn / số file thực sự đọc (metric `numFiles`, sau partition pruning).

## Nhận xét

1. **gzip không chia nhỏ được, nên file quá lớn cũng chậm.**
   - Một file gzip 472 MB nằm trên 4 block, nhưng chỉ một task đọc được, mất 14,7 s.
   - Chia thành 4 file thì 4 lõi đọc song song, còn 6,7 s.
   - Vì vậy compaction phải chọn kích thước file ≈ block (128 MB), chứ không gộp thành một file thật lớn.
     Nếu archive dùng Parquet (chia được theo row group), giới hạn này không còn (xem E1).
2. **File nhỏ tốn ở mọi khâu.** Từ 4 lên 1.024 file:
   - đối tượng NameNode tăng 228 lần (9 → 2.049);
   - thời gian liệt kê tăng 10 lần;
   - thời gian đọc tăng 2 lần (6,7 → 13,1 s). Spark có gộp nhiều file nhỏ vào một task
     (`spark.sql.files.openCostInBytes`), nhưng mỗi file vẫn tốn một lần hỏi NameNode vị trí block, một kết
     nối tới DataNode và một lần khởi tạo bộ giải nén;
   - thời gian ghi tăng 2,4 lần.
3. **Quy mô hiện tại, NameNode chưa chịu áp lực** (vài KB RAM). Nhưng tỷ lệ thì giữ nguyên khi dữ liệu lớn
   lên. Hệ thống thật có hàng trăm triệu file nhỏ thì NameNode cần hàng chục GB RAM. Đó là lý do HDFS
   khuyến nghị file ≥ kích thước block.
4. **Phân vùng quá mịn sinh file nhỏ ngay trong vùng clean.**
   - `source_date` cho 107 file × 0,17 MB. Truy vấn "1 báo 1 ngày" nhanh nhất (đọc 1 file), nhưng truy vấn
     toàn bộ chậm gấp 4,5 lần `none`, và truy vấn 7 ngày chậm gấp 3,5 lần `month`.
   - `date` cho 32 file × 0,55 MB.
5. **Chọn `published_month` cho vùng clean.**
   - Ghi nhanh nhất. Đọc đúng 1 file cho mọi truy vấn theo ngày / tuần, và gần ngang `none` khi đọc toàn bộ.
   - Ước tính khi đủ dữ liệu (~2.500 bài / ngày × 2,4 KB): `date` cho file ~6 MB / ngày, vẫn là file nhỏ;
     `month` cho ~180 MB / tháng, xấp xỉ 1–2 block.
   - Bên trong mỗi tháng, dữ liệu đã sắp theo `published_ts`, nên Parquet vẫn bỏ qua được row group ngoài
     khoảng ngày cần lọc.
   - Phân vùng theo ngày chỉ hợp lý khi mỗi ngày đạt hàng trăm MB.
6. **Flume:** file landing trung bình 32,6 MB thay vì 128 MB, do `rollSize` tính trước nén (mục "Quan sát" ở
   trên). Compaction đưa archive lên ~95–128 MB / file và giảm số đối tượng NameNode khoảng một nửa.
