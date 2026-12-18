# Thử cài Impala (18/12/2026)

Theo đề xuất bản 2 (mục 6.4, rủi ro "Impala khó cài đặt"): thử Impala ở mức tối thiểu, dùng chung Hive
Metastore với Presto. **Kết quả: Impala khởi động được nhưng không đọc được bảng**, do không tương thích API giữa
Impala và Hive Metastore bản Apache.

## Đã thử

| Lần | Impala | Metastore | Kết quả |
|---|---|---|---|
| 1 | 4.4.1 (image chính thức `apache/impala`) | Hive 3.1.3 (dùng chung với Presto) | catalogd lỗi `Invalid method name: 'get_dataconnectors'` |
| 2 | 4.0.0 (bản cũ nhất còn image) | Hive 3.1.3 | catalogd lỗi `Invalid method name: 'get_database_req'` |
| 3 | 4.4.1 | Hive 4.0.1 riêng | Tạo được database, bảng; mọi truy vấn lỗi `Operations not supported. Table news.articles access type is: NONE` |
| 4 | 4.4.1 | Hive 4.0.1, tắt metadata transformer | Như lần 3 |
| 5 | 4.4.1, chế độ catalog cũ (`use_local_catalog=false`) | Hive 4.0.1 | Như lần 3 |

Ngoài ra Presto 0.289 không dùng được Hive 4: `Invalid method name: 'get_table'` (Hive 4 đã bỏ API cũ).
Vì vậy không có một phiên bản Hive Metastore chung cho cả Presto lẫn Impala.

## Nguyên nhân (đọc mã Impala 4.4.1 và log metastore)

- Impala được build với Hive bản Cloudera (CDP), gọi các API chỉ có trong CDP / Hive 4: `get_database_req`,
  `get_dataconnectors`.
- Trước khi đọc, Impala kiểm tra trường `accessType` của bảng do metastore trả về.
  - Hàm kiểm tra là `MetastoreShim.hasTableCapability`: cần `accessType & 14 ≠ 0`, tức có quyền READ hoặc WRITE.
  - Hive 4 chỉ gán trường này khi client gửi danh sách capability.
- Log metastore cho thấy: lời gọi liệt kê bảng có gửi capability nên bảng được gán RW
  (`processor Impala4.4.1-RELEASE@catalogd ... accesstype is RW`). Nhưng lời gọi nạp chi tiết bảng không gửi
  (`Skipping translation for processor with null`), nên `accessType = 0` và Impala từ chối.

## Hiện trạng

- Cấu hình vẫn giữ trong `infra/docker-compose.yml` (profile `impala`, không bật mặc định), DDL ở
  `query/impala/`, script `scripts/impala_sql.py`. Muốn thử lại: `docker compose --profile impala up -d`.
- Chạy được Impala có lẽ cần cả bộ Cloudera (CDP / CDH) hoặc tự build Impala với Hive Apache. Việc này vượt
  quá phạm vi "mức tối thiểu".
- **Quyết định (18/12/2026):** đúng phương án dự phòng đã ghi trong bảng rủi ro của đề xuất, nhóm báo giảng viên
  và thay Impala bằng **Spark SQL** ở E7: Presto so với Spark SQL trên cùng bảng Hive. Cả hai đều có trong bài
  giảng (chương 4.6, chương 7), so cùng bộ truy vấn, có/không lọc phân vùng. Phần thử Impala giữ lại như một kết
  quả: hệ sinh thái Hadoop có ràng buộc phiên bản chặt giữa các thành phần dùng chung metastore.
