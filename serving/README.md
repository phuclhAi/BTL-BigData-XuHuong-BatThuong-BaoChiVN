# Serving layer: Cassandra

Lưu batch view và realtime view, đọc nhanh theo khóa. Lý do chọn và mô hình dữ liệu: mục 6.3 của
[đề xuất bản 2](../docs/de-xuat/de-xuat-v2.md).

`cassandra/` chứa:

- `schema.cql`: keyspace `news` (RF = 3) và các bảng `term_hourly`, `top_terms`, `bursts`, `burst_articles`,
  `batch_watermark`.
- Ghi chú mức nhất quán: speed layer ghi `ONE`; dashboard đọc `ONE` hoặc `QUORUM` (thực nghiệm E5).

Hợp nhất view: batch view phủ tới mốc `batch_watermark`, realtime view chỉ giữ phần sau mốc (có TTL).
