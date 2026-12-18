# Truy vấn SQL

Hive Metastore lưu metadata (bảng, cột, phân vùng, vị trí trên HDFS); Presto (và Impala, Spark) đọc thẳng file
Parquet trên HDFS theo metadata đó. Bảng là EXTERNAL: xóa bảng không xóa dữ liệu, dữ liệu do batch layer quản lý.

| Thư mục | Nội dung |
|---|---|
| `hive/01_create_tables.sql` | Schema `hive.news`, bảng `news.articles` trên vùng clean, phân vùng `published_month` |
| `hive/02_sync_partitions.sql` | Đồng bộ phân vùng sau mỗi lần chạy `02_clean.py` |
| `presto/01_kiem_tra_du_lieu.sql` | Truy vấn mẫu: số bài theo ngày × báo, tỷ trọng chuyên mục, độ trễ thu thập, bài bị sửa, từ khóa theo ngày |
| `impala/` | DDL cho Impala. **Chưa chạy được**: Impala không tương thích Hive Metastore bản Apache, xem [docs/thu-cai-impala.md](../docs/thu-cai-impala.md) |

```bash
bash scripts/presto.sh --file /opt/query/hive/01_create_tables.sql     # một lần
bash scripts/presto.sh --file /opt/query/hive/02_sync_partitions.sql   # sau mỗi lần làm sạch
bash scripts/presto.sh --file /opt/query/presto/01_kiem_tra_du_lieu.sql
bash scripts/presto.sh --execute "SELECT count(*) FROM articles WHERE published_month = '2026-12'"
```

Luôn lọc theo `published_month` (cột phân vùng) để Presto chỉ đọc thư mục cần; lọc thêm `published_date` /
`published_ts` để Parquet bỏ qua row group (dữ liệu trong file đã sắp theo `published_ts`).
