# Truy vấn

Bảng external trên Parquet ở HDFS, dùng chung metastore:

- `hive/`: DDL tạo bảng external, truy vấn lịch sử bằng SQL.
- `impala/`: truy vấn tương tác nhanh, nguồn dữ liệu cho Tableau.
- `spark-sql/`: truy vấn chuẩn bị dữ liệu cho phân tích.
