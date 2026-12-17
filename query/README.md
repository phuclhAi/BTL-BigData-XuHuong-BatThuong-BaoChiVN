# Truy vấn SQL

- `hive/`: DDL bảng external trên các vùng Parquet ở HDFS (clean, features, views), đăng ký vào Hive Metastore.
- `presto/`: cấu hình catalog (connector `hive` và `cassandra`) và các truy vấn mẫu cho dashboard, thực nghiệm E7.
