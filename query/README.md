# Truy vấn SQL

- `hive/`: DDL bảng external trên các vùng Parquet ở HDFS, đăng ký vào Hive Metastore (dùng chung cho Presto và Impala).
- `presto/`: catalog `hive` và `cassandra`, truy vấn mẫu cho dashboard.
- `impala/`: chạy cùng bộ truy vấn trên bảng Hive để so sánh với Presto (E7). Mức tối thiểu; nếu không cài được thì chỉ dùng Presto.
