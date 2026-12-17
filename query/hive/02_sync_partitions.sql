-- Chạy sau mỗi lần 02_clean.py: thêm phân vùng (tháng) mới, bỏ phân vùng không còn thư mục.
CALL hive.system.sync_partition_metadata('news', 'articles', 'FULL');
