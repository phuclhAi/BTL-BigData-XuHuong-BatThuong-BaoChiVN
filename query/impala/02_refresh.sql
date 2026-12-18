-- Chạy sau mỗi lần 02_clean.py (ghi đè toàn bộ file): thêm phân vùng mới và nạp lại danh sách file.
ALTER TABLE news.articles RECOVER PARTITIONS;
REFRESH news.articles;
