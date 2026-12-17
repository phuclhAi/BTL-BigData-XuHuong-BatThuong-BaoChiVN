# Phân tích dữ liệu đầu vào

Job Spark (và notebook) đo các đặc trưng ở mục 3.2 của [đề xuất bản 2](../docs/de-xuat/de-xuat-v2.md):

- Volume: bài/ngày theo báo, byte/bản ghi, tỷ lệ dung lượng HTML.
- Velocity: phân bố theo giờ, độ trễ `crawled_at − published_at`.
- Variety: `extract_method`, `media_type`, số giá trị `category_raw` mỗi báo.
- Chất lượng: tỷ lệ thiếu `author` / `tags` / `sapo`, `parse_ok = false`, `is_short`.
- Thay đổi: tỷ lệ `version_no > 1`, `is_removed`.
- Trùng lặp trong cùng báo và giữa các báo.

Kết quả (bảng, biểu đồ) lưu ở `results/` và đưa vào báo cáo. Có thể bắt đầu bằng công cụ sẵn của crawler:
`python -m crawler stats`, `python tools/review_extraction.py --summary`.
