# Speed layer

Spark Structured Streaming đọc topic `raw_articles` trong Kafka:

- Tách từ, khử trùng lặp gần (MinHash) trong cửa sổ 48 giờ.
- Đếm từ khóa/chuyên mục theo cửa sổ trượt (1 giờ, 6 giờ), tính z-score so với baseline 14 ngày.
- Ghi realtime view vào Elasticsearch; đợt bùng phát ghi vào topic `alerts`.
