# Speed layer

Job Spark Structured Streaming đọc topic `articles` trong Kafka:

- Đếm từ khóa/thực thể theo cửa sổ trượt (ví dụ 1 giờ, trượt 15 phút).
- So với mức nền lấy từ batch view để gắn cờ đột biến.
- Ghi realtime view sang serving layer.
