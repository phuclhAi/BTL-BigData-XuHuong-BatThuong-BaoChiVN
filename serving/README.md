# Serving layer

Hai loại NoSQL, mỗi loại một kiểu truy cập (mục 6.3 của [đề xuất bản 2](../docs/de-xuat/de-xuat-v2.md));
so sánh trực tiếp ở thực nghiệm E9.

| Thư mục | Hệ | Lưu gì | Truy vấn |
|---|---|---|---|
| `cassandra/` | Cassandra (column-family) | `term_hourly`, `top_terms`, `bursts`, `burst_articles`, `batch_watermark` | Chuỗi thời gian theo từ khóa, top từ khóa theo giờ |
| `elasticsearch/` | Elasticsearch (document) | Bài đã làm sạch + `tokens`, index `articles-YYYY.MM` (3 shard, 1 replica) | Tìm toàn văn, bài liên quan tới một đợt bùng phát; nguồn cho Kibana |

- Cassandra: keyspace `news`, RF = 3; speed layer ghi `ONE`, dashboard đọc `ONE` / `QUORUM` (E5).
- Hợp nhất view: batch view phủ tới mốc `batch_watermark`, realtime view chỉ giữ phần sau mốc (có TTL).
