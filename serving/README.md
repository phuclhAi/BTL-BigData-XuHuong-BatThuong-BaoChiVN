# Serving layer: Elasticsearch

Hợp nhất batch view và realtime view; khi batch view mới hoàn thành, realtime view tương ứng được xóa.

`elasticsearch/` chứa mapping và template index:

- `articles-YYYY.MM.DD`: bài viết, tìm kiếm toàn văn tiếng Việt
- `batch-trends`, `realtime-trends`: số liệu xu hướng theo từ khóa/chuyên mục
- `bursts`: các đợt bùng phát phát hiện được
