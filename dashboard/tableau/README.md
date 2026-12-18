# Tableau

Tableau đọc **batch view** qua Presto (cùng bảng Hive mà E7 dùng). Hai cách:

## 1. Tableau Desktop → Presto (dữ liệu sống)

1. Bật Hive Metastore và Presto: `docker compose -f infra/docker-compose.yml up -d hive-metastore presto`.
2. Tableau Desktop → *Connect* → *Presto*: Server `localhost`, Port `8090`, Catalog `hive`, Schema `news`,
   Authentication *Username* (gõ tên bất kỳ), không SSL.
3. Bảng: `articles` (bài đã làm sạch), `term_hourly_all` (từ khóa × giờ), `bursts` (bùng phát), `tfidf`.
   Luôn đặt bộ lọc `published_month` (cột phân vùng) để Presto chỉ đọc thư mục cần (E2, E7).

## 2. Tableau Public → CSV

`bash dashboard/tableau/export_extracts.sh` xuất 4 file vào `extracts/`:

| File | Nội dung | Gợi ý trang |
|---|---|---|
| `articles_day_source.csv` | Số bài theo ngày × báo × chuyên mục | Cột chồng theo ngày, màu theo báo; tỷ trọng chuyên mục |
| `category_hour.csv` | Số bài theo chuyên mục × giờ trong ngày × thứ | Heatmap chuyên mục × giờ |
| `term_daily.csv` | Số bài theo từ khóa × ngày (≥ 5 bài) | Timeline một từ khóa (tham số chọn từ), đánh dấu ngày bùng phát |
| `bursts.csv` | Đợt bùng phát, sự kiện | Bảng sự kiện theo z; lọc `event_size >= 2` (xem `docs/danh-gia-bung-phat.md`) |

Timeline có đánh dấu bùng phát: nối `term_daily` với `bursts` theo `term` và ngày (`day`), đặt `zscore` làm nhãn.
