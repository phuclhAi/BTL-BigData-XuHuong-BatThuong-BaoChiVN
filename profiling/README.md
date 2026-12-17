# Phân tích dữ liệu đầu vào

`profile_input.py` (Spark) đo các đặc trưng ở mục 3.2 của [đề xuất bản 2](../docs/de-xuat/de-xuat-v2.md) và ghi
CSV vào `results/<tên>/`:

| File | Nội dung |
|---|---|
| `volume_by_source.csv` | Số bản ghi, số bài, KB HTML / chữ trung bình, % dung lượng là HTML, số từ trung bình |
| `articles_per_day.csv` | Số bài theo ngày đăng × báo |
| `published_by_hour.csv` | Phân bố theo giờ trong ngày (velocity, cao điểm) |
| `crawl_lag_by_source.csv` | Độ trễ đăng → thu thập (p50/p90/p99/max, phút): quyết định watermark của speed layer |
| `extract_media_by_source.csv` | Cách trích xuất × loại trang (variety) |
| `categories_by_source.csv`, `category_values.csv` | Số chuyên mục khác nhau mỗi báo, giá trị cụ thể (để làm bảng ánh xạ) |
| `quality_by_source.csv` | % thiếu tác giả / tag / sapo / ngày đăng, % lỗi trích xuất, % bài ngắn |
| `changes_by_source.csv` | Số bài bị sửa, bị gỡ |
| `cross_source_same_title.csv` | Tiêu đề trùng giữa các báo (đo thô trùng lặp liên báo) |
| `summary.json` | Tổng hợp |

```bash
# dữ liệu trên HDFS (do Flume ghi)
MSYS_NO_PATHCONV=1 docker compose -f infra/docker-compose.yml exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /opt/project/profiling/profile_input.py \
  --input hdfs://namenode:8020/news/landing/articles --output /opt/project/profiling/results/latest

# hoặc file cục bộ của crawler
  --input file:///opt/project/ingestion/news-crawler/data/landing/articles
```

`results/` không đưa lên GitHub; chỉ commit bản chạy trên dữ liệu đủ lớn dùng cho báo cáo.
