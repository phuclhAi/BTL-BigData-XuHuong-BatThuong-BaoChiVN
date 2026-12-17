# Xu hướng và sự kiện bất thường trên báo chí Việt Nam

Bài tập lớn môn **Lưu trữ và xử lý dữ liệu lớn** (2026.1).

Hệ thống thu thập liên tục bài viết từ các báo điện tử Việt Nam, lưu trữ và xử lý theo **kiến trúc Lambda** để:

- **Xu hướng (trends):** từ khóa, chủ đề, thực thể (người, tổ chức, địa danh) được nhắc nhiều theo ngày/tuần, theo báo, theo chuyên mục.
- **Sự kiện bất thường (anomalies):** phát hiện các đợt tăng đột biến lượng bài về một chủ đề/thực thể so với mức nền, bài bị gỡ hoặc bị sửa nhiều lần, một báo đăng dồn dập bất thường.

## Kiến trúc

```text
 Báo điện tử (RSS, sitemap)
          │
          ▼
 ingestion/news-crawler ──► ingestion/kafka_producer ──► Kafka (topic: articles)
                                                         │
                         ┌───────────────────────────────┴──────────────────────┐
                         ▼                                                      ▼
              BATCH LAYER (batch/)                                SPEED LAYER (streaming/)
       HDFS (landing → clean → features)                     Spark Structured Streaming
       Spark: làm sạch, tách từ, xu hướng,                   đếm từ khóa theo cửa sổ thời gian,
       chủ đề, phát hiện bất thường trên lịch sử             cảnh báo đột biến gần thời gian thực
                         │                                                      │
                         └──────────────────────┬───────────────────────────────┘
                                                ▼
                                   SERVING LAYER (serving/)
                              NoSQL (batch view + realtime view)
                                  API + dashboard trực quan
```

## Cấu trúc thư mục

| Thư mục | Nội dung |
|---|---|
| [docs/](docs/) | Đề xuất đề tài, góp ý của giảng viên, thiết kế kiến trúc, báo cáo, slide |
| [ingestion/news-crawler/](ingestion/news-crawler/) | Crawler báo điện tử (git submodule từ [VietCH57/news-crawler](https://github.com/VietCH57/news-crawler)) |
| [ingestion/kafka_producer/](ingestion/kafka_producer/) | Đẩy bản tin từ crawler vào Kafka; nạp dữ liệu đã crawl lên HDFS |
| [infra/](infra/) | Docker Compose và cấu hình cụm: Kafka, HDFS, Spark, NoSQL |
| [common/](common/) | Code dùng chung: schema bản tin, tách từ tiếng Việt, stopwords |
| [batch/](batch/) | Batch layer: các job Spark chạy trên HDFS |
| [streaming/](streaming/) | Speed layer: job Spark Structured Streaming đọc từ Kafka |
| [serving/](serving/) | Serving layer: schema NoSQL, API, dashboard |
| [notebooks/](notebooks/) | Khám phá dữ liệu (EDA), thử nghiệm thuật toán |
| [scripts/](scripts/) | Script tiện ích: khởi động cụm, nạp dữ liệu, chạy job |
| [tests/](tests/) | Kiểm thử cho `common/`, `batch/`, `streaming/` |
| [data/](data/) | Dữ liệu cục bộ (không đưa lên GitHub, trừ `data/sample/` nhỏ) |

## Bắt đầu

```bash
git clone --recurse-submodules <url-repo-này>
# nếu đã clone mà thiếu crawler:
git submodule update --init --recursive
```

Cách chạy crawler: xem [ingestion/news-crawler/README.md](ingestion/news-crawler/README.md).

## Kế hoạch

- [ ] Chốt phạm vi theo góp ý của giảng viên ([docs/de-xuat/](docs/de-xuat/))
- [ ] Chạy crawler liên tục + crawl ngược 6 tháng làm dữ liệu lịch sử
- [ ] Dựng cụm Kafka + HDFS + Spark bằng Docker Compose
- [ ] KafkaSink cho crawler, nạp dữ liệu landing lên HDFS
- [ ] Batch: làm sạch, khử trùng lặp phiên bản bài, tách từ tiếng Việt
- [ ] Batch: xu hướng từ khóa/thực thể/chủ đề theo thời gian
- [ ] Batch: phát hiện bất thường (z-score / mức nền theo mùa)
- [ ] Streaming: đếm theo cửa sổ trượt, cảnh báo đột biến
- [ ] Serving: lưu view vào NoSQL, dashboard
- [ ] Đánh giá, báo cáo, slide

## Nguồn dữ liệu và nguyên tắc

Dữ liệu chỉ dùng cho mục đích học tập. Crawler tuân theo robots.txt và giới hạn tốc độ của từng báo; không công bố lại toàn văn bài báo.
