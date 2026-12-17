# Xu hướng và sự kiện bất thường trên báo chí Việt Nam

Bài tập lớn môn **Lưu trữ và xử lý dữ liệu lớn** (2026.1).

Hệ thống thu thập liên tục bài viết từ các báo điện tử Việt Nam, lưu trữ và xử lý theo **kiến trúc Lambda** để:

- **Xu hướng (trends):** từ khóa, chủ đề, thực thể (người, tổ chức, địa danh) được nhắc nhiều theo ngày/tuần, theo báo, theo chuyên mục.
- **Sự kiện bất thường (anomalies):** phát hiện các đợt tăng đột biến lượng bài về một chủ đề/thực thể so với mức nền, bài bị gỡ hoặc bị sửa nhiều lần, một báo đăng dồn dập bất thường.

## Kiến trúc

Kiến trúc Lambda theo sơ đồ môn học; chi tiết ở [docs/kien-truc.md](docs/kien-truc.md).

![Kiến trúc Lambda](docs/de-xuat/kien-truc-lambda.png)

Theo góp ý của giảng viên, trọng tâm là **tổ chức lưu trữ và xử lý**; phân tích chỉ dùng một phương pháp
(TF-IDF), không ưu tiên topic modeling. Xem [docs/de-xuat/gop-y-giang-vien.md](docs/de-xuat/gop-y-giang-vien.md).

## Cấu trúc thư mục

| Thư mục | Nội dung |
|---|---|
| [docs/](docs/) | Đề xuất, góp ý của giảng viên, kiến trúc, báo cáo, slide |
| [ingestion/news-crawler/](ingestion/news-crawler/) | Crawler báo điện tử (git submodule từ [VietCH57/news-crawler](https://github.com/VietCH57/news-crawler)) |
| [ingestion/kafka_producer/](ingestion/kafka_producer/) | `KafkaSink` đẩy bản tin vào Kafka; phát lại dữ liệu lịch sử |
| [ingestion/flume/](ingestion/flume/) | Agent Flume: Kafka → HDFS |
| [infra/](infra/) | Docker Compose cho cụm 3 node: Hadoop, Kafka, Spark, Hive, Impala, Elasticsearch, Kibana |
| [common/](common/) | Code dùng chung: schema bản tin, tách từ tiếng Việt, stopwords |
| [batch/](batch/) | Batch layer: job MapReduce (Java) và Spark trên HDFS |
| [streaming/](streaming/) | Speed layer: Spark Structured Streaming |
| [serving/](serving/) | Serving layer: mapping và index Elasticsearch |
| [query/](query/) | Hive, Impala, Spark SQL |
| [analysis/](analysis/) | Matlab, Radoop |
| [dashboard/](dashboard/) | Kibana (thời gian thực), Tableau (lịch sử) |
| [alerting/](alerting/) | Cảnh báo bùng phát qua bot Telegram, vòng phản hồi |
| [notebooks/](notebooks/) | Khám phá dữ liệu (EDA), thử thuật toán |
| [scripts/](scripts/) | Script tiện ích: khởi động cụm, nạp dữ liệu, chạy job |
| [tests/](tests/) | Kiểm thử |
| [data/](data/) | Dữ liệu cục bộ (không đưa lên GitHub, trừ `data/sample/` nhỏ) |

## Bắt đầu

```bash
git clone --recurse-submodules <url-repo-này>
# nếu đã clone mà thiếu crawler:
git submodule update --init --recursive
```

Cách chạy crawler: xem [ingestion/news-crawler/README.md](ingestion/news-crawler/README.md).

## Kế hoạch (theo đề xuất, mục 8.2)

- [ ] Sửa đề xuất theo góp ý của giảng viên; hỏi lại cô ý comment `?` ở mục 1
- [ ] Tuần 1–2: crawler chạy ổn định, dựng cụm Hadoop + Kafka, `KafkaSink`, Flume ghi xuống HDFS
- [ ] Tuần 3–4: crawl ngược, tiền xử lý, job MapReduce, bảng Hive/Impala, batch view đầu tiên
- [ ] Tuần 5–6: Spark Streaming, khử trùng lặp, burst detection, Elasticsearch
- [ ] Tuần 7–8: phân cụm sự kiện, Matlab, Radoop, đánh giá
- [ ] Tuần 9–10: Kibana, Tableau, bot Telegram, kiểm thử, báo cáo, demo

## Nguồn dữ liệu và nguyên tắc

Dữ liệu chỉ dùng cho mục đích học tập. Crawler tuân theo robots.txt và giới hạn tốc độ của từng báo; không công bố lại toàn văn bài báo.
