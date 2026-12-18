# Xu hướng và sự kiện bất thường trên báo chí Việt Nam

Bài tập lớn môn **Lưu trữ và xử lý dữ liệu lớn** (2026.1).

Hệ thống thu thập liên tục bài viết từ các báo điện tử Việt Nam, lưu trữ và xử lý theo **kiến trúc Lambda** để:

- **Xu hướng:** từ khóa, chuyên mục nào tăng hay giảm theo ngày, tuần, theo từng báo.
- **Sự kiện bất thường:** từ khóa đột ngột xuất hiện nhiều hơn hẳn mức bình thường trên nhiều báo cùng lúc (z-score), và báo nào đưa tin đầu tiên.

## Trọng tâm

Theo góp ý của giảng viên: tập trung **phân tích dữ liệu đầu vào, xử lý và tổ chức lưu trữ**; phần phân tích chỉ
dùng TF-IDF + thống kê (z-score), không nặng học máy.

- Đề xuất hiện hành: [docs/de-xuat/de-xuat-v2.md](docs/de-xuat/de-xuat-v2.md)
- Góp ý của giảng viên và cách xử lý: [docs/de-xuat/gop-y-giang-vien.md](docs/de-xuat/gop-y-giang-vien.md)
- Mỗi chương bài giảng ứng với phần nào: [docs/doi-chieu-bai-giang.md](docs/doi-chieu-bai-giang.md)
- Kiến trúc: [docs/kien-truc.md](docs/kien-truc.md)

## Cấu trúc thư mục

| Thư mục | Nội dung |
|---|---|
| [docs/](docs/) | Đề xuất, góp ý, đối chiếu bài giảng, kiến trúc, báo cáo, slide |
| [ingestion/news-crawler/](ingestion/news-crawler/) | Crawler báo điện tử (git submodule từ [VietCH57/news-crawler](https://github.com/VietCH57/news-crawler)) |
| [ingestion/kafka_producer/](ingestion/kafka_producer/) | `KafkaSink` đẩy bản ghi vào Kafka; phát lại dữ liệu lịch sử |
| [ingestion/flume/](ingestion/flume/) | Agent Flume: Kafka → HDFS landing |
| [infra/](infra/) | Docker Compose cho cụm 3 node: HDFS/YARN, Kafka, Flume, Spark, Hive Metastore, Presto, Cassandra, Elasticsearch (Impala: đã thử, không chạy được) |
| [profiling/](profiling/) | Phân tích dữ liệu đầu vào (volume, velocity, variety, chất lượng, trùng lặp) |
| [common/](common/) | Code dùng chung: schema bản ghi, tách từ tiếng Việt, stopwords |
| [batch/](batch/) | Batch layer: compaction, làm sạch, khử trùng lặp, TF-IDF (MapReduce + Spark), xu hướng, burst |
| [streaming/](streaming/) | Speed layer (Spark Structured Streaming) |
| [serving/](serving/) | Serving layer: Cassandra (chuỗi thời gian) và Elasticsearch (kho bài viết) |
| [query/](query/) | Bảng Hive external, Presto, Spark SQL |
| [dashboard/](dashboard/) | Kibana (thời gian thực), Tableau (lịch sử) |
| [experiments/](experiments/) | Thực nghiệm lưu trữ và xử lý E1–E9 |
| [alerting/](alerting/) | Cảnh báo bùng phát (tùy chọn) |
| [notebooks/](notebooks/), [scripts/](scripts/), [tests/](tests/) | EDA, script tiện ích, kiểm thử |
| [data/](data/) | Dữ liệu cục bộ (không đưa lên GitHub, trừ `data/sample/` nhỏ) |

## Bắt đầu

```bash
git clone --recurse-submodules <url-repo-này>
# nếu đã clone mà thiếu crawler:
git submodule update --init --recursive
```

Cách chạy crawler: xem [ingestion/news-crawler/README.md](ingestion/news-crawler/README.md).

## Kế hoạch (đề xuất bản 2, mục 11.2)

- [ ] Gửi đề xuất bản 2 cho giảng viên; hỏi lại ý comment `?` ở mục 1
- [x] Tuần 1–2: dựng cụm; crawler ghi vào Kafka; Flume Kafka → HDFS; phân tích dữ liệu đầu vào lần 1 (còn: thử cài Impala)
- [ ] Tuần 3–4: nạp dữ liệu crawl ngược ⏳; compaction ✅ (archive Parquet zstd), làm sạch ✅, phân vùng ✅; E1 ✅, E2 ✅; Hive Metastore ✅ + Presto ✅ + Impala ❌ ([lý do](docs/thu-cai-impala.md)); E3 ✅
- [x] Tuần 5–6: tách từ ✅; TF-IDF bằng MapReduce và Spark ✅; `term_hourly` ✅; Cassandra 3 node + batch view ✅; Elasticsearch ✅; E5 ✅, E6 ✅, E9 ✅ (máy hết RAM 2 lần, xem [sự cố 18/12](docs/su-co-2026-12-18.md))
- [x] Tuần 7–8: phát hiện bùng phát z-score ✅ (878 đợt → 524 sự kiện); speed layer ✅ + topic `alerts` ✅; hợp nhất view ✅; E4 ✅, E7 ✅ (Presto vs Spark SQL, Presto đọc Cassandra), E8 ✅
- [x] Tuần 9–10: Kibana ✅, Tableau (extract CSV) ✅; [đánh giá bùng phát](docs/danh-gia-bung-phat.md) ✅ (precision@20 = 95%); [báo cáo](docs/bao-cao/bao-cao.md) ✅; demo: xem [kịch bản demo](docs/demo.md)

## Nguồn dữ liệu và nguyên tắc

Dữ liệu chỉ dùng cho mục đích học tập. Crawler tuân theo robots.txt và giới hạn tốc độ của từng báo; không công bố lại toàn văn bài báo.
