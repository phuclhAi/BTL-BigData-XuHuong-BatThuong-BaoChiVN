# Speed layer: Spark Structured Streaming

[`jobs/speed_layer.py`](jobs/speed_layer.py) đọc topic `raw_articles` (đề xuất bản 2, mục 7.2):

```text
Kafka raw_articles ─► parse JSON (bỏ HTML) ─► watermark trên published_at ─► khử trùng article_id
   ─► tách từ tiêu đề + sapo (cùng hàm common/tokenize_vi với batch) ─► cửa sổ trượt 1 giờ, bước 15 phút:
      số bài + các báo theo từ (từ giả "_total" = tổng số bài của cửa sổ)
   ─► foreachBatch, output mode update:
        z-score so với baseline (Cassandra term_baseline, nạp vào bộ nhớ driver; không đọc HDFS trong luồng)
        Cassandra term_hourly_rt   realtime view theo giờ (cửa sổ bắt đầu ở phút 00), TTL 3 ngày
        Cassandra trending_rt      từ đang tăng (z >= 1), dashboard đọc cửa sổ mới nhất
        Cassandra bursts + Kafka alerts   bùng phát (layer = 'speed')
```

- **Z-score giống batch** (`batch/spark/07_burst.py`): `z = (x − N·mean_p) / max(N·std_p, √(N·mean_p), 1)`, với N là
  tổng số bài của cửa sổ, mean_p / std_p là tỷ lệ bài có từ đó cùng giờ trong ngày của 14 ngày trước. Bùng phát khi
  z ≥ 3, ≥ 5 bài, ≥ 3 báo, từ đặc trưng (idf ≥ 2,5). Mỗi từ cảnh báo tối đa một lần trong 3 giờ.
- **Watermark** mặc định 2 giờ: bài đến trễ hơn chỉ batch layer tính. Lựa chọn này dựa trên E8.
- **Exactly-once phía đếm**: checkpoint trên HDFS (`/news/checkpoints/speed_layer`), Cassandra ghi theo khóa
  chính (upsert) nên micro-batch chạy lại sau sự cố ghi đè đúng giá trị cũ. Cảnh báo Kafka là at-least-once.
- Ghi Cassandra mức `ONE`: speed layer không dừng khi một node hỏng (E5).
- Không có `foreachBatch` sang Elasticsearch: bài mới vào ES ở batch hằng ngày (`09_index_es.py`), để speed
  layer vừa RAM của máy.

## Chạy

```bash
export MSYS_NO_PATHCONV=1
PKG=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1
docker compose -f infra/docker-compose.yml exec -T spark-master /opt/spark/bin/spark-submit \
    --conf spark.executor.memory=1g --conf spark.cores.max=2 --driver-memory 768m --packages $PKG \
    /opt/project/streaming/jobs/speed_layer.py                      # topic raw_articles, chạy liên tục
```

Cần trước: Cassandra (`--profile serving`), bảng `term_baseline` (`07_burst.py` rồi
`08_export_cassandra.py --only term_baseline`).

### Phát lại ×100 (demo velocity, E8)

```bash
# 1. Bộ dữ liệu phát lại: bài trong vùng clean, thời điểm "đến" = published_at + độ trễ thu thập lấy mẫu từ
#    phân phối RSS thật (p50 ~28 phút, p90 ~2,6 giờ khi crawler chạy ổn định)
$SUBMIT /opt/project/streaming/tools/make_replay.py --start 2026-12-17T12:00 --end 2026-12-18T12:00
# 2. Speed layer đọc topic replay_articles (Flume không đọc topic này: bản phát lại không vào master dataset)
$SUBMIT --packages $PKG /opt/project/streaming/jobs/speed_layer.py --topic replay_articles --speed 100
# 3. Gửi vào Kafka theo nhịp crawled_at, nhanh 100 lần (24 giờ dữ liệu trong ~15 phút)
.venv/Scripts/python ingestion/kafka_producer/replay_landing.py \
    data/replay/replay_20261217T1200_20261218T1200.jsonl.gz --topic replay_articles --speedup 100
```

Kết quả đo: [experiments/e8_speed_layer](../experiments/e8_speed_layer/).

## Hợp nhất view (Lambda)

Batch view (`term_hourly`, tới `batch_watermark`) + realtime view (`term_hourly_rt`, sau mốc đó):
[`serving/cassandra/merge_view.py`](../serving/cassandra/merge_view.py).

```bash
docker compose -f infra/docker-compose.yml --profile serving exec -T cassandra-client \
    python3 /opt/serving/merge_view.py bão --from 2026-12-17 --to 2026-12-19
```

Việc ghi dữ liệu thô xuống HDFS do Flume đảm nhận (`ingestion/flume/`).
