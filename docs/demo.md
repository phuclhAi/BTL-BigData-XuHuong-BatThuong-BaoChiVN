# Kịch bản demo (~15 phút)

Máy chỉ có 16 GB RAM, nên demo đi **theo pha**: mỗi pha bật đúng các dịch vụ cần dùng.
- Các lệnh chạy từ thư mục gốc repo, trong Git Bash.
- Đặt trước `export MSYS_NO_PATHCONV=1` để đường dẫn trong `docker exec` không bị đổi.

```bash
DC="docker compose -f infra/docker-compose.yml"
```

## 0. Trước buổi demo

```bash
$DC up -d                                   # HDFS, Kafka, Flume, Spark (nền, ~2,5 GB)
$DC --profile serving up -d --wait elasticsearch
$DC --profile kibana up -d kibana           # http://localhost:5601/app/dashboards#/view/dash-news
```

## 1. Thu thập và lưu trữ (3 phút)

1. Dữ liệu đang chảy vào hệ thống:
   ```bash
   $DC exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group flume-hdfs
   ```
   Cột LAG xấp xỉ 0, tức Flume đọc kịp Kafka.
2. Cấu trúc các vùng trên HDFS, và đường đi landing → archive → clean → features → views:
   ```bash
   $DC exec -T namenode hdfs dfs -du -h /news
   ```
   Số đo từng vùng có ở [báo cáo mục 5](bao-cao/bao-cao.md).
3. Trình bày nhanh E1–E3 bằng bảng trong báo cáo: Parquet zstd nén 9,3 lần; compaction; tắt DataNode vẫn đọc được.

## 2. Dashboard (4 phút): Kibana

Mở `dash-news`:
- số bài theo ngày × báo (thấy rõ tháng 11 chỉ có 3–5 báo, nên baseline bùng phát phải dùng tỷ lệ);
- heatmap chuyên mục × giờ;
- top sự kiện bùng phát (vụ bắt giữ nhóm diễn viên ngày 18/12, nổ bình gas ngày 24/11, ...);
- tìm `tokens : bão` trong saved search.

## 3. Speed layer và hợp nhất view (4 phút)

ES và Kibana nên tắt trước pha này để đủ RAM: `$DC --profile serving --profile kibana stop kibana elasticsearch`.

```bash
$DC --profile serving up -d --wait cassandra1 cassandra2 cassandra-client
# phát lại 24 giờ dữ liệu nhanh x100 và chạy speed layer (z >= 4), xem cảnh báo
RUNS="wm2h_t30_z4" CASS=cassandra1,cassandra2 bash experiments/e8_speed_layer/run_e8.sh &
.venv/Scripts/python alerting/alert_consumer.py --layers ""   # lượt E8 ghi layer "e8-..."; mỗi cảnh báo một dòng
# view hợp nhất batch + realtime
$DC --profile serving exec -T cassandra-client python3 /opt/serving/merge_view.py kỷ_niệm \
    --from 2026-12-17T12:00 --to 2026-12-18T12:00 --watermark 2026-12-17T18:00 --compare --hosts cassandra1,cassandra2
```

Một lượt phát lại mất khoảng 15 phút. Nếu thời gian demo ngắn, chỉ cần cho xem `alert_consumer` nhận vài cảnh báo
đầu, rồi dừng lại và trình bày bảng E8.

## 4. Truy vấn SQL (2 phút)

```bash
$DC up -d hive-metastore presto
bash scripts/presto.sh --execute "SELECT event_terms, max(zscore) z, sum(n_articles) n FROM hive.news.bursts
  WHERE published_month = '2026-12' AND event_size >= 2 GROUP BY 1 ORDER BY z DESC LIMIT 10"
```

Sau đó trình bày E7: Presto và Spark SQL cho cùng kết quả; khi Presto đọc Cassandra, có khóa phân vùng thì chỉ đọc
81 dòng, không có khóa thì phải quét 1,36 triệu dòng.

## 5. Kết luận (2 phút)

Dùng bảng "Lựa chọn / Lý do" ở [báo cáo mục 14](bao-cao/bao-cao.md#14-kết-luận).
