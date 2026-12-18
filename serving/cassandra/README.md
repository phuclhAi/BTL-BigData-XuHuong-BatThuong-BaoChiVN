# Cassandra: chuỗi thời gian theo khóa

Schema: [schema.cql](schema.cql). Keyspace `news`, `NetworkTopologyStrategy` RF = 3 trên 3 node (`cassandra1..3`,
profile `serving` trong `infra/docker-compose.yml`, heap 512 MB mỗi node, 16 vnode mỗi node).

| Bảng | Khóa chính | Truy vấn |
|---|---|---|
| `term_hourly` | `((term, month), hour, source)` | Chuỗi thời gian một từ trong tháng; `source = '_all'` là dòng gộp mọi báo |
| `top_terms` | `((day), hour, rank)` | Top từ khóa mỗi giờ của một ngày |
| `bursts` | `((day), detected_at, term, layer)` | Bùng phát trong ngày của cả hai tầng: `layer = 'batch'` (bước 07, kèm sự kiện) hoặc `'speed'` |
| `burst_articles` | `((term, day), published_at, article_id)` | Bài của một đợt bùng phát, báo đăng đầu tiên trước |
| `batch_watermark` | `(view_name)` | Mốc batch view đã phủ tới |
| `term_baseline` | `((term), hod)` | Baseline cho speed layer: tỷ lệ bài có từ theo giờ trong ngày, 14 ngày gần nhất, kèm idf |
| `term_hourly_rt` | `((term, month), hour)` | **Realtime view** theo giờ (speed layer), TTL 3 ngày |
| `trending_rt` | `((day), window_start, term)` | Từ đang tăng (z ≥ 1) theo cửa sổ trượt, TTL 3 ngày |

Realtime view có `default_time_to_live` 3 ngày: sau đó batch view đã phủ khoảng thời gian này, đúng nguyên tắc Lambda
"realtime view chỉ bù phần batch chưa tính". Truy vấn hợp nhất ([merge_view.py](merge_view.py)): giờ trước
`batch_watermark` đọc `term_hourly` (batch), từ mốc đó đọc `term_hourly_rt` (realtime).

Khóa phân vùng `(term, month)` giữ mỗi partition nhỏ: nhiều nhất 744 giờ × 11 dòng (10 báo và `_all`).
Nếu chỉ dùng `term` làm khóa, partition của các từ phổ biến sẽ lớn dần mãi.

```bash
DC="docker compose -f infra/docker-compose.yml --profile serving"
$DC up -d cassandra1 cassandra2 cassandra3 cassandra-client     # node 2, 3 chờ node trước "healthy" (~2-3 phút)
$DC exec -T cassandra1 nodetool status
$DC exec -T cassandra1 cqlsh -f /opt/serving/schema.cql
docker compose -f infra/docker-compose.yml exec -T spark-master /opt/spark/bin/spark-submit \
    --packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 /opt/project/batch/spark/08_export_cassandra.py
$DC exec -T cassandra1 cqlsh -e "SELECT hour, n_articles, n_sources FROM news.term_hourly
    WHERE term = 'bão' AND month = '2026-12' AND hour >= '2026-12-01' LIMIT 24"
```

```bash
$DC exec -T cassandra-client python3 /opt/serving/merge_view.py bão --from 2026-12-17 --to 2026-12-19
```

Thực nghiệm mức nhất quán và tắt node: [E5](../../experiments/e5_cassandra_cap/). Presto đọc Cassandra:
[E7](../../experiments/e7_presto_sparksql/).

Lần đẩy đầu (18/12/2026): `term_hourly` 1.359.923 dòng trong 366 s (~3.700 dòng/s, RF = 3, LOCAL_QUORUM, 4 lệnh
ghi song song), `top_terms` 17.536 dòng; watermark tới 16:00 ngày 18/12 (giờ VN). cqlsh hiển thị giờ theo UTC.

Bùng phát và baseline (18/12/2026, `08_export_cassandra.py --only bursts term_baseline`, executor 1 GB): `bursts` 878
dòng (9 s), `burst_articles` 6.750 dòng (6 s), `term_baseline` 103.044 dòng (80 s).
