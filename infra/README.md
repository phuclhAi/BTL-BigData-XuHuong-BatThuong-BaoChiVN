# Hạ tầng

Cụm 3 node chạy bằng Docker Compose (mục 11.1 của đề xuất bản 2):

| Node | Dịch vụ |
|---|---|
| node 1 | NameNode, Kafka broker, Flume, Spark master, Hive Metastore, Presto coordinator, Cassandra |
| node 2 | DataNode, Kafka broker, Spark worker, Cassandra, Impala |
| node 3 | DataNode, Kafka broker, Spark worker, Cassandra, Elasticsearch, Kibana |

Cấu hình riêng đặt trong thư mục con (`hadoop/`, `kafka/`, `flume/`, `spark/`, `cassandra/`, `elasticsearch/`, `presto/`, `impala/`).

## Chạy cụm phát triển trên một máy

```bash
docker compose -f infra/docker-compose.yml up -d --build   # HDFS, Kafka, Flume, Spark
bash scripts/init_cluster.sh                                # tạo vùng dữ liệu HDFS + topic Kafka
docker compose -f infra/docker-compose.yml ps
docker compose -f infra/docker-compose.yml down             # dừng (dữ liệu giữ trong volume)
```

| Dịch vụ | Địa chỉ |
|---|---|
| NameNode Web UI (xem 3 DataNode, block) | http://localhost:9870 |
| Spark master UI | http://localhost:8085 |
| Kafka (từ máy host) | localhost:9092 |
| Presto Web UI / JDBC | http://localhost:8090 |
| Hive Metastore (thrift) | localhost:9083 |

Ghi chú cấu hình:

- HDFS:
  - 3 DataNode (`datanode`, `datanode2`, `datanode3`, dữ liệu ở `data/hdfs/datanode*` trên ổ D:);
    `dfs.replication=2`;
  - `heartbeat.recheck-interval=60 s`: DataNode bị coi là chết sau ~2,5 phút, thay vì 10,5 phút như mặc định (E3);
  - từ 18/12/2026 nâng từ 1 lên 2 bản sao bằng `hdfs dfs -setrep -R 2 /news`.
- Kafka: 1 broker, RF 1.
- Dữ liệu HDFS đi qua cơ chế chia sẻ thư mục Windows ↔ Docker Desktop, nên tốc độ đọc/ghi thấp và dao động
  (10–20 MB/s). Thực nghiệm chỉ nên so sánh trong cùng điều kiện.
- Flume (`flume/`): image tự build trên nền `apache/hadoop:3.4.1`. Phân vùng landing theo `crawled_at` trong bản
  ghi (không theo giờ nhận), file đang ghi có tiền tố `_` để Spark bỏ qua, đóng file khi đủ 128 MB / 1 giờ /
  10 phút không có bản ghi mới.
- Trên Windows (Git Bash) đặt `MSYS_NO_PATHCONV=1` khi truyền đường dẫn HDFS vào `docker compose exec`.
- Flume bị tắt đột ngột (crash, `docker kill`) để lại file đang ghi dở `_part-flume.*.tmp` không bao giờ được đóng.
  Chạy `bash scripts/recover_flume_orphans.sh` (thu hồi lease HDFS rồi đổi tên) trước các job batch. Dừng Flume
  đúng cách bằng `docker compose stop flume` để nó tự đóng file.

- Hive Metastore (`hive/`): `apache/hive:3.1.3`, chỉ chạy dịch vụ metastore; CSDL Derby nhúng trên volume
  `hive-metastore`. `start-metastore.sh` chỉ khởi tạo schema lần đầu, vì entrypoint gốc khởi tạo lại mỗi lần
  khởi động và lỗi từ lần thứ hai.
- Presto (`presto/`): `prestodb/presto:0.289`, 1 nút, heap 1 GB.
  - Catalog `hive` đọc Parquet theo tên cột.
  - Timestamp INT96 của Spark lưu theo UTC; container đặt `TZ=Asia/Ho_Chi_Minh` để hiển thị theo giờ Việt Nam.
  - Chạy truy vấn bằng `bash scripts/presto.sh --execute "..."`.

- Impala (profile `impala`, không bật mặc định): khởi động được nhưng không đọc được bảng, vì không tương
  thích API với Hive Metastore bản Apache. Chi tiết: [docs/thu-cai-impala.md](../docs/thu-cai-impala.md).
- Mạng Docker đặt tên `news-bigdata-net` (không có `_`). Hive client tra ngược DNS ra `<container>.<mạng>`
  rồi dựng URI thrift, và `_` làm URI không hợp lệ.

## Cấu hình Spark

`spark/spark-defaults.conf` được gắn vào cả spark-master và spark-worker:

- `spark.master`;
- `dfs.replication=1`: container Spark không đọc `hadoop/hadoop.env`. Thiếu dòng này, file Spark ghi có hệ số
  nhân bản 3 trên cụm 1 DataNode, và fsck báo thiếu bản sao;
- executor 2,5 GB;
- múi giờ Asia/Ho_Chi_Minh;
- `PYTHONPATH=/opt/project`, để executor import được `common/`.

File ghi trước khi có cấu hình này được sửa bằng `hdfs dfs -setrep -R 1 /news`.
