# E4: Kafka: partition, `acks`, tắt broker, consumer group

Câu hỏi (đề xuất bản 2, mục 9; bài giảng chương 5):

1. Số partition và mức `acks` ảnh hưởng thế nào tới thông lượng và độ trễ ghi?
2. Tắt cứng một broker khi đang ghi thì mất hoặc trùng bao nhiêu bản ghi, tùy `acks` và idempotence?
3. Consumer group phân chia lại partition thế nào khi thêm consumer và khi một consumer chết?

## Cách đo

- **Cụm 3 broker riêng** (`kafka-e4-1..3`, profile `e4` trong [`infra/docker-compose.yml`](../../infra/docker-compose.yml)).
  - Kafka 3.9.1, chế độ KRaft: mỗi node vừa là broker vừa là controller.
  - Topic có replication factor 3, `min.insync.replicas` = 2. Mỗi broker có heap 256 MB.
  - Cụm dựng riêng để không phải tắt broker của Kafka chính, broker đang nhận dữ liệu thật từ crawler.
  - Cả 3 broker chạy chung một máy, chung một ổ đĩa và CPU, nên số tuyệt đối thấp hơn cụm thật. So sánh *tương đối*
    giữa các cấu hình vẫn có ý nghĩa.
- **Phần 1**:
  - `kafka-producer-perf-test` gửi 20.000 bản ghi × 10 KB, cỡ gần một bài báo HTML đã nén.
  - Không giới hạn tốc độ; `linger.ms` = 10, `batch.size` = 256 KB.
  - Lưới thử: 1 / 3 / 6 partition × `acks` 0 / 1 / all, chạy 3 lượt (`REPS=3`), lấy trung vị.
- **Phần 2**:
  - `kafka-verifiable-producer` gửi 40.000 số thứ tự ở 4.000 bản ghi/s, ghi lại từng ack thành công và từng lỗi.
  - 4 giây sau khi bắt đầu, **SIGKILL một broker đang làm leader** (không phải broker 1, nơi chạy producer).
  - Chờ producer xong, bật lại broker, chờ ISR đủ, rồi đọc toàn bộ topic để đối chiếu:
    - *mất* = đã nhận ack nhưng không có trong topic;
    - *trùng* = một số xuất hiện hơn một lần.
  - 4 cấu hình:
    - `acks=0`;
    - `acks=1`;
    - `acks=all` không idempotence ([`idem_off.properties`](idem_off.properties), `retries` tối đa);
    - `acks=all` có idempotence ([`idem_on.properties`](idem_on.properties)).
  - Với `acks` 0 và 1, `kafka-verifiable-producer` dùng mặc định `retries=0`, giống một ứng dụng không tự gửi lại.
- **Phần 3**:
  - Topic 6 partition; producer gửi 60.000 bản ghi ở ~1.000 bản ghi/s.
  - Bật consumer `c1`, `c2`, `c3` (cùng group `g1`), mỗi consumer cách nhau 12 s, rồi `kill -9 c1`.
  - Dòng thời gian lấy từ sự kiện `partitions_revoked` / `partitions_assigned` / `records_consumed` mà
    `kafka-verifiable-consumer` in ra.

```bash
bash experiments/e4_kafka/run_e4.sh              # ~10 phút; PARTS="1 2 3", REPS=3
python experiments/e4_kafka/analyze_e4.py        # -> ../results/e4_kafka.csv
```

Môi trường lúc đo (19/12/2026): Spark, Cassandra, Presto tắt; Kafka chính, HDFS và Flume vẫn chạy.

## Kết quả

Số liệu: [`../results/e4_kafka.csv`](../results/e4_kafka.csv); log gốc ở [`runs/`](runs/).

### 1. Thông lượng ghi (trung vị 3 lượt; trong ngoặc: nhỏ nhất – lớn nhất)

| Partition | `acks=0` MB/s | `acks=1` MB/s | `acks=all` MB/s | Trễ p50 `acks=1` | Trễ p50 `acks=all` |
|---|---|---|---|---|---|
| 1 | 63,1 (41,9–82,6) | 71,7 (53,1–87,2) | **40,0** (32,4–44,1) | 317 ms | 642 ms |
| 3 | 70,2 (55,3–73,1) | 65,8 (60,2–74,7) | **57,7** (39,8–62,3) | 34 ms | 369 ms |
| 6 | **86,2** (68,2–87,7) | 68,2 (61,7–76,4) | 47,2 (46,4–51,9) | 74 ms | 461 ms |

- **`acks=all` tốn nhiều nhất.**
  - Thông lượng thấp hơn `acks=1` từ 12% tới 44%. Trễ p50 cao gấp 2–10 lần.
  - Leader phải chờ đủ `min.insync.replicas` = 2 bản sao ghi xong mới trả ack.
  - Trên một máy, 3 broker còn tranh nhau cùng ổ đĩa, nên bản sao càng tốn kém.
- **Thêm partition tăng thông lượng.**
  - Từ 1 lên 6 partition, `acks=0` tăng từ 63 lên 86 MB/s.
  - Trễ p50 giảm mạnh, từ hàng trăm ms xuống vài chục ms, vì nhiều batch được gửi song song tới nhiều leader.
  - Lợi ích bão hòa sớm, vì 3 broker chung một ổ đĩa và CPU. Với `acks=all`, 6 partition còn chậm hơn 3 partition,
    vì số luồng sao chép tăng.
- **Kết quả nhiễu**: lượt đầu chạy khi JVM còn lạnh nên chậm hơn hẳn (khoảng min). Vì vậy dùng trung vị.
- Áp dụng vào project:
  - Crawler gửi khoảng 1–2 bài/s, tức dưới 0,1 MB/s, **thấp hơn rất nhiều** so với cả cấu hình chậm nhất.
  - Vì vậy `acks=all` cho topic `raw_articles` không làm nghẽn gì, mà đổi được độ bền (phần 2).
  - Chọn 6 partition để speed layer và Flume đọc song song được.

### 2. Tắt cứng broker leader khi đang ghi (40.000 bản ghi)

| Cấu hình | Ack thành công | Lỗi gửi | Có trong topic | Mất (đã ack) | Trùng |
|---|---|---|---|---|---|
| `acks=0` | 37.624 | **2.376** (`NetworkException: Disconnected`) | 37.624 | 0 | 0 |
| `acks=1` | 36.337 | **3.663** (`NetworkException: Disconnected`) | 36.337 | 0 | 0 |
| `acks=all`, không idempotence | **40.000** | 0 | 40.000 | 0 | 0 |
| `acks=all`, idempotence | **40.000** | 0 | 40.000 | 0 | 0 |

- **`acks=0` và `acks=1` (không gửi lại): ứng dụng mất 6–9% bản ghi.**
  - Mọi batch đang gửi tới broker bị tắt đều lỗi. Producer không thử lại, nên các bản ghi đó không bao giờ vào topic.
  - Nếu ứng dụng chỉ ghi log lỗi mà không gửi lại, đó là dữ liệu mất vĩnh viễn (*at-most-once*).
  - Với `acks=0`, producer còn không biết bản ghi đã tới broker hay chưa. Ở đây lỗi được báo chỉ vì kết nối TCP bị đứt.
- **`acks=all` + `retries`: không mất, không trùng.**
  - Producer gặp lỗi, cập nhật metadata, rồi gửi lại tới leader mới (một follower trong ISR được bầu lên trong
    vài trăm ms).
  - Bản ghi đã được ack thì đã nằm trên ≥ 2 bản sao, nên không mất khi leader chết.
- **Không quan sát thấy bản ghi đã ack bị mất với `acks=1`.**
  - Muốn mất, leader phải chết đúng lúc đã ack mà follower chưa kịp kéo bản ghi về. Trên cùng một máy, follower kéo
    về gần như tức thì, nên khoảng thời gian rủi ro này chỉ vài ms. Trong cụm thật, mạng chậm hoặc follower tụt
    lại thì khoảng này dài hơn.
- **Không quan sát thấy trùng khi tắt idempotence.**
  - Trùng chỉ xảy ra khi broker *đã ghi* nhưng producer không nhận được ack rồi gửi lại.
  - Với SIGKILL, các batch đang gửi dở trên leader cũ chưa được sao chép. Leader mới không có chúng, nên bản gửi lại
    không bị trùng.
  - Trùng dễ gặp hơn khi ack bị mất trên đường về, ví dụ do timeout mạng. Kafka 3.x bật idempotence mặc định chính
    là để chặn trường hợp này.
- Cấu hình của project:
  - Crawler ([`kafka_sink.py`](../../ingestion/kafka_producer/kafka_sink.py)) dùng kafka-python với `acks=all` và
    `retries=5`. Thư viện này không có producer idempotent.
  - Bản gửi lại có thể bị trùng, nhưng bước làm sạch (`02_clean`) đã khử trùng theo `article_id`.
  - Crawler còn ghi một bản sao file cục bộ để phát lại khi Kafka không nhận được (xem
    [sự cố 18/12](../../docs/su-co-2026-12-18.md)).
  - Kafka chính hiện chỉ có 1 broker (RF = 1) vì giới hạn RAM, nên ở đó `acks=all` chưa khác `acks=1`. Cấu hình 3
    broker của đề xuất (RF = 3, `min.insync.replicas` = 2) là cấu hình đã đo ở đây.

### 3. Consumer group (6 partition, 60.000 bản ghi)

| Thời điểm | Sự kiện | Phân chia partition |
|---|---|---|
| 02:02:28 | `c1` vào nhóm | c1: 0–5 |
| 02:02:43 | `c2` vào nhóm, chia lại trong **14 ms** | c1: 0,1,2 · c2: 3,4,5 |
| 02:02:56 | `c3` vào nhóm, chia lại trong **12–231 ms** | c1: 2,3 · c2: 4,5 · c3: 0,1 |
| 02:03:04,7 | **`kill -9 c1`** | partition 2, 3 không ai đọc |
| 02:03:35,3 | Coordinator hết chờ c1 (**30,5 s** ≈ `session.timeout.ms`), bắt đầu chia lại | |
| 02:03:38,2 | Chia lại xong (**2,9 s**) | c2: 3,4,5 · c3: 0,1,2 |

- Ba consumer đọc 26.224 + 20.416 + 13.360 = **60.000 bản ghi**, đúng bằng số bản ghi trong topic, không có trùng.
- **Thêm consumer thì chia lại gần như tức thì** (vài chục ms). Consumer cũ chủ động rời partition và commit offset
  trước khi nhường.
- **Consumer chết thì partition của nó "đứng" khoảng 33 giây.**
  - Coordinator chỉ biết c1 chết khi hết `session.timeout.ms`, ở đây 30 s, không nhận heartbeat.
  - Sau đó giao thức *eager* bắt mọi consumer bỏ hết partition rồi nhận lại, mất 2,9 s.
  - Trong 33 giây đó, partition 2 và 3 bị trễ (lag) tăng dần.
- **Không trùng** vì `kafka-verifiable-consumer` commit offset đồng bộ ngay sau mỗi lần `poll`. Chỉ batch cuối của c1
  (177 bản ghi, chưa kịp commit) mới có thể bị đọc lại. Lần chạy này c1 đã commit kịp.
  Khi dùng auto-commit 5 s, số bản ghi đọc lại có thể tới vài nghìn: *at-least-once*.
- Áp dụng vào project:
  - `alert_consumer.py` commit thủ công sau khi gửi cảnh báo xong (*at-least-once*). Nếu chết giữa chừng, có thể
    gửi lại cảnh báo cuối, nhưng không bỏ sót.
  - Spark Structured Streaming không dùng consumer group: offset nằm trong checkpoint, nên không bị pha chia lại
    30 s này.
