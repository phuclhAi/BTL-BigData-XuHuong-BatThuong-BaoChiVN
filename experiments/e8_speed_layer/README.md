# E8: Speed layer (Spark Structured Streaming)

Câu hỏi (đề xuất bản 2, mục 9; bài giảng chương 8):

1. Watermark bao nhiêu thì bỏ ít bài trễ mà state không phình?
2. Khoảng trigger ảnh hưởng thế nào tới độ trễ và chi phí mỗi micro-batch?
3. Speed layer phát hiện được bao nhiêu đợt bùng phát mà batch layer tìm ra, nhanh hơn bao nhiêu?

## Cách đo

- **Dữ liệu phát lại** ([`streaming/tools/make_replay.py`](../../streaming/tools/make_replay.py)): 24 giờ, từ 12:00
  17/12 tới 12:00 18/12 (có các sự kiện sáng 18/12), 2.103 bài. Thời điểm "đến" của mỗi bài =
  `published_at` + độ trễ thu thập lấy mẫu từ phân phối **thật** của crawler (bài lấy qua RSS khi crawler đã chạy
  ổn định; bỏ lần quét đầu gom tin cũ): p50 28 phút, p90 158 phút, p99 218 phút. Theo phân phối này 49% bài đến
  trễ hơn 30 phút, 22% trễ hơn 2 giờ, 0,4% trễ hơn 6 giờ.
- **Phát lại nhanh 100 lần** vào topic `replay_articles` (`replay_landing.py --speedup 100`): 24 giờ dữ liệu trong
  ~14,5 phút. Speed layer đọc topic này với checkpoint mới cho mỗi cấu hình.
- **Baseline** tính tới 17/12 (`07_burst.py --asof 2026-12-17`, 14 ngày 03–16/12), bảng riêng `term_baseline_e8`.
- **Đối chiếu batch**: 94 đợt (45 sự kiện) batch layer tìm ra trong cùng 24 giờ (`news.bursts`, layer `batch`).
- Mỗi cấu hình ghi số đo mỗi micro-batch ([`runs/`](runs/)); tổng hợp bằng
  [`summarize_e8.py`](summarize_e8.py) → `../results/e8_speed_layer.csv`, `../results/e8_thresholds.csv`.

```bash
bash experiments/e8_speed_layer/run_e8.sh          # 5 cấu hình, ~18 phút mỗi cấu hình
docker compose -f infra/docker-compose.yml --profile serving exec -T cassandra-client \
    python3 /opt/experiments/e8_speed_layer/summarize_e8.py
```

Môi trường: Spark 1 worker, executor 1 GB / 2 lõi, driver 768 MB; Cassandra 2/3 node (node 3 tắt để đủ RAM, ghi mức
`ONE` vẫn thành công, nhận bù qua hinted handoff khi bật lại); Flume tạm dừng (Kafka giữ dữ liệu, Flume đọc tiếp sau).

## Lưu ý khi đọc kết quả

- **Phát lại nhanh 100 lần làm watermark "lỏng" hơn danh nghĩa.** Watermark chỉ được cập nhật sau mỗi micro-batch.
  Một trigger 30 giây thật = 50 phút giả lập, nên một bài chỉ bị loại khi trễ hơn khoảng watermark + một chu kỳ
  trigger giả lập. Khi chạy trực tiếp (×1), trigger 30 giây = 30 giây, watermark đúng như đặt.
- **Độ trễ phát hiện** của một đợt = cảnh báo sớm nhất khớp đợt đó − giờ bắt đầu đợt (theo batch). Thời điểm cảnh
  báo = lúc bài mới nhất của cửa sổ "đến" + độ trễ đường ống. Cột `delay_min` nhân độ trễ đường ống lên 100 (thời
  gian giả lập); `delay_live_min` không nhân, tức ước lượng khi chạy trực tiếp.
