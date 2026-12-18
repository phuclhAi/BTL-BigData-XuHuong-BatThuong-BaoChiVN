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
- **`agree`** = tỉ lệ cảnh báo khớp một đợt của batch (cùng từ, lệch ≤ 2 giờ). Cảnh báo không khớp phần lớn là
  cửa sổ trượt 15 phút vượt ngưỡng sát nút, còn khi gộp nguyên giờ thì batch không vượt. Chúng không hẳn là sai.

## Kết quả

Số liệu: [`../results/e8_speed_layer.csv`](../results/e8_speed_layer.csv). Cột "trễ (đường ống)" là thời gian thật
từ lúc bài vào Kafka tới lúc cửa sổ chứa bài được ghi ra Cassandra. Cột "phát hiện" là `delay_live_min`.

| Cấu hình | Bài bị loại (trễ) | State tối đa | Thời gian 1 batch p50 / p95 | Trễ đường ống p50 / p95 | Cảnh báo | Recall đợt | Recall sự kiện | Khớp batch | Phát hiện p50 / p95 |
|---|---|---|---|---|---|---|---|---|---|
| WM 30 phút, trigger 30 s | **22,4%** | 11.286 dòng, 6,4 MB | 4,1 / 27,0 s | 17,6 / 92,7 s | 104 | 60,6% | 51,1% | 55,8% | 77 / 154 phút |
| **WM 2 giờ, trigger 30 s** | 1,1% | 21.105 dòng, 9,5 MB | 4,8 / 8,6 s | 19,1 / 36,2 s | 176 | **87,2%** | **84,4%** | 47,2% | 110 / 200 phút |
| WM 6 giờ, trigger 30 s | 0,4% | **47.252 dòng, 29,1 MB** | 4,5 / 6,6 s | 17,7 / 34,1 s | 171 | 86,2% | 84,4% | 48,0% | 90 / 199 phút |
| WM 2 giờ, trigger 10 s | 10,0% | 17.314 dòng, 7,2 MB | 3,8 / 5,5 s | **8,2 / 14,5 s** | 152 | 78,7% | 73,3% | 49,3% | 76 / 179 phút |
| WM 2 giờ, trigger 120 s | 0,4% | 38.758 dòng, 19,3 MB | **11,9 / 15,2 s** | 60,0 / 128,0 s | 170 | 88,3% | 84,4% | 50,0% | 136 / 217 phút |
| WM 2 giờ, trigger 30 s, **z ≥ 4** | 1,0% | 21.981 dòng, 11,7 MB | 4,8 / 7,8 s | 18,5 / 36,0 s | **128** | 83,0% | 80,0% | **61,7%** | 91 / 208 phút |

Ngưỡng lọc lại trên lượt `wm2h_t30` ([`../results/e8_thresholds.csv`](../results/e8_thresholds.csv); lọc sau
cooldown nên recall thấp hơn chạy thật, ví dụ z ≥ 4: lọc lại 76,6%, chạy thật 83,0%):

| z ≥ | n ≥ 5 | n ≥ 6 | n ≥ 8 |
|---|---|---|---|
| 3 | 176 cảnh báo · recall 87,2% · khớp 47,2% | 60 · 41,5% · 65,0% | 9 · 8,5% · 88,9% |
| 4 | 126 · 76,6% · 57,9% | 46 · 39,4% · 80,4% | 8 · 8,5% · 100% |
| 5 | 44 · 37,2% · 79,5% | 36 · 34,0% · 88,9% | 7 · 7,4% · 100% |

### Trả lời câu hỏi

1. **Watermark 2 giờ là điểm gãy.**
   - Từ 30 phút lên 2 giờ: bài bị loại giảm từ 22,4% xuống 1,1%, recall tăng từ 61% lên 87%, state chỉ gấp đôi.
   - Từ 2 giờ lên 6 giờ: recall không tăng thêm (86%), nhưng state gấp 2,2 lần (47 nghìn dòng, 29 MB).
   - Watermark ngắn làm mất bài trễ. Bài trễ thường là bài của **các báo chậm**, nên mất bài trễ làm thiếu nguồn
     và đợt không đạt điều kiện ≥ 3 báo.
   - Watermark nên xấp xỉ p95–p99 độ trễ thu thập (158–218 phút). Không nên đặt theo p50.
2. **Trigger: đánh đổi giữa độ trễ đường ống và chi phí cố định mỗi batch.**
   - Mỗi micro-batch tốn ~3,5–4 s cố định: lập kế hoạch, ghi Cassandra, so baseline trên driver.
   - Trigger 10 s: độ trễ đường ống còn 8 s, nhưng 84 batch (gấp 3 lần) và Spark gần như bận liên tục.
   - Trigger 120 s: ít batch, nhưng mỗi batch 12 s, độ trễ đường ống 1–2 phút, state lớn hơn (dồn nhiều cửa sổ chưa
     đóng).
   - Ở ×100, trigger ngắn còn làm watermark cập nhật dày hơn nên bỏ nhiều bài hơn (10% so với 1%). Đây là hiệu ứng
     của việc phát lại nhanh (xem lưu ý). Khi chạy trực tiếp, chọn trigger 30 s là hợp lý.
3. **Speed layer tìm lại 84% sự kiện của batch layer, sau khoảng 1,5 giờ.**
   - Độ trễ phát hiện p50 ~90–110 phút gần như **không do Spark**: đường ống chỉ thêm 8–60 s. Phần lớn đến từ:
     - độ trễ thu thập: RSS trễ p50 28 phút;
     - thời gian tích đủ ≥ 5 bài từ ≥ 3 báo;
     - cách tính mốc: giờ bắt đầu đợt của batch là đầu giờ (làm tròn xuống).
   - Batch layer chỉ thấy đợt sau lần chạy hằng ngày, tức trễ trung bình nửa ngày hoặc hơn. Đây đúng là vai trò của
     speed layer trong kiến trúc Lambda: đổi một chút độ chính xác lấy độ tươi.
   - Ngưỡng z ≥ 4 giảm 27% cảnh báo (176 → 128) và tăng tỉ lệ khớp batch từ 47% lên 62%, recall chỉ giảm 4 điểm.
     Đây là cấu hình khuyến nghị cho topic `alerts`. Nâng n ≥ 6 thì recall giảm mạnh (còn ~40%), vì phần lớn đợt
     trong ngày chỉ có 5–6 bài.
