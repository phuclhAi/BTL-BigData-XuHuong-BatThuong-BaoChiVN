# Cảnh báo

Speed layer ghi mỗi đợt bùng phát vào topic Kafka `alerts` (1 partition, giữ 30 ngày, JSON). Consumer group
`alert-bot` ([`alert_consumer.py`](alert_consumer.py)) đọc topic đó:

- in cảnh báo ra màn hình và ghi thêm vào `data/alerts/alerts.jsonl`;
- nếu có biến môi trường `TELEGRAM_BOT_TOKEN` và `TELEGRAM_CHAT_ID` thì gửi thêm qua bot Telegram;
- commit offset sau khi xử lý xong (at-least-once): consumer chết giữa chừng thì lần sau đọc lại cảnh báo chưa xử lý;
- mặc định chỉ báo `layer = speed`, bỏ qua cảnh báo của các lần chạy thực nghiệm E8 (`layer = e8-...`).

```bash
.venv/Scripts/python alerting/alert_consumer.py                  # từ giờ trở đi
.venv/Scripts/python alerting/alert_consumer.py --from-beginning --layers ""   # đọc lại mọi cảnh báo
```

Ví dụ một dòng:

```text
BÙNG PHÁT: 'khởi_tố' 11 bài / 7 báo trong 1 giờ từ 18/12 08:00 (kỳ vọng 0.1, z = 10.87); báo đầu: tuoitre
```
