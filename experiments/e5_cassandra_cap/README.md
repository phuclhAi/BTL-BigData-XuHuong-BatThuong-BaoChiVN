# E5. Cassandra: mức nhất quán và tắt node

Câu hỏi: với RF = 3, mỗi mức nhất quán (ONE / QUORUM / ALL) chịu được mất bao nhiêu node? Đánh đổi độ trễ
ra sao? Node hỏng quay lại thì dữ liệu bị lỡ được bù thế nào? (bài giảng chương 4.2: CAP; chương 4.3: Dynamo,
quorum R + W > N, hinted handoff)

## Cách đo

- Cụm 3 node `cassandra1..3` (Cassandra 4.1, heap 512 MB, 16 vnode mỗi node), keyspace `news` có
  `NetworkTopologyStrategy`, RF = 3.
- Client chạy ở container riêng `cassandra-client`, dùng driver Python 3.25 với `TokenAwarePolicy`. Client
  **không thử lại** khi lỗi, để thấy đúng lỗi do mức nhất quán gây ra.
- Mỗi pha ghi rồi đọc 1.000 khóa riêng cho từng mức, tuần tự, timeout 5 s mỗi lệnh.

| Pha | Trạng thái |
|---|---|
| `all_up` | 3/3 node sống |
| `one_down` | `docker kill cassandra3` (hỏng đột ngột), chờ cassandra1 thấy DN |
| `two_down` | giết thêm cassandra2 |
| `recovered` | `docker start` lại 2 node; đo thời gian về UN, thời gian phát lại hint; đọc ALL các khóa đã ghi lúc thiếu node |

```bash
bash experiments/e5_cassandra_cap/run_e5.sh            # từ thư mục gốc project (Git Bash); N=1000
```

Số đo nằm ở `../results/e5_cassandra_cap.csv`; log ở `../results/e5_cassandra_cap_<thời điểm>.log`.

## Kết quả (18/12/2026, lần chạy 16:55)

Số thao tác thành công trên 1.000 và độ trễ p50 / p99 (ms):

| Pha | | ONE | QUORUM | ALL |
|---|---|---|---|---|
| 3/3 sống | ghi | 1000 · 2,1 / 3,3 | 1000 · 4,0 / 8,5 | 1000 · 2,6 / 4,5 |
| | đọc | 1000 · 2,2 / 4,0 | 1000 · 4,2 / 11,7 | 1000 · 3,0 / 5,1 |
| 2/3 sống | ghi | 1000 · 1,0 / 2,4 | 1000 · 1,5 / 3,3 | **0** (Unavailable) |
| | đọc | 1000 · 2,7 / 5,4 | 1000 · 2,1 / 4,4 | **0** (Unavailable) |
| 1/3 sống | ghi | 1000 · 0,5 / 1,7 | **0** (Unavailable) | **0** (Unavailable) |
| | đọc | 1000 · 0,8 / 2,6 | **0** (Unavailable) | **0** (Unavailable) |
| Bật lại 3/3 | ghi | 1000 · 3,1 / 7,9 | 1000 · 4,3 / 8,8 | 1000 · 3,2 / 5,6 |
| | đọc | 1000 · 3,2 / 7,2 | 1000 · 4,4 / 9,8 | 1000 · 3,5 / 6,1 |

| Sự kiện | Thời gian |
|---|---|
| cassandra1 coi node vừa bị giết là DN (gossip, phi accrual failure detector) | 18,5 s và 21,6 s |
| 2 node bật lại tới khi vòng về UN UN UN | 24,6 s |
| Phát lại xong hint, tính từ lúc bật lại | 44,1 s; log: cassandra1 phát 2 file hint, cassandra2 phát 1 file |
| Đọc ALL các khóa đã ghi lúc thiếu cassandra3 | ghi bằng ONE: 1000/1000 có dữ liệu; QUORUM: 1000/1000; ALL: 0 (vì lúc đó ghi đã lỗi) |

Lần chạy trước đó (16:52) cho kết quả giống hệt về số thao tác thành công/lỗi; độ trễ chênh trong khoảng 1–2 ms.

## Nhận xét

1. **Đúng quy tắc quorum.** Mỗi mức cần số bản sao sống như sau (RF = 3):

   | Mức | Cần | Kết quả đo |
   |---|---|---|
   | ALL | 3/3 | lỗi ngay khi mất 1 node |
   | QUORUM | ⌊3/2⌋ + 1 = 2 | chịu được mất 1 node, lỗi khi mất 2 |
   | ONE | 1 | chạy cả khi chỉ còn 1 node |

   Lỗi trả về là `Unavailable`, và trả về **ngay**, không phải chờ timeout. Lý do: coordinator biết qua gossip
   rằng không đủ replica sống, nên từ chối trước khi gửi yêu cầu.
2. **CAP trong thực tế.** Khi mạng / node bị chia cắt, chọn ONE là chọn A (vẫn phục vụ), chấp nhận đọc có thể
   cũ. Chọn QUORUM cho cả đọc lẫn ghi (R + W = 4 > N = 3) là chọn C cho từng khóa: luôn đọc được bản ghi mới
   nhất, nhưng mất 2/3 node thì ngừng phục vụ.

   Thiết kế của đề tài:
   - Speed layer ghi ONE: không được dừng ghi khi hỏng node.
   - Dashboard đọc ONE: số liệu xu hướng chậm vài giây vẫn chấp nhận được.
   - Batch export ghi LOCAL_QUORUM: chạy lại được, cần chắc đủ 2 bản.
3. **Độ trễ.** ONE nhanh nhất vì chỉ chờ replica nhanh nhất; QUORUM chờ 2. Trên một máy, các node cùng chung
   CPU/đĩa nên chênh lệch nhỏ (vài ms) và dao động giữa các lần chạy: lần này ALL còn thấp hơn QUORUM. Lúc còn 1
   node, ONE rất nhanh (0,5 ms) vì coordinator chính là replica duy nhất, không phải chờ ghi chéo sang node khác.
4. **Hinted handoff.** Khi cassandra3 chết, coordinator giữ "hint" (bản ghi lỡ) cho nó. Hint ghi ra file sau
   mỗi `hints_flush_period` (10 s). Node quay lại thì các node còn sống phát lại hint: 3 file, xong trong 44 s
   kể từ lúc bật lại. Nhờ vậy, các khóa ghi bằng ONE lúc thiếu node vẫn đọc đủ ở mức ALL sau khi phục hồi.

   Đọc ALL cũng tự sửa lệch (read repair), nên chính kết quả đọc chưa đủ chứng minh hint. Bằng chứng là log
   "Finished hinted handoff" trên cassandra1 và cassandra2. Lưu ý: `nodetool listpendinghints` báo 0 cả lúc node
   đang chết, nên script đếm hint qua log.
5. Hint chỉ được giữ trong `max_hint_window` (mặc định 3 giờ). Node chết lâu hơn thì phải chạy `nodetool repair`
   (dùng cây Merkle để so dữ liệu giữa các replica, chương 4.3).
