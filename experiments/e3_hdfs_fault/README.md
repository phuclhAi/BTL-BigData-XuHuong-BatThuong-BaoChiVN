# E3. Chịu lỗi HDFS

Câu hỏi: khi một DataNode hỏng, dữ liệu còn đọc được không, và HDFS tự phục hồi thế nào với từng hệ số
nhân bản? (bài giảng chương 3.1: HDFS, block, nhân bản, heartbeat; chương 3.3)

## Cách đo

Cụm 3 DataNode (`datanode`, `datanode2`, `datanode3`). Mặc định `dfs.replication=2`.

1. Tạo một file ngẫu nhiên 300 MB (3 block × 128 MB), ghi lên HDFS 3 lần với hệ số nhân bản 1, 2, 3. Đo thời
   gian ghi (pipeline nhân bản) và vị trí các bản sao.
2. Chọn "nạn nhân" là DataNode giữ nhiều block của file rf=1 nhất. Tắt bằng `docker kill` (mô phỏng máy hỏng
   đột ngột, không tắt êm).
3. Đọc lại toàn bộ 3 file ngay sau sự cố, so md5 với bản gốc.
4. Đo thời gian NameNode đánh dấu DataNode chết. NameNode chờ 2 × `heartbeat.recheck-interval` + 10 × heartbeat
   (3 s). Mặc định là 10,5 phút; cụm này đặt recheck 60 s, nên lý thuyết là 150 s.
5. Đo thời gian chép bù (re-replication) cho tới khi file rf=2 đủ 2 bản sao trên 2 node còn sống. Đọc lại.
6. Bật lại DataNode bằng `docker start`. Đo thời gian đăng ký lại và thời gian cả 3 file về đủ bản sao. Kiểm tra
   NameNode xóa bản sao thừa của file rf=2 (lúc này đang có 3). Đọc lại.

```bash
bash experiments/e3_hdfs_fault/run_e3.sh                     # chạy từ thư mục gốc project (Git Bash)
VICTIM=datanode2 bash experiments/e3_hdfs_fault/run_e3.sh    # chọn nạn nhân
```

Kết quả nối thêm vào `../results/e3_hdfs_fault.csv`; log chi tiết ở `../results/e3_hdfs_fault_<thời điểm>.log`.

Lưu ý: 3 DataNode là 3 container trên cùng một máy và cùng ổ D:. Thực nghiệm này kiểm tra cơ chế của HDFS
(heartbeat, block report, re-replication), không kiểm tra hỏng ổ đĩa vật lý.

## Kết quả (18/12/2026, 2 lượt, nạn nhân đều là `datanode`)

**Ghi 300 MB** (giây):

| Lượt | rf=1 | rf=2 | rf=3 |
|---|--:|--:|--:|
| 1 | 22,9 | 40,3 | 47,1 |
| 2 | 71,0 | 106,8 | 166,9 |

**Vị trí bản sao và số block trên node bị tắt:**

| Lượt | rf=1 | rf=2 | Block rf=1 trên nạn nhân | Bản sao rf=2 trên nạn nhân |
|---|---|---|--:|--:|
| 1 | datanode=2, datanode2=1 | datanode2=3, datanode3=3 | 2/3 | 0 |
| 2 | datanode=3 | mỗi node 2 | 3/3 | 2 |

**Đọc lại toàn bộ file** (đúng md5?):

| Thời điểm | rf=1 | rf=2 | rf=3 |
|---|---|---|---|
| Trước sự cố | ✅ | ✅ | ✅ |
| Ngay sau `docker kill` (NameNode chưa biết) | ❌ client thử 4 lần rồi báo lỗi | ✅ (lượt 2: client chuyển sang bản sao khác 1 lần) | ✅ (chuyển bản sao 1 lần) |
| Sau khi NameNode đánh dấu chết và chép bù | ❌ thiếu 2/3 (lượt 1), 3/3 (lượt 2) block | ✅ đủ 2 bản sao trên 2 node sống | ✅ nhưng thiếu bản sao (chỉ 2/3, vì còn 2 node) |
| Sau khi bật lại DataNode | ✅ | ✅ | ✅ |

**Thời gian:**

| Sự kiện | Lượt 1 | Lượt 2 | Lý thuyết |
|---|--:|--:|--:|
| NameNode đánh dấu DataNode chết | 201,2 s | 149,1 s | 2 × 60 + 10 × 3 = 150 s |
| rf=2 đủ bản sao trở lại (tính từ sự cố) | 215,7 s | 152,8 s (3,7 s sau khi phát hiện) | |
| DataNode đăng ký lại sau `docker start` | 23,6 s | 9,3 s | |
| Cả 3 file đủ bản sao sau khi bật lại | 50,6 s | 15,9 s | |

Dữ liệu thật trong `/news` (rf=2) vẫn HEALTHY sau cả hai lần, không thiếu block nào. Trong lúc thử, Flume và
crawler vẫn ghi bình thường.

## Nhận xét

1. **Nhân bản là cơ chế chịu lỗi duy nhất của HDFS ở mức block.**
   - Với rf=1, mất một DataNode làm mất quyền truy cập mọi block nằm trên đó: lượt 2 mất cả 3 block, file
     không đọc được.
   - Với rf ≥ 2, client đọc tiếp ngay, kể cả khi NameNode **chưa biết** node đã chết. DFSClient gặp lỗi kết
     nối, đưa node vào danh sách `deadNodes` của luồng đọc, rồi chuyển sang bản sao khác. Người đọc không thấy
     gián đoạn, thời gian đọc không tăng (20 s, so với 31–149 s trước sự cố khi đĩa đang bận).
2. **Phát hiện node chết dựa vào heartbeat, có độ trễ.**
   - DataNode gửi heartbeat mỗi 3 s. NameNode chỉ coi là chết sau 2 × recheck + 10 × heartbeat.
   - Đo được 149–201 s với recheck 60 s; với cấu hình mặc định là 10,5 phút. Lệch so với lý thuyết do
     NameNode quét trạng thái DataNode theo chu kỳ.
   - Trong khoảng này NameNode vẫn chỉ client tới node chết. Vì vậy client phải tự chuyển bản sao (ý 1).
3. **Chép bù tự động và nhanh khi còn đủ node.**
   - Lượt 2: chỉ 3,7 s sau khi phát hiện, 2 block (256 MB) của file rf=2 đã đủ 2 bản sao trên 2 node còn lại.
   - File rf=3 không thể đủ 3 bản sao khi chỉ còn 2 node: mỗi node giữ tối đa một bản sao của một block.
     File vẫn đọc được, nhưng fsck báo thiếu bản sao.
4. **"Thiếu block" chưa phải "mất dữ liệu".**
   - Block của file rf=1 vẫn nằm trên đĩa của node bị tắt.
   - Khi node bật lại, nó gửi block report, NameNode nhận lại các block đó (9–24 s), và file rf=1 đọc được.
   - NameNode cũng chép thêm cho file rf=3 đủ 3 bản sao, và xóa bản sao thừa của file rf=2 (đã chép bù lên 3).
5. **Chi phí nhân bản.**
   - Dung lượng tăng rf lần.
   - Ghi qua pipeline (client → DN1 → DN2 → DN3) đáng lẽ chỉ chậm hơn chút ít: lượt 1 tăng 2,1 lần từ rf=1
     lên rf=3.
   - Nhưng 3 DataNode ở đây dùng chung một ổ vật lý, nên mỗi bản sao là thêm một lần ghi đĩa. Lượt 2 (đĩa bận)
     chậm gần tỷ lệ với rf (71 → 107 → 167 s). Trên cụm thật mỗi node có đĩa riêng, nên chênh lệch nhỏ hơn.
6. **Lựa chọn cho hệ thống: rf=2 trên 3 DataNode.**
   - Chịu được 1 node hỏng mà không gián đoạn đọc, và tự phục hồi về 2 bản sao trên 2 node còn lại.
   - rf=3 chịu được 2 node hỏng cùng lúc, nhưng tốn thêm 50% dung lượng và ghi chậm hơn. Khi mất 1 node,
     nó cũng không phục hồi được về 3 bản sao.
   - Với cụm này, rủi ro thật là hỏng ổ D:, nơi cả 3 node cùng nằm. Nhân bản ở bất kỳ mức nào cũng không chống
     được rủi ro đó; muốn chống phải sao lưu ra nơi khác. Vì vậy rf=2 là đủ.

## Bẫy khi đo

Lượt chạy đầu tiên (đã bỏ) cho kết quả sai: file rf=2 "đọc lỗi" ngay sau sự cố.

- Nguyên nhân: image `apache/hadoop` ghi log của client ra **stdout**. Khi client gặp node chết, dòng
  `WARN DFSClient: Failed to connect to datanode:9866 ... add to deadNode` lẫn vào luồng `hdfs dfs -cat`,
  dữ liệu dài thêm 4.420 byte, md5 sai.
- Dữ liệu HDFS thực ra vẫn đúng.
- Script hiện dùng `hdfs dfs -get` ra file rồi mới tính md5, và đếm số dòng `Failed to connect` để biết client
  đã chuyển bản sao bao nhiêu lần.
