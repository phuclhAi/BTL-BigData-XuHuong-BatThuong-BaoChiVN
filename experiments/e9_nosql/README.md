# E9. Cassandra (column-family) và Elasticsearch (document) trên cùng dữ liệu

Câu hỏi: hai loại NoSQL mạnh / yếu ở kiểu truy cập nào? Vì sao serving layer dùng cả hai? (bài giảng chương 4.1:
không có CSDL "one size fits all"; mô hình dữ liệu theo truy vấn)

## Cách đo

Cùng 42.125 bài: vùng clean + `tokens`, đầy đủ tiêu đề, sapo, nội dung.

| | Cassandra | Elasticsearch |
|---|---|---|
| Cụm | 3 node, RF = 3, heap 512 MB / node | 1 node, heap 512 MB; 3 shard, **0 replica** (1 node không đặt được replica) |
| Mô hình | Thiết kế theo truy vấn, mỗi truy vấn một bảng ([e9_schema.cql](e9_schema.cql)): `articles_by_id`, `articles_by_source_day ((source, day), published_ts, article_id)` | Một index mỗi tháng `articles-YYYY.MM`; `tokens` phân tích bằng whitespace, nội dung bằng `standard` + `asciifolding` |
| Nạp | Spark connector, LOCAL_QUORUM, 4 lệnh ghi song song | Spark connector `elasticsearch-spark`, bulk 2.000 tài liệu |
| Nén | LZ4 (mặc định) | `best_compression` (DEFLATE) |

Truy vấn ([e9_queries.py](e9_queries.py)) chạy tuần tự từ container `cassandra-client`, cùng mạng Docker với cả
hai hệ. Cassandra đọc ở mức ONE; Elasticsearch gọi qua HTTP với kết nối giữ sống (keep-alive).

| | Truy vấn |
|---|---|
| Q1 | 500 bài ngẫu nhiên theo `article_id` |
| Q2 | 200 cặp (báo, ngày) ngẫu nhiên: mọi bài của báo đó trong ngày, sắp theo giờ đăng |
| Q3 | 20 từ khóa, tìm bài chứa từ (đã tách) |
| Q4 | số bài theo báo × ngày trên toàn bộ dữ liệu |

Máy chỉ đủ RAM cho một hệ cùng với Spark ([sự cố 18/12](../../docs/su-co-2026-12-18.md)), nên script chạy theo
trình tự:
1. nạp Elasticsearch khi tắt Cassandra;
2. nạp Cassandra khi tắt Elasticsearch và Flume;
3. đo dung lượng và truy vấn khi Spark rảnh.

```bash
bash experiments/e9_nosql/run_e9.sh
```

## Kết quả (18/12/2026)

| | Cassandra | Elasticsearch |
|---|---|---|
| Ghi 42.125 bài | 176,6 s, **238 bài/s** (`articles_by_id`, 3 bản sao); `articles_by_source_day` (ít cột): 7.843 dòng/s | 48,0 s, **878 bài/s** (1 bản) |
| Dung lượng | 256 MB mỗi bản sao (2 bảng), 770 MB cả 3 node | 250 MB (primary) |
| Q1 theo khóa: p50 / p95 | 7,4 / 17,7 ms (500/500 tìm thấy) | **3,6 / 12,0 ms** (500/500) |
| Q2 theo khoảng: p50 / p95 | **5,2 / 7,9 ms** | 40,3 / 75,4 ms |
| Q3 toàn văn | **không có chỉ mục**: quét cả bảng về client, 5.656 ms cho 1 từ | **p50 13,7 ms, p95 28,9 ms** mỗi từ |
| Q4 tổng hợp | 691 ms (`GROUP BY source, day` quét toàn bảng) | **343 ms** (`terms` + `date_histogram`) |

Kết quả hai hệ khớp nhau:
- Q2: 31.643 dòng ở cả hai;
- Q3: từ "bão" có 617 bài ở cả hai (Cassandra lọc phía client);
- Q4: 279 nhóm, tổng 42.125 bài ở cả hai.

Một số kết quả Q3 của Elasticsearch: "học_sinh" 2.803 bài, "bóng_đá" 1.692, "bão" 617, "đổ_bộ" 121, "động_đất" 92.

## Nhận xét

1. **Cassandra mạnh ở truy vấn đã biết trước khóa phân vùng.**
   - Q2 nhanh gấp gần 8 lần Elasticsearch (5 ms so với 40 ms): mọi bài của (báo, ngày) nằm liền nhau trong một
     partition, đã sắp sẵn theo `published_ts`, nên chỉ cần đọc tuần tự một đoạn.
   - Elasticsearch phải lọc trên 3 shard, sắp xếp, rồi lấy `_source` (đã nén) của từng tài liệu.
   - Đây đúng là kiểu truy cập của dashboard xu hướng: `term_hourly` theo `(term, month)`.
2. **Cassandra yếu ở mọi thứ ngoài khóa.**
   - Không có tìm toàn văn: muốn tìm thì phải đọc 42.125 dòng về client, mất 5,7 s cho mỗi từ, gấp hơn 400 lần
     Elasticsearch.
   - Tổng hợp trên nhiều partition (Q4) cũng phải quét toàn bảng.
   - Muốn truy vấn khác thì phải tạo thêm bảng và ghi trùng dữ liệu (denormalize).
3. **Elasticsearch mạnh ở tìm kiếm và tổng hợp linh hoạt.**
   - Chỉ mục đảo (inverted index) cho Q3 trong khoảng 14 ms.
   - Aggregation tính trên cột (doc values) cho Q4.
   - Không cần biết trước truy vấn. Vì vậy dùng nó cho tìm bài, bài liên quan tới một đợt bùng phát, và làm nguồn
     cho Kibana.
4. **Q1 theo khóa:** Elasticsearch nhanh hơn một chút ở máy này. GET theo `_id` trên index đã biết tên rất rẻ; còn
   Cassandra phải đọc bài dài (nội dung + tokens) và đi qua coordinator trong một cụm 3 node chạy chung một máy.
5. **Ghi và dung lượng không so trực tiếp được.**
   - Cassandra ghi 3 bản ở LOCAL_QUORUM, giới hạn 4 lệnh song song để không timeout trên máy này. Elasticsearch
     ghi 1 bản theo lô (bulk).
   - Tính trên mỗi bản sao, dung lượng gần bằng nhau: 256 MB so với 250 MB.
   - Elasticsearch lưu thêm chỉ mục đảo của nội dung và `tokens`, nhưng bù lại bằng nén DEFLATE; Cassandra dùng
     LZ4 và lưu thêm bảng thứ hai.
6. **Ảnh hưởng tới tổ chức lưu trữ.** Serving layer dùng cả hai, mỗi hệ cho một kiểu truy cập:

   | Hệ | Dùng cho |
   |---|---|
   | Cassandra | Chuỗi thời gian theo khóa: `term_hourly`, `top_terms`, `bursts`. Ghi liên tục, AP (E5) |
   | Elasticsearch | Kho bài, tìm toàn văn, tổng hợp ad-hoc |

   Bảng `burst_articles` trong đề xuất có thể thay bằng truy vấn Elasticsearch (term + khoảng thời gian, sắp theo
   giờ đăng): Q2/Q3 cho thấy độ trễ vài chục ms là đủ cho dashboard.

**Lưu ý.**
- "giá_vàng" và "mưa_lớn" không có kết quả vì pyvi tách thành hai từ ("giá", "vàng").
- "AI" sau khi chuyển chữ thường thành "ai", trùng với từ dừng "ai".
- Muốn tìm cụm từ thì dùng `match_phrase` trên `tokens` hoặc `content`.
