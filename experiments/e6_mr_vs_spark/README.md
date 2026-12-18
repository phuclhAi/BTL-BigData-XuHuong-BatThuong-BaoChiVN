# E6. TF-IDF bằng MapReduce và Spark

Câu hỏi: với cùng một phép tính, MapReduce và Spark khác nhau thế nào về thời gian và lượng dữ liệu trung gian?
Combiner và cache giúp được bao nhiêu? (bài giảng chương 6: MapReduce, combiner, chuỗi job; chương 7: Spark, DAG,
cache)

## Cách đo

Đầu vào là `features/tokens`: 42.125 bài, 13,76 triệu token, từ vựng 133.835. Định nghĩa dùng chung cho cả hai bên:

- tf(t, d) = n(t, d) / Σ n(·, d)
- idf(t) = ln(N / df(t))
- mỗi bài giữ top-20 từ, xếp theo điểm giảm dần, hòa điểm thì theo từ tăng dần.

| Biến thể | Cài đặt |
|---|---|
| MapReduce | [`batch/mapreduce/tfidf_mr.py`](../../batch/mapreduce/tfidf_mr.py): chuỗi 4 job Hadoop Streaming (Python 2.7) trên YARN. Job 1 đếm (term, doc), job 2 chia cho độ dài bài, job 3 tính df và tf-idf, job 4 lấy top-K. Đầu vào: TSV không nén, 4 file, 132 MB, split 32 MB |
| MR + combiner | Job 1 dùng lại reducer `sum` làm combiner |
| Spark exact | [`batch/spark/05_tfidf.py`](../../batch/spark/05_tfidf.py) `--mode exact`: `explode` → `groupBy(doc, term)` → 2 phép tổng hợp + 2 join → `row_number` lấy top-K |
| Spark exact, cache / không cache | Có / không `cache()` bảng (doc, term, n), bảng này được dùng 3 lần |
| Spark hashing | `HashingTF(2^18)` + `IDF` (Spark ML), ra vector thưa, không có top-K theo từ |

Tài nguyên ngang nhau: 4 lõi; YARN NodeManager 2.560 MB (container 512 MB), Spark executor 2.560 MB. Khi đo thì
tắt Presto và Hive Metastore. Mỗi biến thể chạy 2 lần.

```bash
bash experiments/e6_mr_vs_spark/run_e6.sh       # bật YARN, xuất TSV, chạy các biến thể, so kết quả, tắt YARN
```

Số đo nằm ở `../results/e6_mr_vs_spark.csv`; log chi tiết ở `../results/e6_mr_vs_spark_<thời điểm>.log`.

## Kết quả (18/12/2026)

| Biến thể | Thời gian (lần 1 / lần 2) | TB | Shuffle | Ghi HDFS trung gian |
|---|---|---|---|---|
| MapReduce, có combiner | 285,4 / 273,5 s | **279 s** | 1.636 MB | 1.307 MB (× 2 bản sao) |
| MapReduce, không combiner | 270,7 / 261,0 s | **266 s** | 1.978 MB | 1.307 MB (× 2 bản sao) |
| Spark exact, có cache | 92,2 / 100,8 s | **97 s** | 1.290 MB | 0 |
| Spark exact, không cache | 89,1 / 91,7 s | **90 s** | 1.540 MB | 0 |
| Spark `HashingTF` + `IDF` | 44,3 / 45,7 s | **45 s** | 0 | 0 |

Thời gian từng job MapReduce (lần 2):

| Job | Có combiner | Không combiner |
|---|---|---|
| 1. đếm (term, doc) | 89,5 s | 82,4 s |
| 2. tf | 58,7 s | 58,5 s |
| 3. df, tf-idf | 69,5 s | 67,0 s |
| 4. top-K | 55,8 s | 53,1 s |

Counter của job 1:

| | Có combiner | Không combiner |
|---|---|---|
| Bản ghi map ra | 13.764.793 | 13.764.793 |
| Combiner vào / ra | 20.979.923 / 14.430.257 | – |
| Bản ghi reducer nhận | 7.215.127 | 13.764.793 |
| Shuffle job 1 | 380 MB | 722 MB |
| Spilled records (cả 4 job) | 86,6 triệu | 106,2 triệu |

**Kết quả hai bên giống nhau.** Đã kiểm bằng [`compare_topk.py`](compare_topk.py) trên top-10 của 42.125 bài
(421.109 dòng mỗi bên):
- 100% từ có mặt ở cả hai;
- 99,999% trùng cả thứ hạng, chỗ lệch là các từ hòa điểm;
- điểm lệch nhiều nhất 8,3·10⁻⁶, do MapReduce in số với 6 chữ số có nghĩa.

## Nhận xét

1. **Spark nhanh hơn MapReduce khoảng 3 lần** (90–97 s so với 266–279 s) trên cùng phép tính. Lý do chính
   không nằm ở shuffle (hai bên cùng cỡ 1,3–2 GB) mà ở chỗ:
   - Chuỗi MapReduce phải ghi kết quả mỗi job xuống HDFS (384 + 446 + 477 MB, mỗi file 2 bản sao) để job sau
     đọc lại. Spark giữ toàn bộ DAG trong một ứng dụng: giữa các stage chỉ có file shuffle trên đĩa cục bộ, không
     có ghi HDFS nhân bản.
   - Mỗi job MapReduce tốn thêm thời gian khởi động: xin container cho ApplicationMaster, khởi động JVM cho mỗi
     task, rồi mỗi task lại sinh một tiến trình Python.
   - Hadoop Streaming truyền dữ liệu qua stdin/stdout dưới dạng văn bản, phải phân tích lại ở mỗi bước.
     Spark dùng định dạng nhị phân Tungsten và mã sinh sẵn.
2. **Combiner giảm 47% dữ liệu reducer phải nhận ở job 1** (13,8 triệu xuống 7,2 triệu bản ghi; shuffle
   722 MB xuống 380 MB), nhưng **không làm job nhanh hơn** ở máy này: 89,5 s so với 82,4 s.
   - Combiner viết bằng Python, phải chạy qua Streaming: chạy trên mỗi lần spill và lại chạy khi gộp spill, nên
     nhận tới 21 triệu bản ghi, nhiều hơn số bản ghi map ra.
   - Ở đây shuffle đi qua đĩa cục bộ của cùng một máy, không qua mạng, nên tiết kiệm được 342 MB shuffle không bù
     nổi chi phí CPU.
   - Trên cụm nhiều máy, nơi shuffle đi qua mạng, combiner mới có lợi. Combiner cũng chỉ áp dụng được cho phép gộp
     có tính kết hợp, như job 1. Job 2 và 3 cần thấy đủ mọi giá trị của một khóa, nên không dùng được.
3. **Cache không có lợi ở quy mô này.** Không cache thì bảng (doc, term, n) bị tính lại 3 lần, shuffle tăng thêm
   250 MB (1.540 so với 1.290 MB), nhưng tổng thời gian vẫn ngang hoặc nhanh hơn (90 s so với 97 s).
   - Để tính lại, Spark chỉ cần đọc 53 MB Parquet và explode, rất rẻ.
   - Muốn cache thì phải tính 7,2 triệu dòng rồi nén vào bộ nhớ của một executor 2,5 GB.
   - Cache có lợi khi nguồn đắt để đọc lại (qua mạng, nhiều phép biến đổi trước đó) hoặc được dùng lại nhiều lần,
     ví dụ các vòng lặp trong học máy.
4. **`HashingTF` + `IDF` nhanh gấp đôi** (45 s) vì không cần shuffle: IDF chỉ là một phép tổng hợp df về driver.
   Đổi lại:
   - không có bảng từ vựng, nên không biết chỉ số nào ứng với từ nào để lấy top-K từ khóa của bài;
   - 133.835 từ dồn vào 2^18 ô băm, nên có va chạm.

   Hợp làm đặc trưng cho MinHash hay học máy. Không hợp với nhu cầu của đề tài là chọn từ khóa đặc trưng và theo
   dõi xu hướng, nên batch layer dùng bản exact.

**Ảnh hưởng tới tổ chức lưu trữ.**
- Đầu vào của MapReduce phải là văn bản không nén, hoặc dùng codec chia được, để có nhiều map song song
  (gzip không chia được, xem E2). Vì vậy cần thêm vùng `features/tokens_tsv` (132 MB, gấp 2,5 lần bản Parquet
  53 MB).
- Kết quả trung gian của chuỗi job MapReduce chiếm 1,3 GB × 2 bản sao trên HDFS trong lúc chạy.
- Spark đọc thẳng Parquet theo cột (chỉ đọc `article_id`, `tokens`) và không để lại dữ liệu trung gian trên HDFS.
