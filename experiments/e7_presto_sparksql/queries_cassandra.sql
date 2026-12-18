-- E7 phần 2: Presto đọc Cassandra (connector cassandra) so với đọc Hive (Parquet trên HDFS), và truy vấn liên nguồn.
-- Chạy bằng presto_runner.py --queries queries_cassandra.sql --engine presto (Cassandra phải đang chạy).

-- QC1 | cassandra | Chuỗi thời gian 'bão' tháng 12 từ Cassandra: khóa phân vùng (term, month) đẩy xuống Cassandra
SELECT hour, n_articles, n_sources
FROM cassandra.news.term_hourly
WHERE term = 'bão' AND month = '2026-12' AND source = '_all'
ORDER BY hour;

-- QH1 | cassandra | Cùng câu hỏi trên Hive (view term_hourly_all, Parquet sắp theo term): so với QC1
SELECT hour, n_articles, n_sources
FROM hive.news.term_hourly_all
WHERE published_month = '2026-12' AND term = 'bão'
ORDER BY hour;

-- QC2 | cassandra | Không có khóa phân vùng: Presto phải quét mọi token range của bảng term_hourly (1,36 triệu dòng)
SELECT count(*) AS n, sum(n_articles) AS articles
FROM cassandra.news.term_hourly
WHERE month = '2026-12' AND source = '_all';

-- QH2 | cassandra | Cùng phép đếm trên Hive: quét cột, lọc phân vùng
SELECT count(*) AS n, sum(n_articles) AS articles
FROM hive.news.term_hourly_all
WHERE published_month = '2026-12';

-- QF1 | liên nguồn | Một truy vấn, hai kho: đợt bùng phát 18/12 (Hive) x baseline theo giờ của từ đó (Cassandra)
-- Baseline lấy từ term_baseline_e8 (tính tới 17/12, trước sự kiện). Không dùng cassandra.news.bursts vì connector
-- Cassandra của Presto 0.289 không có codec cho kiểu `date` (cột khóa `day`).
SELECT b.term, b.peak_hour, b.n_articles, round(b.zscore, 2) AS z,
       round(coalesce(c.mean_p, 0) * 1000, 3) AS baseline_per_1000, c.days
FROM hive.news.bursts b
LEFT JOIN cassandra.news.term_baseline_e8 c ON c.term = b.term AND c.hod = hour(b.peak_hour)
WHERE b.published_month = '2026-12' AND b.day = DATE '2026-12-18'
ORDER BY b.zscore DESC, b.term
LIMIT 15;
