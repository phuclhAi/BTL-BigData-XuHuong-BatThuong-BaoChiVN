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

-- QF1 | liên nguồn | Một truy vấn, hai kho: đợt bùng phát ngày 18/12 (Cassandra) x top TF-IDF của bài (Hive)
SELECT b.term, b.zscore, count(DISTINCT t.article_id) AS articles, count(DISTINCT t.source) AS sources
FROM cassandra.news.bursts b
JOIN hive.news.tfidf t ON t.term = b.term AND t.published_date = b.day
WHERE b.day = DATE '2026-12-18' AND b.layer = 'batch' AND t.published_month = '2026-12'
GROUP BY b.term, b.zscore
ORDER BY b.zscore DESC, b.term
LIMIT 15;
