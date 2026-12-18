-- E7: cùng một bộ truy vấn chạy trên Presto 0.289 và Spark SQL 3.5 (Hive Metastore 3.1.3 chung, cùng file Parquet
-- trên HDFS). Cú pháp chọn phần giao của hai phương ngữ: tên bảng news.<bảng>, literal DATE / TIMESTAMP chuẩn ANSI.
-- Mỗi truy vấn bắt đầu bằng dòng "-- Qn | nhóm | mô tả".

-- Q1 | phân vùng | Số bài theo báo x ngày trong tuần đầu tháng 12, CÓ lọc cột phân vùng published_month
SELECT source, published_date, count(*) AS n
FROM news.articles
WHERE published_month = '2026-12' AND published_date BETWEEN DATE '2026-12-01' AND DATE '2026-12-07'
GROUP BY source, published_date
ORDER BY published_date, source;

-- Q2 | phân vùng | Như Q1 nhưng KHÔNG lọc published_month: phải mở mọi phân vùng (tháng)
SELECT source, published_date, count(*) AS n
FROM news.articles
WHERE published_date BETWEEN DATE '2026-12-01' AND DATE '2026-12-07'
GROUP BY source, published_date
ORDER BY published_date, source;

-- Q3 | cột | Đọc 2 cột nhỏ (category, word_count) trên toàn bộ bảng
SELECT category, count(*) AS n, round(avg(word_count), 1) AS avg_words
FROM news.articles
GROUP BY category
ORDER BY n DESC, category;

-- Q4 | cột | Đọc cột lớn content (toàn văn) trên toàn bộ bảng
SELECT source, round(avg(length(content)), 1) AS avg_chars, max(length(content)) AS max_chars
FROM news.articles
GROUP BY source
ORDER BY source;

-- Q5 | join | Join lớn tfidf (840 nghìn dòng) x articles theo article_id, đếm từ khác nhau: có shuffle
SELECT a.source, count(DISTINCT t.term) AS distinct_terms, count(*) AS n
FROM news.tfidf t
JOIN news.articles a ON t.article_id = a.article_id
WHERE t.rank <= 5 AND a.word_count >= 300
GROUP BY a.source
ORDER BY a.source;

-- Q6 | join | Bài có từ bùng phát trong top TF-IDF đúng ngày bùng phát, theo báo (bảng nhỏ bursts x tfidf)
SELECT t.source, count(DISTINCT t.article_id) AS articles, count(DISTINCT b.event_id) AS events
FROM news.tfidf t
JOIN news.bursts b ON t.term = b.term AND t.published_date = b.day
WHERE t.published_month = '2026-12' AND b.published_month = '2026-12'
GROUP BY t.source
ORDER BY articles DESC, t.source;

-- Q7 | tra cứu | Tìm một bài theo article_id, không biết tháng: quét cột article_id của mọi file
SELECT article_id, source, title, published_date
FROM news.articles
WHERE article_id = '015dbfc29d78df6004bf8c190088d542b60091e2';

-- Q8 | tra cứu | Chuỗi thời gian một từ khóa trong tháng (view term_hourly_all, file sắp theo term): bỏ qua row group
SELECT hour, n_articles, n_sources
FROM news.term_hourly_all
WHERE published_month = '2026-12' AND term = 'bão'
ORDER BY hour;
