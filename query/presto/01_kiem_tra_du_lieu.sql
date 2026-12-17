-- Truy vấn mẫu trên bảng hive.news.articles (vùng clean). Dùng cho dashboard Tableau và thực nghiệm E7.
-- Luôn lọc cả published_month (cột phân vùng) để Presto chỉ đọc thư mục cần thiết.

-- Q1. Số bài mỗi ngày theo báo, 7 ngày gần nhất
SELECT published_date, source, count(*) AS so_bai
FROM hive.news.articles
WHERE published_month = date_format(current_date, '%Y-%m')
  AND published_date >= current_date - INTERVAL '7' DAY
GROUP BY 1, 2
ORDER BY 1 DESC, 3 DESC;

-- Q2. Tỷ trọng 12 nhóm chuyên mục theo báo (%)
SELECT source, category,
       round(100.0 * count(*) / sum(count(*)) OVER (PARTITION BY source), 1) AS pct
FROM hive.news.articles
GROUP BY 1, 2
ORDER BY 1, 3 DESC;

-- Q3. Độ trễ thu thập: từ lúc đăng tới lần đầu crawler thấy bài (phút), chỉ bài lấy qua RSS
SELECT source, count(*) AS so_bai,
       approx_percentile(date_diff('minute', published_ts, first_crawled_ts), 0.5) AS p50_phut,
       approx_percentile(date_diff('minute', published_ts, first_crawled_ts), 0.9) AS p90_phut
FROM hive.news.articles
WHERE crawl_kind = 'rss'
GROUP BY 1
ORDER BY 3;

-- Q4. Bài bị sửa sau khi đăng (nhiều phiên bản) theo báo
SELECT source, count_if(n_versions > 1) AS bai_bi_sua, count(*) AS tong,
       round(100.0 * count_if(n_versions > 1) / count(*), 2) AS pct
FROM hive.news.articles
GROUP BY 1
ORDER BY 4 DESC;

-- Q5. Số bài có từ khóa trong tiêu đề theo ngày (ví dụ "bão"); dữ liệu đã chuẩn hóa NFC
SELECT published_date, count(*) AS so_bai, count(DISTINCT source) AS so_bao
FROM hive.news.articles
WHERE published_month = date_format(current_date, '%Y-%m')
  AND regexp_like(lower(title), '\bbão\b')
GROUP BY 1
ORDER BY 1 DESC;
