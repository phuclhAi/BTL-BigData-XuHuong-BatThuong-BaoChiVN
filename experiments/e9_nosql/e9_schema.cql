-- E9: cùng tập bài viết (clean + tokens) nạp vào Cassandra, thiết kế theo truy vấn (mỗi truy vấn một bảng).
-- Elasticsearch dùng index articles-YYYY.MM (serving/elasticsearch/articles-template.json).

-- Q1: lấy một bài theo khóa
CREATE TABLE IF NOT EXISTS news.articles_by_id (
  article_id    text PRIMARY KEY,
  source        text,
  category      text,
  title         text,
  sapo          text,
  content       text,
  tokens        text,
  url           text,
  published_ts  timestamp
);

-- Q2: bài của một báo trong một ngày, theo thời gian đăng (một partition)
CREATE TABLE IF NOT EXISTS news.articles_by_source_day (
  source        text,
  day           date,
  published_ts  timestamp,
  article_id    text,
  title         text,
  category      text,
  PRIMARY KEY ((source, day), published_ts, article_id)
) WITH CLUSTERING ORDER BY (published_ts ASC, article_id ASC);
