-- Serving layer: Cassandra (đề xuất bản 2, mục 6.3). Thiết kế theo truy vấn: mỗi bảng phục vụ một kiểu đọc,
-- một truy vấn dashboard đọc đúng MỘT partition.
--   docker compose -f infra/docker-compose.yml --profile serving exec -T cassandra1 cqlsh -f /opt/serving/schema.cql

CREATE KEYSPACE IF NOT EXISTS news
  WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3};   -- RF = 3 trên 3 node (E5)

-- Chuỗi thời gian một từ khóa trong một tháng (giờ Việt Nam). source = '_all' là dòng gộp mọi báo
-- (n_sources = số báo đưa tin trong giờ đó), dùng cho phát hiện bùng phát.
--   SELECT hour, source, n_articles FROM news.term_hourly WHERE term = 'bão' AND month = '2026-12';
CREATE TABLE IF NOT EXISTS news.term_hourly (
  term        text,
  month       text,           -- 'yyyy-MM', trùng published_month của HDFS
  hour        timestamp,
  source      text,
  n_articles  int,
  n_sources   int,
  PRIMARY KEY ((term, month), hour, source)
) WITH CLUSTERING ORDER BY (hour ASC, source ASC)
  AND comment = 'batch view + realtime view; partition = (term, month): <= 744 giờ x 11 dòng';

-- Top từ khóa mỗi giờ (dashboard): một partition một ngày, 24 giờ x top-N.
--   SELECT hour, rank, term, n_articles FROM news.top_terms WHERE day = '2026-12-18';
CREATE TABLE IF NOT EXISTS news.top_terms (
  day         date,
  hour        timestamp,
  rank        int,
  term        text,
  n_articles  int,
  n_sources   int,
  PRIMARY KEY ((day), hour, rank)
) WITH CLUSTERING ORDER BY (hour DESC, rank ASC);

-- Các đợt bùng phát phát hiện trong ngày (07_burst, speed layer).
CREATE TABLE IF NOT EXISTS news.bursts (
  day          date,
  detected_at  timestamp,
  term         text,
  hour         timestamp,
  n_articles   int,
  n_sources    int,
  baseline     double,
  zscore       double,
  first_source text,
  PRIMARY KEY ((day), detected_at, term)
) WITH CLUSTERING ORDER BY (detected_at DESC, term ASC);

-- Bài thuộc một đợt bùng phát, theo thứ tự đăng: dòng đầu là báo đưa tin đầu tiên.
CREATE TABLE IF NOT EXISTS news.burst_articles (
  term          text,
  day           date,
  published_at  timestamp,
  article_id    text,
  source        text,
  title         text,
  url           text,
  PRIMARY KEY ((term, day), published_at, article_id)
) WITH CLUSTERING ORDER BY (published_at ASC, article_id ASC);

-- Mốc batch view đã phủ tới: realtime view chỉ giữ phần sau mốc này (hợp nhất view của Lambda).
CREATE TABLE IF NOT EXISTS news.batch_watermark (
  view_name   text PRIMARY KEY,
  watermark   timestamp,
  rows        bigint,
  updated_at  timestamp
);
