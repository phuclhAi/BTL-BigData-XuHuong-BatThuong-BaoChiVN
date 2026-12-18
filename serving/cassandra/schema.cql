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

-- Các đợt bùng phát trong ngày, của cả hai tầng: layer = 'batch' (07_burst, một dòng một đợt) hoặc 'speed'
-- (speed layer, một dòng một cảnh báo). Hai tầng cùng một từ, cùng giờ không ghi đè nhau (layer nằm trong khóa).
--   SELECT detected_at, term, layer, zscore, event_terms FROM news.bursts WHERE day = '2026-12-18';
CREATE TABLE IF NOT EXISTS news.bursts (
  day          date,
  detected_at  timestamp,     -- batch: hết giờ đầu tiên của đợt; speed: lúc speed layer phát cảnh báo
  term         text,
  layer        text,
  hour         timestamp,     -- batch: giờ đầu của đợt; speed: đầu cửa sổ 1 giờ
  n_hours      int,
  n_articles   int,
  n_sources    int,
  hour_total   int,           -- tổng số bài (mọi từ) trong giờ / cửa sổ: mẫu số của tỷ lệ
  baseline     double,        -- số bài kỳ vọng = hour_total x mean_p
  zscore       double,
  first_source text,
  first_title  text,
  event_id     text,          -- batch: các đợt chung >= 50% số bài gộp thành một sự kiện
  event_terms  text,
  PRIMARY KEY ((day), detected_at, term, layer)
) WITH CLUSTERING ORDER BY (detected_at DESC, term ASC, layer ASC);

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

-- Baseline cho speed layer (07_burst -> 08_export): tỷ lệ bài có từ đó theo giờ trong ngày, 14 ngày gần nhất.
-- Speed layer nạp cả bảng (~10^5 dòng) vào bộ nhớ lúc khởi động, không đọc HDFS trong luồng (đề xuất mục 8).
CREATE TABLE IF NOT EXISTS news.term_baseline (
  term    text,
  hod     int,              -- giờ trong ngày 0..23 (giờ Việt Nam)
  mean_p  double,
  std_p   double,
  days    int,
  idf     double,           -- null: từ không có trong term_df
  asof    date,
  PRIMARY KEY ((term), hod)
);

-- REALTIME VIEW (speed layer). Hết hạn sau 3 ngày (TTL): khi đó batch view đã phủ khoảng thời gian này, đúng
-- nguyên tắc Lambda "realtime view chỉ bù phần batch chưa tính". Truy vấn hợp nhất: serving/merge_view.py.
--   Số bài theo giờ (cửa sổ 1 giờ bắt đầu ở phút 00), cùng khóa với term_hourly (source = '_all').
CREATE TABLE IF NOT EXISTS news.term_hourly_rt (
  term        text,
  month       text,
  hour        timestamp,
  n_articles  int,
  n_sources   int,
  updated_at  timestamp,
  PRIMARY KEY ((term, month), hour)
) WITH default_time_to_live = 259200;

--   Từ khóa đang tăng: mọi cửa sổ trượt 1 giờ (bước 15 phút) có z >= 1, kèm z-score. Dashboard đọc cửa sổ mới nhất.
--   SELECT window_start, term, n_articles, zscore FROM news.trending_rt WHERE day = '2026-12-18' LIMIT 200;
CREATE TABLE IF NOT EXISTS news.trending_rt (
  day           date,
  window_start  timestamp,
  term          text,
  n_articles    int,
  n_sources     int,
  window_total  int,
  baseline      double,
  zscore        double,
  updated_at    timestamp,
  PRIMARY KEY ((day), window_start, term)
) WITH CLUSTERING ORDER BY (window_start DESC, term ASC)
  AND default_time_to_live = 259200;
