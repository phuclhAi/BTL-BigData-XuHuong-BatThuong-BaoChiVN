-- E8: baseline "tính tới ngày bắt đầu phát lại" (07_burst --asof), tách khỏi bảng term_baseline đang dùng thật.
--   docker compose -f infra/docker-compose.yml --profile serving exec -T cassandra-client \
--       cqlsh cassandra1 -f /opt/experiments/e8_speed_layer/e8_schema.cql
CREATE TABLE IF NOT EXISTS news.term_baseline_e8 (
  term    text,
  hod     int,
  mean_p  double,
  std_p   double,
  days    int,
  idf     double,
  asof    date,
  PRIMARY KEY ((term), hod)
);
