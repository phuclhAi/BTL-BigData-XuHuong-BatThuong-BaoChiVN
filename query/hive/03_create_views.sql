-- Đăng ký các view / feature của batch layer thành bảng EXTERNAL (chạy qua Presto, sau 05/06/07).
-- Spark SQL đọc cùng các bảng này qua Hive Metastore (E7). Kiểu cột khớp kiểu Spark ghi ra Parquet:
-- count() / sum() của Spark là bigint, row_number() là int.

-- views/term_hourly_all (06_term_hourly): số bài theo từ khóa x giờ, gộp mọi báo
CREATE TABLE IF NOT EXISTS hive.news.term_hourly_all (
    term             varchar,
    hour             timestamp,
    n_articles       bigint,
    n_sources        bigint,
    published_month  varchar
)
WITH (format = 'PARQUET', external_location = 'hdfs://namenode:8020/news/views/term_hourly_all',
      partitioned_by = ARRAY['published_month']);

-- features/tfidf (05_tfidf): top-20 từ TF-IDF mỗi bài
CREATE TABLE IF NOT EXISTS hive.news.tfidf (
    article_id       varchar,
    rank             integer,
    term             varchar,
    tfidf            double,
    df               bigint,
    source           varchar,
    category         varchar,
    published_date   date,
    published_month  varchar
)
WITH (format = 'PARQUET', external_location = 'hdfs://namenode:8020/news/features/tfidf',
      partitioned_by = ARRAY['published_month']);

-- views/bursts (07_burst): một dòng một đợt bùng phát
CREATE TABLE IF NOT EXISTS hive.news.bursts (
    term                varchar,
    start_hour          timestamp,
    end_hour            timestamp,
    n_hours             bigint,
    peak_hour           timestamp,
    n_articles          bigint,
    n_sources           bigint,
    hour_total          bigint,
    baseline            double,
    baseline_std        double,
    zscore              double,
    first_source        varchar,
    first_published_at  timestamp,
    first_title         varchar,
    n_articles_total    bigint,
    n_sources_total     bigint,
    day                 date,
    detected_at         timestamp,
    event_id            varchar,
    event_terms         varchar,
    event_size          integer,
    published_month     varchar
)
WITH (format = 'PARQUET', external_location = 'hdfs://namenode:8020/news/views/bursts',
      partitioned_by = ARRAY['published_month']);

CALL hive.system.sync_partition_metadata('news', 'term_hourly_all', 'FULL');
CALL hive.system.sync_partition_metadata('news', 'tfidf', 'FULL');
CALL hive.system.sync_partition_metadata('news', 'bursts', 'FULL');
