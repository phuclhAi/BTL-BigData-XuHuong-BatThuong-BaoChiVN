-- Đăng ký vùng clean cho Impala (metastore Hive 4 riêng, xem infra/docker-compose.yml).
-- Cùng file Parquet trên HDFS với bảng hive.news.articles của Presto.
CREATE DATABASE IF NOT EXISTS news LOCATION 'hdfs://namenode:8020/news/hive/warehouse/news_impala.db';

CREATE EXTERNAL TABLE IF NOT EXISTS news.articles (
    article_id        STRING,
    source            STRING,
    url               STRING,
    title             STRING,
    sapo              STRING,
    content           STRING,
    author            STRING,
    category          STRING,
    category_raw      STRING,
    tags              ARRAY<STRING>,
    published_ts      TIMESTAMP,
    published_date    DATE,
    crawled_ts        TIMESTAMP,
    first_crawled_ts  TIMESTAMP,
    crawl_kind        STRING,
    version_no        BIGINT,
    n_versions        BIGINT,
    was_removed       BOOLEAN,
    word_count        BIGINT,
    is_short          BOOLEAN,
    media_type        STRING,
    extract_method    STRING,
    content_hash      STRING
)
PARTITIONED BY (published_month STRING)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/news/clean/articles';

ALTER TABLE news.articles RECOVER PARTITIONS;
COMPUTE STATS news.articles;
