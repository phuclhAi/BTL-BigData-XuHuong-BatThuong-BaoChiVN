-- Đăng ký vùng clean trên HDFS thành bảng EXTERNAL trong Hive Metastore (chạy qua Presto).
-- Xóa bảng chỉ xóa metadata, không xóa dữ liệu; dữ liệu do batch layer (02_clean.py) quản lý.
-- Presto, Impala, Spark cùng đọc metadata này.

CREATE SCHEMA IF NOT EXISTS hive.news
WITH (location = 'hdfs://namenode:8020/news/hive/warehouse/news.db');

CREATE TABLE IF NOT EXISTS hive.news.articles (
    article_id        varchar,
    source            varchar,
    url               varchar,
    title             varchar,
    sapo              varchar,
    content           varchar,
    author            varchar,
    category          varchar,      -- 12 nhóm chung
    category_raw      varchar,      -- chuyên mục gốc của báo
    tags              array(varchar),
    published_ts      timestamp,
    published_date    date,
    crawled_ts        timestamp,
    first_crawled_ts  timestamp,
    crawl_kind        varchar,      -- rss / backfill
    version_no        bigint,
    n_versions        bigint,       -- số phiên bản đã thấy (bài bị sửa > 1)
    was_removed       boolean,
    word_count        bigint,
    is_short          boolean,
    media_type        varchar,
    extract_method    varchar,
    content_hash      varchar,
    published_month   varchar       -- cột phân vùng: thư mục published_month=YYYY-MM (kết quả E2)
)
WITH (
    format = 'PARQUET',
    external_location = 'hdfs://namenode:8020/news/clean/articles',
    partitioned_by = ARRAY['published_month']
);
