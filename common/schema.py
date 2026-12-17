"""Schema Spark của bản ghi crawler (một dòng JSON trong vùng landing).

Khai báo cố định thay vì để Spark tự suy ra: suy schema phải quét toàn bộ dữ liệu (kể cả trường html rất lớn),
và mỗi file có thể thiếu trường khác nhau.
"""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    LongType,
    StringType,
    StructField,
    StructType,
)

ARTICLE_SCHEMA = StructType([
    StructField("article_id", StringType()),
    StructField("url", StringType()),
    StructField("source", StringType()),
    StructField("crawl_kind", StringType()),       # rss | backfill | gap | recheck ...
    StructField("version_no", LongType()),
    StructField("content_hash", StringType()),
    StructField("is_removed", BooleanType()),
    StructField("title", StringType()),
    StructField("sapo", StringType()),
    StructField("content", StringType()),
    StructField("author", StringType()),
    StructField("category_raw", StringType()),
    StructField("tags", ArrayType(StringType())),
    StructField("published_at", StringType()),     # ISO 8601, +07:00
    StructField("crawled_at", StringType()),
    StructField("http_status", LongType()),
    StructField("parse_ok", BooleanType()),
    StructField("extract_method", StringType()),
    StructField("word_count", LongType()),
    StructField("is_short", BooleanType()),
    StructField("media_type", StringType()),
    StructField("parser_version", StringType()),
    StructField("html", StringType()),
])
